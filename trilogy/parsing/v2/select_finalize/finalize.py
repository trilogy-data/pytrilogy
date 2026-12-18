"""v2-native select finalization.

Replaces direct ``SelectStatement.finalize(environment)`` calls from v2 rule
modules. The goal is to make mirror removal (SemanticState's compatibility
write-through into Environment.concepts) a safe follow-up: rule code must not
depend on side-effecting environment mutations that happen through helpers.

Audit — ``context.environment`` usage in v2 (Phase 1):

1. Read-only config/catalog (safe to keep):
   - ``namespace``, ``parameters``, ``working_path``
   - ``datasources``, ``functions``, ``data_types``

2. Concept reads (must go through ``context.concepts``):
   - Direct environment concept lookups in rule modules — migrated.
   - ``concepts_to_grain_concepts(..., environment=...)`` — served via a
     merged ``local_concepts`` map in this module so v1 grain logic sees
     pending concepts without consulting the env concept store.
   - ``SelectStatement.validate_syntax(environment)`` inlined here, using
     ``context.concepts``.

3. Parse-time concept mutations (must be eliminated):
   - ``SelectStatement.finalize`` used to call ``environment.add_concept``
     under ``CONFIG.parsing.select_as_definition``. We now go through
     ``context.add_top_level_concept``/``SemanticState`` instead.
   - ``rowset_to_concepts`` writes to ``environment.concepts`` and
     ``environment.alias_origin_lookup``. Handled in ``rowset_semantics``.

4. Final commit/materialization (stays explicit, at statement plan boundary):
   - ``ImportStatementPlan.load_imports``: ``environment.add_import``.
   - ``DatasourceStatementPlan.commit``: ``environment.add_datasource``.
   - ``FunctionDefinitionPlan.commit``: ``environment.functions[...] = ...``.
   - ``MergeStatementPlan.commit``: ``environment.merge_concept``.
   - ``RowsetStatementPlan.commit``: ``environment.add_rowset``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from trilogy.constants import CONFIG
from trilogy.core.enums import ConceptSource
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.concept import (
    Concept,
    Grain,
    UndefinedConcept,
    UndefinedConceptFull,
)
from trilogy.core.models.author.select_grain import set_select_grain
from trilogy.core.statements.author import (
    ConceptTransform,
    MultiSelectStatement,
    PersistStatement,
    RowsetDerivationStatement,
    SelectItem,
    SelectStatement,
)
from trilogy.parsing.v2.rules_context import RuleContext
from trilogy.parsing.v2.select_finalize.clauses import _validate_syntax
from trilogy.parsing.v2.select_finalize.grouping import (
    _extend_grain_with_grouping_identity,
    _promote_having_grouping_to_outputs,
    _propagate_select_grouping,
    _substitute_window_grouping_outputs,
)
from trilogy.parsing.v2.select_finalize.undefined import (
    _is_unresolved,
    _undefined_ref,
    _UndefinedRef,
    collect_clause_undefined,
    raise_collected_undefined,
)
from trilogy.parsing.v2.semantic_state import ConceptUpdateKind


def _merged_local_concepts(
    select: SelectStatement, context: RuleContext
) -> dict[str, Concept]:
    """Return the select's own local_concepts, augmented with pending
    concepts the v1 grain helper would otherwise miss during a mirror-off
    run. The grain helper falls through to ``environment.concepts`` only when
    a target ConceptRef is not present in ``local_concepts``; seeding pending
    concepts here keeps the shallow resolution on the parser-owned lookup.
    """
    merged: dict[str, Concept] = {}
    for address, concept in context.semantic_state.pending_concepts():
        merged[address] = concept
    # This select's own outputs shadow an earlier binding of the same name
    # (`x as n` then `count(y) -> n`), which is still pending in this parse.
    for item in select.selection:
        if isinstance(item.content, ConceptTransform):
            merged[item.content.output.address] = item.content.output
    merged.update(select.local_concepts)
    return merged


def _calculate_grain(
    select: SelectStatement,
    context: RuleContext,
    local_concepts: Mapping[str, Concept],
) -> Grain:
    targets = [item.concept for item in select.selection]
    result = Grain.from_concepts(
        targets,
        where_clause=select.where_clause,
        environment=context.environment,
        local_concepts=local_concepts,
    )
    if select.join_clauses:
        result = select._collapse_join_keys_in_grain(
            select._keep_padded_join_keys(result, targets)
        )
    return result


def _undefined_transform_args(
    x: SelectItem, context: RuleContext, line_no: int | None
) -> list[_UndefinedRef]:
    # Validate transform inputs: an undefined concept used only as a
    # function argument (e.g. `sum(missing) as foo`) has a defined
    # output alias, so it would otherwise slip past to SQL generation.
    # Args hydrated through concept resolution carry no token position,
    # so fall back to the select ITEM's line (stamped on the output
    # concept) rather than the statement's first line, which for a
    # `where ... select ...` statement points at the `where` keyword.
    assert isinstance(x.content, ConceptTransform)
    out_meta = x.content.output.metadata
    item_line = out_meta.line_number if out_meta and out_meta.line_number else line_no
    return [
        _undefined_ref(arg, "SELECT", item_line)
        for arg in x.content.function.concept_arguments
        if isinstance(arg, (UndefinedConcept, UndefinedConceptFull))
        and _is_unresolved(context, arg.address)
    ]


def _reject_self_reference(
    transform: ConceptTransform, address: str, line_no: int | None
) -> None:
    # A SELECT output whose expression references its own alias address
    # (`select <expr> as foo` where `<expr>` reads `foo`, e.g. an
    # existing `auto foo <- ...`) is a recursive binding: the name `foo`
    # would mean both the original concept (inside the expression) and
    # the new output. The planner keys concepts by address and cannot
    # represent both, so it would silently emit the original. Raise
    # instead — renaming the output is the fix (the alias stays visible
    # to sibling calculations, so renaming the input is not an option).
    if any(arg.address == address for arg in transform.function.concept_arguments):
        raise InvalidSyntaxException(
            f"SELECT output '{address}' is defined by an expression that "
            f"references '{address}' itself (line {line_no or 'unknown'}). "
            f"This is a recursive self-reference: an alias cannot redefine "
            f"a name its own calculation reads. Rename the output to a "
            f"distinct name (e.g. `... as {transform.output.name}_out`)."
        )


def _record_select_definition(x: SelectItem, context: RuleContext) -> None:
    """Under `select_as_definition`, a select output is a top-level concept."""
    assert isinstance(x.content, ConceptTransform)
    if not CONFIG.parsing.select_as_definition or context.environment.frozen:
        return
    existing = context.concepts.get(x.concept.address)
    meta: Any = x.content.output.metadata
    if existing is None:
        context.add_top_level_concept(x.content.output, meta=meta)
    elif existing.metadata and existing.metadata.concept_source == ConceptSource.SELECT:
        context.semantic_state.replace_concept(
            x.concept.address,
            x.content.output,
            ConceptUpdateKind.TOP_LEVEL_DECLARATION,
            meta=meta,
        )


def _finalize_transform(
    x: SelectItem,
    select: SelectStatement,
    context: RuleContext,
    merged: dict[str, Concept],
    line_no: int | None,
    undefined: list[_UndefinedRef],
) -> str | None:
    """A computed output pinned to the select grain; its address, or None
    when it is undefined."""
    assert isinstance(x.content, ConceptTransform)
    if bad_args := _undefined_transform_args(x, context, line_no):
        undefined.extend(bad_args)
        return None
    if isinstance(x.content.output, UndefinedConcept):
        return None
    _reject_self_reference(x.content, x.concept.address, line_no)
    _record_select_definition(x, context)
    adjusted = set_select_grain(
        x.content.output,
        select.grain,
        context.environment,
        # under a select-level grouping spec, bare aggregates stay
        # un-pinned so the build factory can stamp the spec onto them
        pin_bare_aggregates=select.grouping is None,
    )
    x.content.output = adjusted
    select.local_concepts[adjusted.address] = adjusted
    merged[adjusted.address] = adjusted
    return adjusted.address


def _finalize_reference(
    x: SelectItem,
    select: SelectStatement,
    context: RuleContext,
    line_no: int | None,
    undefined: list[_UndefinedRef],
) -> str | None:
    """A referenced output resolved into the select's locals; its address,
    or None when it is undefined."""
    assert not isinstance(x.content, ConceptTransform)
    addr = x.concept.address
    # prefer a select-local override (e.g. a grouping-spec-stamped
    # clone) over the shared environment definition
    resolved = select.local_concepts.get(addr) or context.concepts.get(addr)
    if resolved is None or isinstance(
        resolved, (UndefinedConcept, UndefinedConceptFull)
    ):
        undefined.append(_undefined_ref(x.content, "SELECT", line_no))
        return None
    select.local_concepts[addr] = resolved
    return addr


def finalize_select_statement(
    select: SelectStatement,
    context: RuleContext,
) -> None:
    """v2-native equivalent of ``SelectStatement.finalize(environment)``.

    Uses ``context.concepts`` for all concept reads and routes
    ``select_as_definition`` writes through SemanticState so no parse-time
    mutation of ``environment.concepts`` is required.
    """
    # Push the SELECT-level `by rollup (…)` spec onto every un-grouped projection
    # aggregate before grain calc, so the select grain reflects the grouping keys
    # and all measures share one grouping pass.
    _propagate_select_grouping(select, context)
    _substitute_window_grouping_outputs(select)
    # Promote any HAVING grouping() to a hidden output before the SELECT loop so
    # it materializes in the ROLLUP CTE instead of stranding downstream.
    _promote_having_grouping_to_outputs(select, context)
    # Other non-output HAVING references (grain-safe aggregate promotion, the
    # finer-dim grain-key semijoin) are resolved at build time in
    # ``trilogy.core.having_normalization`` — validation below only rejects
    # what the build pass cannot route.
    merged = _merged_local_concepts(select, context)
    select.grain = _extend_grain_with_grouping_identity(
        select, _calculate_grain(select, context, merged)
    )
    output_addresses: set[str] = set()
    line_no = select.meta.line_number if select.meta else None
    # Accumulate every undefined reference (across SELECT / WHERE / ORDER BY)
    # and raise once at the end, rather than aborting on the first.
    undefined: list[_UndefinedRef] = []
    for x in select.selection:
        if x.is_undefined:
            undefined.append(_undefined_ref(x.concept, "SELECT", line_no))
            continue
        elif isinstance(x.content, ConceptTransform):
            address = _finalize_transform(
                x, select, context, merged, line_no, undefined
            )
        else:
            address = _finalize_reference(x, select, context, line_no, undefined)
        if address is None:
            continue
        if address in output_addresses:
            raise InvalidSyntaxException(
                f"Duplicate select output for {address}; Line: {line_no or 'unknown'}"
            )
        output_addresses.add(address)
    # WHERE / ORDER BY are checked after the SELECT loop so references to
    # select-defined aliases (added above) resolve before being flagged.
    if select.where_clause:
        undefined += collect_clause_undefined(
            context, "WHERE", select.where_clause.concept_arguments, line_no
        )
    if select.order_by:
        undefined += collect_clause_undefined(
            context, "ORDER BY", select.order_by.concept_arguments, line_no
        )
    if undefined:
        raise_collected_undefined(context, undefined)
    select.grain = _extend_grain_with_grouping_identity(
        select, _calculate_grain(select, context, merged)
    )
    _validate_syntax(select, context)


def finalize_select_tree(
    output: Any,
    context: RuleContext,
) -> None:
    """v2-native equivalent of the legacy ``finalize_select_tree`` helper.

    Walks a statement output and finalizes any nested SelectStatements
    without mutating the base Environment's concept dictionary.
    """
    if output is None:
        return
    if isinstance(output, SelectStatement):
        finalize_select_statement(output, context)
    elif isinstance(output, MultiSelectStatement):
        for sel in output.selects:
            finalize_select_statement(sel, context)
    elif isinstance(output, (PersistStatement, RowsetDerivationStatement)):
        finalize_select_tree(output.select, context)
