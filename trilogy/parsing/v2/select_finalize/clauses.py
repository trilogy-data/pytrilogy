"""A select's WHERE, HAVING and ORDER BY checked against its outputs, with
the expressions they restate substituted by those outputs."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Mapping
from typing import Any

from trilogy.core.construction.concepts import arbitrary_to_concept
from trilogy.core.enums import FunctionClass, FunctionType, Purpose
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.having_normalization.aggregates import (
    _GROUPING_FNS,
    _aggregate_full_signature,
    _aggregate_node_has_nested_aggregate,
    _child_exprs,
    _collect_condition_aggregates,
    _macro_inner_aggregate,
    _render_aggregate,
    _strip_local_namespace,
    scalar_where_aggregate_advice,
)
from trilogy.core.having_normalization.promotion import _promotion_grows_grain
from trilogy.core.having_normalization.substitution import (
    _substitute_condition_tree,
    _substitute_having_aggregates,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    UndefinedConcept,
)
from trilogy.core.models.author.conditions import Parenthetical
from trilogy.core.models.author.expressions import ReferenceReplacements
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    Function,
    NavigationWindowItem,
    NumberingWindowItem,
    OrderItem,
)
from trilogy.core.models.author.lineage import OrderBy
from trilogy.core.models.core import StructType, arg_to_datatype
from trilogy.core.statements.author import ConceptTransform, SelectStatement
from trilogy.core.where_scope_normalization import collect_cross_row_parts
from trilogy.parsing.v2.rules_context import RuleContext
from trilogy.parsing.v2.select_finalize.aliases import _alias_rename_map
from trilogy.parsing.v2.select_finalize.undefined import (
    _is_unresolved,
    _raise_undefined,
)


def _select_aggregate_outputs(
    select: SelectStatement,
    rename: Mapping[str, str] | None = None,
) -> list[tuple[tuple[Any, tuple[str, ...], tuple[str, ...]], str]]:
    """Return ``(signature, output_address)`` for aggregate-producing select items."""
    results: list[tuple[tuple[Any, tuple[str, ...], tuple[str, ...]], str]] = []
    for item in select.selection:
        if isinstance(item.content, ConceptTransform):
            sig = _aggregate_full_signature(item.content.function, rename)
            if sig is not None:
                results.append((sig, item.content.output.address))
    return results


def _norm_window_address(node: Any, rename: Mapping[str, str]) -> Any:
    """Normalize a window operand to a comparable key. Pure-rename SELECT
    aliases (``sales.store as store``) leave the SELECT-side window referencing
    the source name while the HAVING side is rewritten to the alias; map source
    names through ``rename`` so both sides compare equal."""
    addr = node.address if isinstance(node, ConceptRef) else None
    if addr is None:
        return ("expr", str(node))
    return rename.get(addr, addr)


def _window_signature(node: Any, rename: Mapping[str, str]) -> tuple[Any, ...] | None:
    """Signature for matching a window expression across SELECT/HAVING. Returns
    ``None`` for non-window nodes."""
    if isinstance(node, NavigationWindowItem):
        return (
            "nav",
            node.type,
            _norm_window_address(node.content, rename),
            tuple(_norm_window_address(o, rename) for o in node.over),
            tuple(
                (_norm_window_address(o.expr, rename), o.order) for o in node.order_by
            ),
            node.offset,
        )
    if isinstance(node, NumberingWindowItem):
        return (
            "num",
            node.type,
            tuple(_norm_window_address(a, rename) for a in node.arguments),
            tuple(_norm_window_address(o, rename) for o in node.over),
            tuple(
                (_norm_window_address(o.expr, rename), o.order) for o in node.order_by
            ),
        )
    return None


def _select_window_outputs(
    select: SelectStatement, rename: Mapping[str, str]
) -> dict[tuple[Any, ...], ConceptRef]:
    """Map each window-producing select item's signature to its output ref."""
    results: dict[tuple[Any, ...], ConceptRef] = {}
    for item in select.selection:
        if isinstance(item.content, ConceptTransform):
            sig = _window_signature(item.content.function, rename)
            if sig is not None:
                results[sig] = item.content.output.reference
    return results


def _substitute_having_windows(
    select: SelectStatement,
) -> None:
    """Rewrite HAVING window expressions to reference the matching SELECT window
    alias. Without this the renderer re-derives the window at the outer scope,
    where the window's inner aggregate is no longer a resolvable column and
    emits an ``INVALID_REFERENCE_BUG`` sentinel."""
    if not select.having_clause:
        return
    rename = {src: ref.address for src, ref in _alias_rename_map(select).items()}
    sig_to_ref = _select_window_outputs(select, rename)
    if not sig_to_ref:
        return

    def match(node: Any) -> ConceptRef | None:
        sig = _window_signature(node, rename)
        return sig_to_ref.get(sig) if sig is not None else None

    new_conditional = _substitute_condition_tree(
        select.having_clause.conditional, match
    )
    if new_conditional is not select.having_clause.conditional:
        select.having_clause.conditional = new_conditional


def _scalar_expr_signature(
    node: Any, rename: Mapping[str, str]
) -> tuple[Any, ...] | None:
    """Structural signature of a scalar (non-aggregate, non-window) derived
    expression, for matching a HAVING subexpression to its SELECT alias. Returns
    ``None`` if the node contains an aggregate/window (those have dedicated
    passes) or anything else not safely comparable."""
    if isinstance(node, Parenthetical):
        return _scalar_expr_signature(node.content, rename)
    if isinstance(node, ConceptRef):
        return ("ref", rename.get(node.address, node.address))
    if isinstance(node, Function):
        if node.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
            return None
        arg_sigs = []
        for arg in node.arguments:
            sig = _scalar_expr_signature(arg, rename)
            if sig is None:
                return None
            arg_sigs.append(sig)
        return ("fn", node.operator, tuple(arg_sigs))
    if isinstance(node, (AggregateWrapper, NavigationWindowItem, NumberingWindowItem)):
        return None
    return ("lit", type(node).__name__, str(node))


def _select_derived_outputs(
    select: SelectStatement, rename: Mapping[str, str]
) -> dict[tuple[Any, ...], ConceptRef]:
    """Map each scalar-derived (compound function) select item's signature to its
    output ref. Bare renames are handled by ``_alias_rename_map``; aggregates and
    windows by their own passes — only top-level ``fn`` signatures register here."""
    results: dict[tuple[Any, ...], ConceptRef] = {}
    for item in select.selection:
        if not isinstance(item.content, ConceptTransform):
            continue
        if not isinstance(item.content.function, Function):
            continue
        sig = _scalar_expr_signature(item.content.function, rename)
        if sig is not None and sig[0] == "fn":
            results.setdefault(sig, item.content.output.reference)
    return results


def _substitute_having_derived(select: SelectStatement) -> None:
    """Rewrite HAVING scalar-derived expressions (e.g. ``coalesce(x, 0)``) to
    reference the matching SELECT alias. Without this the renderer re-derives the
    expression at the outer scope, where its inner argument is no longer a
    resolvable column, and emits an ``INVALID_REFERENCE_BUG`` sentinel."""
    if not select.having_clause:
        return
    rename = {src: ref.address for src, ref in _alias_rename_map(select).items()}
    sig_to_ref = _select_derived_outputs(select, rename)
    if not sig_to_ref:
        return

    def match(node: Any) -> ConceptRef | None:
        if not isinstance(node, Function):
            return None
        sig = _scalar_expr_signature(node, rename)
        return sig_to_ref.get(sig) if sig is not None else None

    new_conditional = _substitute_condition_tree(
        select.having_clause.conditional, match
    )
    if new_conditional is not select.having_clause.conditional:
        select.having_clause.conditional = new_conditional


def _validate_where_aggregate_matches_select(
    select: SelectStatement, line_no: int | None
) -> None:
    """Reject inline WHERE aggregates that recompute a SELECT aggregate.

    ``where sum(x) > 100 select sum(x) as total`` is a HAVING-style filter
    dressed up as WHERE: the value being filtered only exists
    post-aggregation. Emit a targeted message that names the matching select
    alias instead of falling through to the multi-grain error, which is
    correct but opaque for this common case.

    A WHERE aggregate with an explicit ``by`` (``by *`` included) has said
    which rows it reads, every row at that grain, so it is no HAVING in
    disguise: the WHERE gates on its scope twin and the select keeps its own
    value over the kept rows.
    """
    if not select.where_clause:
        return
    select_aggs = _select_aggregate_outputs(select)
    if not select_aggs:
        return
    sig_to_alias = {sig: addr for sig, addr in select_aggs}
    first_stage = select.first_where_stage
    if first_stage is None:
        return
    for node in _collect_condition_aggregates(first_stage.conditional):
        sig = _aggregate_full_signature(node)
        if sig is None or sig[2] or sig not in sig_to_alias:
            continue
        alias = _strip_local_namespace(sig_to_alias[sig])
        rendered = _render_aggregate(node)
        raise InvalidSyntaxException(
            f"WHERE clause aggregate `{rendered}` is also computed in the "
            f"SELECT (as `{alias}`); "
            + scalar_where_aggregate_advice(alias, node)
            + (f" Line: {line_no}" if line_no else "")
        )


def _validate_staged_where(
    select: SelectStatement, context: RuleContext, line_no: int | None
) -> None:
    """`then where` restriction: the same cross-row computation cannot appear
    in two different stages' predicates.

    Stage N's aggregates and windows compute over only the rows passing stages
    1..N-1, so an expression like `sum(z) by x` names a DIFFERENT value in
    each stage that gates on it — but spelled identically the spellings
    resolve to one concept address, and one concept has one value. Rather than
    silently letting the first stage's value answer for both, reject the
    ambiguity where the line is known."""
    if len(select.where_clauses) < 2:
        return
    first_stage_of: dict[str, int] = {}
    for index, stage in enumerate(select.where_clauses):
        # Expand nested parts too: a window's ORDER BY aggregate collides with
        # an earlier stage's bare gate the same way a top-level twin does. The
        # key is the LINEAGE node's rendering, so spellings normalize — a named
        # metric collides with its literal expansion, which is what makes the
        # address-keyed `_staged_condition_labels` split safe downstream.
        parts = collect_cross_row_parts(
            stage.conditional, select.local_concepts, context.environment, set()
        )
        seen: set[str] = set()
        while parts:
            part = parts.pop()
            key = str(part)
            if key in seen:
                continue
            seen.add(key)
            for child in _child_exprs(part):
                parts.extend(
                    collect_cross_row_parts(
                        child, select.local_concepts, context.environment, set()
                    )
                )
            earlier = first_stage_of.setdefault(key, index)
            if earlier != index:
                raise InvalidSyntaxException(
                    f"`then where` stages {earlier + 1} and {index + 1} both "
                    f"gate on the same computation ({part}); each stage "
                    f"computes it over a different row population, so the "
                    f"shared spelling is ambiguous. Give one of them a "
                    f"distinct expression (e.g. an inline filter) or flatten "
                    f"the stages" + (f"; Line: {line_no}" if line_no else "")
                )


def _validate_having_aggregates_match_select(
    select: SelectStatement,
    context: RuleContext,
    allowed_addresses: set[str],
    line_no: int | None,
) -> None:
    """Reject inline HAVING aggregates the build layer has no resolution for.

    A HAVING aggregate that matches a SELECT item (by operator, args, and
    ``by`` grain) is rewritten here to reference the alias directly. Without
    this the renderer re-inlines the AggregateWrapper, which breaks when
    intermediate CTEs have already aggregated away the row-level inputs.

    Of the rest, the build-time normalization pass
    (``trilogy.core.having_normalization``) promotes grain-safe aggregates to
    hidden outputs and routes finer/off-projection references through the
    grain-key semijoin. The only unresolvable shape — rejected here, where the
    line position is known — is an in-projection aggregate that would *grow*
    the select grain if materialized (e.g. a nested ``avg(sum(x) by store.id)``
    over a finer key that is itself projected)."""
    if not select.having_clause:
        return
    # A SELECT ``by rollup sales.channel`` keeps source names while finalize
    # rewrites the matching HAVING ``by`` to its output aliases (``local.channel``)
    # — normalize both sides through the pure-rename map so they match.
    rename = {src: ref.address for src, ref in _alias_rename_map(select).items()}
    select_aggs = _select_aggregate_outputs(select, rename)
    sig_to_alias_addr = {sig: addr for sig, addr in select_aggs}
    base_targets: list[Any] | None = None
    base_components: set[str] = set()
    for node in _collect_condition_aggregates(select.having_clause.conditional):
        sig = _aggregate_full_signature(node, rename)
        if sig is None or sig in sig_to_alias_addr:
            continue
        if not _having_aggregate_may_grow_grain(node, sig, rename, allowed_addresses):
            continue
        # A grain-safe (non-fanning) aggregate is promoted to a hidden output
        # at build time.
        concept = arbitrary_to_concept(node, context.environment)
        if base_targets is None:
            base_targets, base_components = _select_base_grain(select, context)
        if not _promotion_grows_grain(
            concept, base_targets, base_components, context.environment
        ):
            continue
        raise _having_grows_grain_error(node, line_no)
    _substitute_having_alias_refs(select, context, sig_to_alias_addr, rename)


def _having_aggregate_may_grow_grain(
    node: Any, sig: Any, rename: dict[str, str], allowed_addresses: set[str]
) -> bool:
    _, _, by = sig
    # Bare aggregates without an explicit ``by`` (and without a nested
    # aggregate input) compute at the SELECT grain; the renderer can
    # inline them safely from the same source columns.
    if not by and not _aggregate_node_has_nested_aggregate(node):
        return False
    # References outside the projection route to the build-time grain-key
    # semijoin — the whole leaf becomes `key in (filter key where ...)`.
    inner = _macro_inner_aggregate(node)
    refs = (inner if inner is not None else node).concept_arguments
    return not any(
        rename.get(ref.address, ref.address) not in allowed_addresses for ref in refs
    )


def _select_base_grain(
    select: SelectStatement, context: RuleContext
) -> tuple[list[Any], set[str]]:
    base_targets = [item.concept for item in select.selection]
    base_components = Grain.from_concepts(
        base_targets,
        where_clause=None,
        environment=context.environment,
        local_concepts=select.local_concepts,
    ).components
    return base_targets, base_components


def _having_grows_grain_error(node: Any, line_no: int | None) -> InvalidSyntaxException:
    rendered = _render_aggregate(node)
    return InvalidSyntaxException(
        f"HAVING clause aggregate `{rendered}` is not in the SELECT "
        f"projection and would change the select grain if added (line "
        f"{line_no}). HAVING can only filter on off-grain or nested "
        f"aggregates that are also computed in the SELECT. Fix one of: "
        f"(a) add it to SELECT — prefix with `--` to keep it out of the "
        f"output rows, e.g. `select ..., --{rendered}`; (b) move the "
        f"filter to WHERE — for an aggregate condition on a non-output "
        f"grain, write the aggregate inline as `agg(x) by grain` directly "
        f"in WHERE."
    )


def _substitute_having_alias_refs(
    select: SelectStatement,
    context: RuleContext,
    sig_to_alias_addr: dict[Any, str],
    rename: dict[str, str],
) -> None:
    """Rewrite HAVING aggregates matching a SELECT item to the alias reference."""
    assert select.having_clause is not None
    sig_to_ref: dict[tuple[Any, tuple[str, ...], tuple[str, ...]], ConceptRef] = {}
    for sig, addr in sig_to_alias_addr.items():
        alias_concept = context.concepts.get(addr)
        if alias_concept is None:
            continue
        sig_to_ref[sig] = alias_concept.reference
    if sig_to_ref:
        new_conditional = _substitute_having_aggregates(
            select.having_clause.conditional, sig_to_ref, rename
        )
        if new_conditional is not select.having_clause.conditional:
            select.having_clause.conditional = new_conditional


def _replace_order_refs(
    order_by: OrderBy, replacements: ReferenceReplacements
) -> OrderBy:
    return OrderBy(
        items=[
            OrderItem(
                expr=(
                    item.expr.with_reference_replacement(replacements)
                    if hasattr(item.expr, "with_reference_replacement")
                    else item.expr
                ),
                order=item.order,
            )
            for item in order_by.items
        ]
    )


def _struct_field_accesses(
    access: ConceptRef | Function, path: str
) -> Iterator[tuple[str, Function]]:
    """Every address a field under `access` is read by, with the access: its
    path, and the concept a `struct<b>` field was declared from."""
    datatype = arg_to_datatype(access)
    if not isinstance(datatype, StructType):
        return
    for name, value in datatype.fields_map.items():
        field = Function(
            arguments=[access, name],
            operator=FunctionType.ATTR_ACCESS,
            arg_count=2,
            output_datatype=datatype.field_types[name],
            output_purpose=Purpose.PROPERTY,
        )
        yield f"{path}.{name}", field
        if isinstance(value, Concept):
            yield value.address, field
        yield from _struct_field_accesses(field, f"{path}.{name}")


def _read_order_by_struct_fields(
    select: SelectStatement, allowed_addresses: set[str]
) -> None:
    """Read an ORDER BY field of a projected struct from that output. An address
    two projected structs share names neither, so it stays an error."""
    assert select.order_by is not None
    accesses = [
        pair
        for output in select.output_components
        for pair in _struct_field_accesses(
            output, _strip_local_namespace(output.address)
        )
    ]
    counts = Counter(address for address, _ in accesses)
    replacements = [
        (address, access)
        for address, access in accesses
        if counts[address] == 1 and address not in allowed_addresses
    ]
    if replacements:
        select.order_by = _replace_order_refs(select.order_by, replacements)


def _rewrite_aliased_source_refs(select: SelectStatement) -> None:
    """Rewrite HAVING/ORDER BY references to a pure-rename source so they
    point at the SELECT alias. Mirrors `_substitute_having_aggregates`, but
    for plain ConceptRefs and extended to cover ORDER BY too."""
    rename_map = _alias_rename_map(select)
    if not rename_map:
        return
    replacements = [(src, ref) for src, ref in rename_map.items()]
    if select.having_clause:
        select.having_clause = select.having_clause.with_reference_replacement(
            replacements
        )
    if select.order_by:
        select.order_by = _replace_order_refs(select.order_by, replacements)


def _order_match_signature(
    node: Any, rename: Mapping[str, str]
) -> tuple[Any, ...] | None:
    """Signature for matching an ORDER BY aggregate to a projected SELECT output,
    normalizing pure-rename args through ``rename``. ``grouping()``/
    ``grouping_id()`` compare mode-insensitively (drop the ``by`` component): the
    rollup-mode alignment ``_fix_projection_grouping_mode`` applies to projections
    but not ORDER BY is irrelevant to the expression's identity."""
    base = _aggregate_full_signature(node)
    if base is None:
        return None
    op, args, by = base
    nargs = tuple(rename.get(a, a) for a in args)
    if op in _GROUPING_FNS:
        return (op, nargs)
    return (op, nargs, tuple(sorted(rename.get(b, b) for b in by)))


def _order_expr_signature(
    node: Any, rename: Mapping[str, str]
) -> tuple[Any, ...] | None:
    """Full structural signature of an ORDER BY expression, composing the
    window/aggregate/scalar signatures so a compound of aggregates (e.g.
    ``grouping(a) + grouping(b)``) can match a projected compound output."""
    if isinstance(node, Parenthetical):
        return _order_expr_signature(node.content, rename)
    wsig = _window_signature(node, rename)
    if wsig is not None:
        return ("win", wsig)
    asig = _order_match_signature(node, rename)
    if asig is not None:
        return ("agg", asig)
    if isinstance(node, ConceptRef):
        return ("ref", rename.get(node.address, node.address))
    if isinstance(node, Function):
        arg_sigs = []
        for arg in node.arguments:
            sig = _order_expr_signature(arg, rename)
            if sig is None:
                return None
            arg_sigs.append(sig)
        return ("fn", node.operator, tuple(arg_sigs))
    if isinstance(node, (AggregateWrapper, NavigationWindowItem, NumberingWindowItem)):
        return None
    return ("lit", type(node).__name__, str(node))


def _select_order_expr_outputs(
    select: SelectStatement, rename: Mapping[str, str]
) -> dict[tuple[Any, ...], ConceptRef]:
    """Map each expression-producing select item's full signature to its output
    ref (first wins). Bare renames are handled by ``_alias_rename_map``; only
    derived shapes (functions, aggregates, windows) register here."""
    results: dict[tuple[Any, ...], ConceptRef] = {}
    for item in select.selection:
        if not isinstance(item.content, ConceptTransform):
            continue
        sig = _order_expr_signature(item.content.function, rename)
        if sig is not None and sig[0] in ("fn", "agg", "win"):
            results.setdefault(sig, item.content.output.reference)
    return results


def _substitute_order_by_outputs(select: SelectStatement) -> None:
    """Rewrite ORDER BY expressions that match a projected SELECT output —
    windows, scalar-derived expressions, aggregates, and compounds thereof — to
    reference that output's alias. The ordering scope operates over the
    projected rows, so an inline expression identical to a (possibly hidden)
    output is just sorting by that materialized column; re-deriving it instead
    re-references source columns a grouped final node no longer exposes
    (ungrouped-column binder errors). Mirrors the ``_substitute_having_*``
    passes."""
    if not select.order_by:
        return
    rename = {src: ref.address for src, ref in _alias_rename_map(select).items()}
    sig_to_ref = _select_order_expr_outputs(select, rename)
    if not sig_to_ref:
        return

    def match(node: Any) -> ConceptRef | None:
        if isinstance(node, ConceptRef):
            return None
        sig = _order_expr_signature(node, rename)
        return sig_to_ref.get(sig) if sig is not None else None

    new_items: list[OrderItem] = []
    changed = False
    for item in select.order_by.items:
        new_expr = _substitute_condition_tree(item.expr, match)
        if new_expr is not item.expr:
            changed = True
            new_items.append(OrderItem(expr=new_expr, order=item.order))
        else:
            new_items.append(item)
    if changed:
        select.order_by = OrderBy(items=new_items)


def _validate_order_by_aggregates(select: SelectStatement, line_no: int | None) -> None:
    """Reject inline aggregates in ORDER BY that are not SELECT outputs.
    ORDER BY may only reference an aggregate via its SELECT
    alias, so an inline one that has no matching projection is an error — add it
    to SELECT (``--`` to keep it out of the output rows) and order by the alias.
    """
    if not select.order_by:
        return
    sig_to_alias = {
        sig: _strip_local_namespace(addr)
        for sig, addr in _select_aggregate_outputs(select)
    }
    for item in select.order_by.items:
        aggregates = _collect_condition_aggregates(item.expr)
        if not aggregates:
            continue
        rendered = _render_aggregate(aggregates[0])
        sig = _aggregate_full_signature(aggregates[0])
        alias = sig_to_alias.get(sig) if sig is not None else None
        if alias is not None:
            hint = (
                f"order by the SELECT alias `{alias}` instead (`order by {alias} desc`)"
            )
        else:
            hint = (
                f"add it to SELECT — prefix with `--` to keep it out of the output "
                f"rows — and order by the alias, e.g. "
                f"`select ..., --{rendered} as g order by g desc`"
            )
        raise InvalidSyntaxException(
            f"ORDER BY contains aggregate `{rendered}` (line {line_no}), which is "
            f"not a SELECT output. Aggregates cannot be computed in the ordering "
            f"scope; {hint}."
        )


def _resolve_where_refs(select: SelectStatement, context: RuleContext) -> None:
    """Point the WHERE's undefined references at the concepts defined since."""
    assert select.where_clause is not None
    replacements: list[tuple[str, ConceptRef]] = []
    for x in select.where_clause.concept_arguments:
        if isinstance(x, UndefinedConcept):
            validate = context.concepts.get(x.address)
            if validate:
                replacements.append((x.address, validate.reference))
            else:
                _raise_undefined(
                    context,
                    x.address,
                    x.metadata.line_number if x.metadata else None,
                )
    if replacements:
        select.where_clauses = [
            wc.with_reference_replacement(replacements) for wc in select.where_clauses
        ]


def _reject_scalar_where_local_aggregate(
    select: SelectStatement, context: RuleContext, line_no: int | None
) -> None:
    # A WHERE-clause aggregate that equals a SELECT output is only restricted for a
    # SCALAR select (no grouping key). With a concrete grain the WHERE aggregate
    # computes at the select grain over the WHERE-unfiltered universe (its own CTE),
    # a valid pre-aggregation gate distinct from the post-filter SELECT/HAVING
    # aggregate. A scalar select has no grain to anchor that gate and the planner
    # drops sibling row filters, so keep redirecting it to HAVING.
    first_where_stage = select.first_where_stage
    if not first_where_stage or select.grain.components:
        return
    locally_derived = select.locally_derived
    for cref in first_where_stage.concept_arguments:
        concept = context.concepts.get(cref.address)
        if concept is None or isinstance(concept, UndefinedConcept):
            continue
        lineage = concept.lineage
        is_aggregate = False
        if isinstance(lineage, Function) and (
            lineage.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        ):
            is_aggregate = True
        if isinstance(lineage, AggregateWrapper) and (
            lineage.function.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        ):
            is_aggregate = True
        if is_aggregate and concept.address in locally_derived:
            raise SyntaxError(
                f"Cannot reference an aggregate derived in the select "
                f"({concept.address}) in the same statement where clause; "
                + scalar_where_aggregate_advice(
                    _strip_local_namespace(concept.address), lineage
                )
                + f" Line: {line_no}"
            )
    _validate_where_aggregate_matches_select(select, line_no)


def _validate_having(
    select: SelectStatement,
    context: RuleContext,
    allowed_addresses: set[str],
    line_no: int | None,
) -> None:
    assert select.having_clause is not None
    # Point HAVING windows at their materialized SELECT alias before
    # validating refs, so the window's inner aggregate input isn't treated
    # as a required (and absent) output column.
    _substitute_having_windows(select)
    # Point HAVING scalar-derived expressions (e.g. coalesce) at their SELECT
    # alias too, so a filter on a derived output resolves to the materialized
    # column instead of re-deriving its (now-absent) inner argument.
    _substitute_having_derived(select)
    # Routing a resolvable non-output HAVING reference (hidden aggregate
    # promotion, grain-key semijoin) happens at build time in
    # ``trilogy.core.having_normalization``; here only genuinely undefined
    # references fail, with line positions the build layer lacks.
    undefined_in_having: list[str] = []
    for cref in select.having_clause.concept_arguments:
        addr = cref.address
        if addr in select.local_concepts or addr in undefined_in_having:
            continue
        if _is_unresolved(context, addr):
            undefined_in_having.append(addr)
    if undefined_in_having:
        refs = ", ".join(f"'{a}'" for a in undefined_in_having)
        verb = "is" if len(undefined_in_having) == 1 else "are"
        raise SyntaxError(
            f"HAVING references {refs}, which {verb} not defined (line "
            f"{line_no}). Check for a typo or import the relevant concept."
        )
    _validate_having_aggregates_match_select(
        select, context, allowed_addresses, line_no
    )


def _validate_order_by(
    select: SelectStatement, allowed_addresses: set[str], line_no: int | None
) -> None:
    assert select.order_by is not None
    # Resolve inline ORDER BY expressions that match a projected output
    # (windows, scalar derivations, aggregates) to that output's alias
    # before validating refs, so an expression identical to a (possibly
    # hidden) projection sorts by the materialized column rather than
    # re-deriving source columns the final node no longer exposes.
    _substitute_order_by_outputs(select)
    _read_order_by_struct_fields(select, allowed_addresses)
    for cref in select.order_by.concept_arguments:
        if cref.address not in allowed_addresses:
            raise SyntaxError(
                f"ORDER BY references '{cref.address}', which is not in the "
                f"SELECT projection (line {line_no}). Add it to SELECT to "
                f"sort by it — prefix with `--` to keep it out of the output "
                f"rows, e.g. `select ..., --{cref.address} "
                f"order by {cref.address} asc`."
            )
    _validate_order_by_aggregates(select, line_no)


def _validate_syntax(select: SelectStatement, context: RuleContext) -> None:
    line_no = select.meta.line_number if select.meta else None
    if select.where_clause:
        _resolve_where_refs(select, context)
    _rewrite_aliased_source_refs(select)
    allowed_addresses = {
        x.address for x in select.output_components
    } | select.alias_source_addresses
    _reject_scalar_where_local_aggregate(select, context, line_no)
    _validate_staged_where(select, context, line_no)
    if select.having_clause:
        _validate_having(select, context, allowed_addresses, line_no)
    if select.order_by:
        _validate_order_by(select, allowed_addresses, line_no)
