"""A select's grouping sets carried to the outputs that read them: grouped
passthroughs, identity outputs and the HAVING's grouping flags."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace as dc_replace
from typing import Any, cast

from trilogy.core.construction.concepts import arbitrary_to_concept
from trilogy.core.enums import (
    AggregateGroupingMode,
    FunctionType,
    Granularity,
    Modifier,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.having_normalization.aggregates import (
    _aggregate_full_signature,
    _child_exprs,
    _collect_standard_grouping_wrappers,
    _concept_address,
    _is_grouping_aggregate,
    _is_standard_grouping_aggregate,
    _is_window_item,
)
from trilogy.core.having_normalization.substitution import _substitute_condition_tree
from trilogy.core.models.author.concept import (
    ConceptRef,
    Grain,
    UndefinedConcept,
    UndefinedConceptFull,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    Function,
    NavigationWindowItem,
    NumberingWindowItem,
)
from trilogy.core.models.author.lineage import RowsetItem
from trilogy.core.statements.author import ConceptTransform, SelectItem, SelectStatement
from trilogy.parsing.v2.rules_context import RuleContext
from trilogy.parsing.v2.select_finalize.aliases import _alias_rename_map
from trilogy.parsing.v2.select_finalize.undefined import _is_unresolved


def _item_lineage(item: Any, context: RuleContext) -> Any:
    """The lineage expression behind a select item, whether it is an inline
    ``ConceptTransform`` or a by-name reference to an ``auto`` concept."""
    content = item.content
    if isinstance(content, ConceptTransform):
        return content.output.lineage
    if not isinstance(content, ConceptRef):
        return None
    concept = context.concepts.get(content.address)
    if concept is None or isinstance(concept, (UndefinedConcept, UndefinedConceptFull)):
        return None
    return concept.lineage


def _select_rollup_spec(
    select: SelectStatement,
    context: RuleContext,
) -> tuple[AggregateGroupingMode, list[Any], list[list[Any]]] | None:
    """The query's SELECT-level grouping spec (mode, by, grouping_sets) from a
    ``by rollup (…)`` / ``by cube (…)`` / ``by grouping sets (…)`` clause."""
    grouping = select.grouping
    if grouping is None:
        return None
    return (
        grouping.mode,
        list(grouping.by),
        [list(g) for g in grouping.grouping_sets],
    )


def _lineage_reaches(
    lineage: Any, context: RuleContext, predicate: Callable[[Any], bool], seen: set[str]
) -> bool:
    """True when a node matching ``predicate`` is reachable from ``lineage``,
    descending through by-name ``ConceptRef``s into their concept lineages so a
    named ``auto`` concept is inspected too. A rowset output is a materialized
    boundary (its aggregates ran inside the rowset's own pass), so descent stops
    at a ``RowsetItem`` lineage — not an ``Expr`` node, so ``_child_exprs`` yields
    nothing. ``seen`` guards against cyclic lineage."""
    if predicate(lineage):
        return True
    if isinstance(lineage, ConceptRef):
        if lineage.address in seen:
            return False
        seen.add(lineage.address)
        concept = context.concepts.get(lineage.address)
        if concept is None or isinstance(
            concept, (UndefinedConcept, UndefinedConceptFull)
        ):
            return False
        return _lineage_reaches(concept.lineage, context, predicate, seen)
    return any(
        _lineage_reaches(child, context, predicate, seen)
        for child in _child_exprs(lineage)
    )


def _is_ungrouped_aggregate(node: Any) -> bool:
    """A projection aggregate with no explicit ``by`` grain — the operand the
    SELECT-level grouping spec applies to. Covers plain aggregates (sum/count/…)
    and the ``grouping()``/``grouping_id()`` level indicators alike."""
    return (
        isinstance(node, AggregateWrapper)
        and node.grouping == AggregateGroupingMode.STANDARD
        and not node.by
    )


def _collect_ungrouped_aggregates_deep(
    lineage: Any, context: RuleContext, seen: set[str]
) -> list[AggregateWrapper]:
    """Un-grouped aggregate wrappers reachable from a lineage, descending through
    by-name ``ConceptRef``s into their concept lineages — so a named
    ``auto t <- sum(x)`` (or a ``grouping()`` buried inside a derived level
    concept) referenced in the SELECT still inherits the grouping spec. Window
    partition and ordering expressions are included because their aggregates
    execute over the enclosing SELECT's grouped rows. The ``seen`` set guards
    against cyclic lineage."""
    found: list[AggregateWrapper] = []
    if isinstance(lineage, ConceptRef):
        if lineage.address in seen:
            return found
        seen.add(lineage.address)
        concept = context.concepts.get(lineage.address)
        if concept is None or isinstance(
            concept, (UndefinedConcept, UndefinedConceptFull)
        ):
            return found
        return _collect_ungrouped_aggregates_deep(concept.lineage, context, seen)
    if _is_ungrouped_aggregate(lineage):
        found.append(cast(AggregateWrapper, lineage))
    for child in _child_exprs(lineage):
        found.extend(_collect_ungrouped_aggregates_deep(child, context, seen))
    if isinstance(lineage, (NavigationWindowItem, NumberingWindowItem)):
        for child in [
            *lineage.over,
            *(item.expr for item in lineage.order_by),
        ]:
            found.extend(_collect_ungrouped_aggregates_deep(child, context, seen))
    return found


def _validate_grouping_args_are_concepts(
    select: SelectStatement, context: RuleContext
) -> None:
    """``grouping(arg)``/``grouping_id(arg)`` must reference a concept, not an
    inline expression. DuckDB (and standard SQL) require the argument to *be* one
    of the GROUP BY keys; the planner materializes a `by rollup (coalesce(a,b))`
    key as a column and groups by position, but the inline ``grouping(coalesce(a,b))``
    re-emits the expression and never matches that column → BinderException
    ("GROUPING child must be a grouping column"). The fix is to name the
    expression as a concept and use it in both places, so reject the inline form
    here with that guidance rather than emitting invalid SQL."""
    for item in select.selection:
        lineage = _item_lineage(item, context)
        if lineage is None:
            continue
        for wrapper in _collect_standard_grouping_wrappers(lineage):
            for arg in wrapper.function.arguments:
                if isinstance(arg, ConceptRef):
                    continue
                raise InvalidSyntaxException(
                    f"{wrapper.function.operator.value}() requires a concept "
                    f"(column) reference as its argument, not an inline expression "
                    f"like '{arg}'. Assign the expression to a named concept and "
                    f"use that concept in both the grouping key and grouping() - "
                    f"e.g. `auto channel <- coalesce(a, b); select *rollup((select "
                    f"..., grouping(channel) ...), channel);`."
                )


def _propagate_select_grouping(select: SelectStatement, context: RuleContext) -> None:
    """Apply the SELECT-level ``by rollup (…)`` spec to every aggregate feeding the
    projection that has no explicit ``by`` grain, so all measures — and the
    ``grouping()`` level indicators — compute in ONE grouping pass.

    This is what makes multi-level grouping a select property: there is no
    per-aggregate rollup to distribute inconsistently, so the planner can never
    split one measure's operands across grouping modes (the failure that emitted
    invalid ``GROUP BY ROLLUP`` SQL). Mutates each wrapper in place (dataclasses)
    so by-name ``auto`` concepts are fixed at their canonical address.

    With no spec, a stray ``grouping()`` has no enclosing grouping set to anchor
    it (its grain would be unresolvable and recurse) — reject it here."""
    # WHERE is evaluated before grouping, so `grouping()` there has no grouping
    # set to anchor to; it would otherwise materialize as a standalone groupless
    # GROUPING() CTE -> DuckDB "GROUPING statement cannot be used without groups".
    # (HAVING grouping() is fine: it runs post-aggregation against a real group
    # key, even without an explicit rollup spec.)
    if select.where_clause is not None and _collect_standard_grouping_wrappers(
        select.where_clause.conditional
    ):
        raise InvalidSyntaxException(
            "grouping()/grouping_id() cannot be used in a WHERE clause: WHERE is "
            "evaluated before grouping, so there is no grouping set to anchor to. "
            "It is a post-aggregate level indicator - use it in SELECT / HAVING / "
            "ORDER BY of the select a `rollup(...)`/`cube(...)`/`grouping_sets(...)` "
            "call wraps (e.g. filter subtotal rows in its HAVING: "
            "`having grouping(state) = 1`)."
        )
    spec = select.grouping
    if spec is None:
        # No grouping to propagate: reject a stray projected grouping(), whether
        # inline or reached through a named `auto g <- grouping(x)` concept — both
        # render a groupless GROUPING() CTE -> DuckDB "GROUPING statement cannot be
        # used without groups". A grouping() sharing a lineage with a window is the
        # valid q70 post-aggregation label (the grain guard keeps it out of the
        # grain and it renders against the window's aggregate GROUP BY), so a window
        # anywhere in the item's reachable lineage exempts it.
        for item in select.selection:
            lineage = _item_lineage(item, context)
            if lineage is None or not _lineage_reaches(
                lineage, context, _is_standard_grouping_aggregate, set()
            ):
                continue
            if _lineage_reaches(lineage, context, _is_window_item, set()):
                continue
            raise InvalidSyntaxException(
                "grouping()/grouping_id() has no meaning without a grouping set: "
                "write it inside the select a `rollup((select ...), keys)` / "
                "`cube(...)` / `grouping_sets(...)` call wraps, and read it from "
                "there (`with r as rollup((select ..., grouping(k) as g), k);` "
                "then `r.g`)."
            )
        return
    _validate_grouping_args_are_concepts(select, context)
    _normalize_grouping_args_to_rollup_keys(select, context)
    # The spec itself rides SelectLineage.grouping and is applied to un-pinned
    # aggregates by the build factory — select-scoped by construction, so no
    # shared authoring object is ever mutated with it. Here we only detect
    # whether any projection aggregate exists to carry the pass.
    seen: set[str] = set()
    carried = False
    for item in select.selection:
        lineage = _item_lineage(item, context)
        if lineage is None:
            continue
        if _collect_ungrouped_aggregates_deep(lineage, context, seen):
            carried = True
    # The spec travels only through aggregates; a passthrough of a
    # pre-aggregated (rowset) measure has none, so without this the spec
    # would silently drop when nothing carries it (q05) — and a passthrough
    # next to a fresh aggregate would emit as a bare, ungrouped column in the
    # ROLLUP CTE. Re-aggregate the passthroughs, or raise.
    _apply_grouping_to_passthroughs(select, context, spec, carried)
    # After passthrough validation — the injected flags are themselves
    # spec-carrying aggregates and would otherwise mask the keys-only /
    # non-additive-passthrough errors above.
    _inject_grouping_identity_outputs(select, context)


_REAGGREGABLE_OPERATORS = {FunctionType.SUM, FunctionType.COUNT}


def _underlying_aggregate_operators(
    lineage: Any, context: RuleContext, seen: set[str]
) -> set[FunctionType]:
    """The aggregate operators a passthrough projection is materialized from,
    descending through by-name ``ConceptRef``s (``auto`` concepts) and rowset
    outputs (``RowsetItem`` content). Unlike ``_lineage_reaches`` this
    deliberately crosses the rowset boundary: the question is not where the
    aggregate runs but whether the materialized value can be re-aggregated."""
    if isinstance(lineage, AggregateWrapper):
        return {lineage.function.operator}
    if isinstance(lineage, RowsetItem):
        return _underlying_aggregate_operators(lineage.content, context, seen)
    if isinstance(lineage, ConceptRef):
        if lineage.address in seen:
            return set()
        seen.add(lineage.address)
        concept = context.concepts.get(lineage.address)
        if concept is None or isinstance(
            concept, (UndefinedConcept, UndefinedConceptFull)
        ):
            return set()
        return _underlying_aggregate_operators(concept.lineage, context, seen)
    ops: set[FunctionType] = set()
    for child in _child_exprs(lineage):
        ops |= _underlying_aggregate_operators(child, context, seen)
    return ops


def _grouping_spec_key_addresses(spec: Any) -> set[str]:
    keys = {_concept_address(k) for k in spec.by}
    for grouping_set in spec.grouping_sets:
        keys |= {_concept_address(k) for k in grouping_set}
    return keys


def _leaf_concept_addresses(
    lineage: Any, context: RuleContext, key_addresses: set[str], seen: set[str]
) -> set[str]:
    """The leaf concept addresses a projection reads, descending by-name refs
    into their lineages. Descent stops at grouping-key refs (their derivation
    is irrelevant — they ARE the keys) and at rowset boundaries (a rowset
    output is a materialized value, not a function of the outer keys)."""
    if isinstance(lineage, ConceptRef):
        if lineage.address in key_addresses or lineage.address in seen:
            return {lineage.address}
        seen.add(lineage.address)
        concept = context.concepts.get(lineage.address)
        if (
            concept is None
            or isinstance(concept, (UndefinedConcept, UndefinedConceptFull))
            or concept.lineage is None
            or isinstance(concept.lineage, RowsetItem)
        ):
            return {lineage.address}
        return _leaf_concept_addresses(concept.lineage, context, key_addresses, seen)
    addresses: set[str] = set()
    for child in _child_exprs(lineage):
        addresses |= _leaf_concept_addresses(child, context, key_addresses, seen)
    return addresses


def _is_key_or_broadcast_projection(
    lineage: Any, context: RuleContext, key_addresses: set[str]
) -> bool:
    """True when every concept the projection reads is a grouping key or a
    single-row scalar — a key-derived dim (``case when chan = 1 …`` under
    ``rollup (chan, …)``, the q80 fold family), a broadcast scalar, or a
    constant. These need no aggregate carrier: the planner folds key functions
    into the grouped node and cross-joins single-row scalars."""
    for address in _leaf_concept_addresses(lineage, context, key_addresses, set()):
        if address in key_addresses:
            continue
        concept = context.concepts.get(address)
        if concept is not None and concept.granularity == Granularity.SINGLE_ROW:
            continue
        return False
    return True


def _has_aggregate_or_window(lineage: Any, context: RuleContext) -> bool:
    """True when the item already participates in the grouping pass (any
    aggregate wrapper — stamped, explicitly ``by``-grained, or a grouping()
    indicator) or is a window computed over it. ``_lineage_reaches`` stops at
    rowset boundaries, so a rowset passthrough does NOT count."""
    return _lineage_reaches(
        lineage,
        context,
        lambda n: isinstance(n, AggregateWrapper) or _is_window_item(n),
        set(),
    )


def _selection_has_undefined(select: SelectStatement, context: RuleContext) -> bool:
    """True when any SELECT projection references an undefined concept, mirroring
    the detection in ``finalize_select_statement``'s validation loop (a bare
    ``UndefinedConcept`` item, an undefined function argument, or a bare ref that
    resolves to nothing). Grouping-passthrough validation calls this to defer to
    the downstream undefined-concept error — which names the missing address and
    suggests the intended one (e.g. a rowset output referenced without its
    namespace) — instead of masking it with a generic ``found none``."""
    for item in select.selection:
        if item.is_undefined:
            return True
        content = item.content
        if isinstance(content, ConceptTransform):
            for arg in content.function.concept_arguments:
                if isinstance(
                    arg, (UndefinedConcept, UndefinedConceptFull)
                ) and _is_unresolved(context, arg.address):
                    return True
            continue
        addr = item.concept.address
        if select.local_concepts.get(addr) is None and _is_unresolved(context, addr):
            return True
    return False


def _apply_grouping_to_passthroughs(
    select: SelectStatement, context: RuleContext, spec: Any, stamped: bool
) -> None:
    """Carry a ``by rollup/cube/grouping sets`` spec on projections that are
    passthroughs of pre-aggregated (rowset) measures.

    The spec travels on aggregate wrappers, so a passthrough has no carrier:
    with no fresh aggregate in the SELECT the spec used to vanish silently —
    the query ran as a plain GROUP BY with zero subtotal rows (q05) — and next
    to a fresh aggregate the passthrough emitted as a bare, ungrouped column
    inside the ROLLUP CTE (BinderException). A SUM/COUNT-derived passthrough
    re-aggregates exactly with an implicit ``sum(...)``, matching the explicit
    fresh-aggregate form (leaf rows are single-group identities, subtotal rows
    sum them).

    Left alone: grouping keys and key-derived dims (the planner folds them
    into the grouped node), single-row scalars (broadcast cross join), and
    plain other-grain dims (join-back at leaf grain — NULL on subtotal rows is
    their defined semantics). When nothing was stamped, a measure that cannot
    be re-aggregated soundly (non-additive, or bare and un-aliased) would mean
    silently dropping the clause — raise with the explicit-form fix instead.

    Skipped entirely when the selection references an undefined concept: the
    'found none' raise below would otherwise mask the downstream undefined-concept
    error, which names the missing address and its likely fix (e.g. a rowset
    output referenced without its namespace)."""
    if _selection_has_undefined(select, context):
        return
    key_addresses = _grouping_spec_key_addresses(spec)
    clause = f"by {spec.mode.value.replace('_', ' ')}"
    wrapped = False
    for item in select.selection:
        content = item.content
        if not isinstance(content, ConceptTransform):
            _check_bare_passthrough(content, context, key_addresses, stamped, clause)
            continue
        if _wrap_transform_passthrough(
            select, content, context, key_addresses, stamped, clause
        ):
            wrapped = True
    if not stamped and not wrapped:
        raise InvalidSyntaxException(
            f"`{clause} (…)` requires at least one aggregate (or re-aggregable "
            f"pre-aggregated measure) in the select to group; found none."
        )


def _check_bare_passthrough(
    content: Any,
    context: RuleContext,
    key_addresses: set[str],
    stamped: bool,
    clause: str,
) -> None:
    """Raise when an un-aliased measure reference cannot carry an unstamped spec."""
    address = content.address if isinstance(content, ConceptRef) else None
    if (
        address is None
        or address in key_addresses
        or _has_aggregate_or_window(content, context)
        or _is_key_or_broadcast_projection(content, context, key_addresses)
    ):
        return
    if not stamped and _underlying_aggregate_operators(content, context, set()):
        raise InvalidSyntaxException(
            f"`{clause} (…)` cannot re-aggregate the bare measure "
            f"reference `{address}`. Alias it with an explicit aggregate "
            f"(e.g. `sum({address}) as {str(address).split('.')[-1]}_total`)."
        )


def _passthrough_source(content: ConceptTransform) -> Any:
    source: Any = content.function
    if (
        isinstance(source, Function)
        and source.operator == FunctionType.ALIAS
        and len(source.arguments) == 1
    ):
        source = source.arguments[0]
    return source


def _wrap_transform_passthrough(
    select: SelectStatement,
    content: ConceptTransform,
    context: RuleContext,
    key_addresses: set[str],
    stamped: bool,
    clause: str,
) -> bool:
    """Wrap a re-aggregable passthrough in an implicit ``sum``; True if wrapped."""
    source = _passthrough_source(content)
    if isinstance(source, ConceptRef) and source.address in key_addresses:
        return False
    if content.output.address in key_addresses:
        return False
    if _has_aggregate_or_window(content.function, context):
        return False
    if _is_key_or_broadcast_projection(content.function, context, key_addresses):
        return False
    operators = _underlying_aggregate_operators(content.function, context, set())
    if not operators:
        # a plain dim at finer/other grain: the planner fetches it through
        # a join-back at the leaf grain (NULL on subtotal rows), which is
        # its defined semantics — leave it alone
        return False
    if not operators.issubset(_REAGGREGABLE_OPERATORS):
        if stamped:
            return False
        raise InvalidSyntaxException(
            f"`{clause} (…)` cannot re-aggregate passthrough projection "
            f"`{content.output.address}`: it is not derived exclusively from "
            f"sum/count measures, so its subtotal rows have no well-defined "
            f"value. Aggregate it explicitly in the select instead (e.g. "
            f"`sum(x) as {content.output.name}`)."
        )
    # bare: the build factory applies the select's grouping spec
    aggregate = AggregateWrapper(
        function=context.function_factory.create_function([source], FunctionType.SUM),
    )
    content.function = aggregate
    # swap, don't mutate: the output object (or its lineage tree) may be the
    # alias's environment-registered definition
    content.output = dc_replace(content.output, lineage=aggregate)
    select.local_concepts[content.output.address] = content.output
    return True


def _normalize_grouping_args_to_rollup_keys(
    select: SelectStatement, context: RuleContext
) -> None:
    """Rewrite a ``grouping(<source>)`` argument to the rollup-key *alias* when the
    key is projected under one (``sales.channel as channel`` + ``by rollup
    (channel, …)``). DuckDB requires GROUPING's child to BE one of the GROUP BY
    ROLLUP columns; the rollup groups by the materialized alias column, not the
    source, so ``grouping(sales.channel)`` renders ``grouping(source_col)`` against
    a column absent from the GROUP BY → BinderException ("GROUPING child must be a
    grouping column"). Pointing the argument at the alias lines it up with the
    GROUP BY. Only renames whose alias is an actual rollup key are rewritten."""
    spec = select.grouping
    if spec is None:
        return
    rollup_key_addrs = {k.address for k in spec.by if hasattr(k, "address")}
    rename = {
        src: ref
        for src, ref in _alias_rename_map(select).items()
        if ref.address in rollup_key_addrs
    }
    if not rename:
        return
    for item in select.selection:
        lineage = _item_lineage(item, context)
        if lineage is None:
            continue
        for wrapper in _collect_standard_grouping_wrappers(lineage):
            wrapper.function.arguments = [
                rename.get(arg.address, arg) if isinstance(arg, ConceptRef) else arg
                for arg in wrapper.function.arguments
            ]


def _grouping_arg_key(wrapper: AggregateWrapper) -> tuple[Any, tuple[str, ...]]:
    """Mode/`by`-insensitive identity of a grouping wrapper (operator + args).
    Two ``grouping(a)`` wrappers share a key regardless of their grouping mode,
    so a HAVING wrapper can reuse an equivalent already projected in the SELECT."""
    return (
        wrapper.function.operator,
        tuple(_concept_address(a) for a in wrapper.function.arguments),
    )


def _existing_grouping_outputs(
    select: SelectStatement,
) -> dict[tuple[Any, tuple[str, ...]], ConceptRef]:
    """SELECT outputs that are themselves a ``grouping()``/``grouping_id()``
    wrapper, keyed mode-insensitively so a HAVING grouping can point at one
    instead of injecting a duplicate output."""
    results: dict[tuple[Any, tuple[str, ...]], ConceptRef] = {}
    for item in select.selection:
        if not isinstance(item.content, ConceptTransform):
            continue
        fn = item.content.function
        if isinstance(fn, AggregateWrapper) and _is_grouping_aggregate(fn):
            results.setdefault(_grouping_arg_key(fn), item.content.output.reference)
    return results


def _inject_grouping_identity_outputs(
    select: SelectStatement, context: RuleContext
) -> None:
    """Project a hidden ``grouping(key)`` flag for every grouping key of a
    ``by rollup/cube/grouping sets`` select.

    A grouping pass's row identity is (grouping keys + grouping-flag vector):
    the padded NULLs make the grand-total, a NULL-key subtotal, and a genuine
    NULL-key detail row collide on the visible dims alone. Materializing the
    flags as hidden outputs makes them part of the select grain, so every
    downstream consumer — join-backs between sibling window branches, rowset
    boundaries — keys rollup rows on a true identity instead of fanning the
    collided rows out (q86). Wrappers are left un-stamped: the build factory
    applies the select's grouping spec to every un-pinned aggregate."""
    from trilogy.core.functions.factory import FunctionFactory

    grouping = select.grouping
    if grouping is None:
        return
    keys: list[Any] = list(grouping.by)
    for grouping_set in grouping.grouping_sets:
        keys.extend(grouping_set)
    if not keys:
        return
    reuse = _existing_grouping_outputs(select)
    factory = FunctionFactory(context.environment)
    seen: set[tuple[Any, tuple[str, ...]]] = set()
    for key in keys:
        if not isinstance(key, ConceptRef):
            continue
        wrapper = AggregateWrapper(
            function=factory.create_function([key], FunctionType.GROUPING)
        )
        arg_key = _grouping_arg_key(wrapper)
        if arg_key in seen or arg_key in reuse:
            continue
        seen.add(arg_key)
        concept = arbitrary_to_concept(wrapper, context.environment)
        select.selection.append(
            SelectItem(
                content=ConceptTransform(function=wrapper, output=concept),
                modifiers=[Modifier.HIDDEN],
            )
        )
        select.local_concepts[concept.address] = concept


def _extend_grain_with_grouping_identity(
    select: SelectStatement, grain: Grain
) -> Grain:
    """Under a grouping spec the visible dims are not a row identity (rollup
    NULL-padding collides subtotal/total rows with genuine NULL-key rows); the
    projected grouping() flags — including the injected hidden ones — complete
    it, so fold them into the select grain."""
    if select.grouping is None:
        return grain
    flag_addresses = [
        ref.address
        for ref in _existing_grouping_outputs(select).values()
        if ref.address not in grain.components
    ]
    if not flag_addresses:
        return grain
    ordered = list(grain.component_order) + flag_addresses
    return Grain(
        components=set(ordered),
        component_order=ordered,
        where_clause=grain.where_clause,
    )


def _substitute_window_grouping_outputs(select: SelectStatement) -> None:
    outputs = _existing_grouping_outputs(select)
    if not outputs:
        return

    def match(node: Any) -> ConceptRef | None:
        if not _is_grouping_aggregate(node):
            return None
        return outputs.get(_grouping_arg_key(node))

    for item in select.selection:
        if not isinstance(item.content, ConceptTransform):
            continue
        function = item.content.function
        if not isinstance(function, (NavigationWindowItem, NumberingWindowItem)):
            continue
        rewritten = _substitute_condition_tree(function, match)
        if rewritten is function:
            continue
        item.content.function = rewritten
        if not isinstance(
            item.content.output, (UndefinedConcept, UndefinedConceptFull)
        ):
            # swap, don't mutate: the output object may be the alias's
            # environment-registered definition
            item.content.output = dc_replace(item.content.output, lineage=rewritten)
            select.local_concepts[item.content.output.address] = item.content.output
        else:
            item.content.output.lineage = rewritten


def _promote_having_grouping_to_outputs(
    select: SelectStatement, context: RuleContext
) -> None:
    """A ``grouping()``/``grouping_id()`` in HAVING (restricting a rollup to
    specific levels) has no independent grain — its grain *is* the rollup's. But
    when a downstream CTE is introduced (e.g. a rowset-membership filter pushes
    the aggregate behind an extra layer), the bare ``grouping(col)`` strands in a
    groupless scope and DuckDB rejects it ("GROUPING function is not supported
    here"). Promote each such wrapper to a hidden SELECT output, which co-locates
    it in the ROLLUP CTE, and point the HAVING reference at that output — exactly
    the manual ``select ..., --grouping(...) as g having ... g ...`` workaround.

    Runs before the SELECT loop so the injected outputs are materialized through
    the normal machinery. Aggregates other than grouping are left to the existing
    HAVING validation: only grouping is unconditionally safe to co-locate.
    """
    if not select.having_clause:
        return
    spec = _select_rollup_spec(select, context)
    if spec is None:
        return
    wrappers = _collect_standard_grouping_wrappers(select.having_clause.conditional)
    if not wrappers:
        return
    reuse = _existing_grouping_outputs(select)
    sig_to_ref: dict[tuple[Any, tuple[str, ...], tuple[str, ...]], ConceptRef] = {}
    for wrapper in wrappers:
        # left un-stamped: the build factory applies the select's grouping spec
        # to every un-pinned aggregate in the projection scope
        sig = _aggregate_full_signature(wrapper)
        if sig is None or sig in sig_to_ref:
            continue
        existing = reuse.get(_grouping_arg_key(wrapper))
        if existing is not None:
            sig_to_ref[sig] = existing
            continue
        concept = arbitrary_to_concept(wrapper, context.environment)
        select.selection.append(
            SelectItem(
                content=ConceptTransform(function=wrapper, output=concept),
                modifiers=[Modifier.HIDDEN],
            )
        )
        # Seed local_concepts so grain calc (which runs next, before the SELECT
        # loop materializes the item) can resolve the freshly minted output.
        select.local_concepts[concept.address] = concept
        sig_to_ref[sig] = concept.reference

    def match(node: Any) -> ConceptRef | None:
        sig = _aggregate_full_signature(node)
        return sig_to_ref.get(sig) if sig is not None else None

    new_conditional = _substitute_condition_tree(
        select.having_clause.conditional, match
    )
    if new_conditional is not select.having_clause.conditional:
        select.having_clause.conditional = new_conditional
