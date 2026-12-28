"""The grain and keys a concept is read at in a select: what its lineage
resolves to there, and the aggregates and row-scalar peers it reads."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    AggregateGroupingMode,
    Derivation,
    FunctionClass,
    FunctionType,
    Purpose,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    UndefinedConcept,
    get_concept_arguments,
)
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    Parenthetical,
)
from trilogy.core.models.author.expressions import (
    _case_or_function_parts,
    inline_parts,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
    WindowItem,
)
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SubselectItem,
)
from trilogy.core.models.author.nested_windows import (
    _gather_nested_windows,
    _nested_window_grain_refs,
)

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


def _case_parts(expr: CaseWhen | CaseSimpleWhen | CaseElse) -> list[Any]:
    if isinstance(expr, CaseWhen):
        return [expr.comparison, expr.expr]
    if isinstance(expr, CaseSimpleWhen):
        return [expr.value_expr, expr.expr]
    return [expr.expr]


def reads_bare_aggregate(
    expr: Any, environment: Environment, _seen: set[str] | None = None
) -> bool:
    """Whether `expr` reads an aggregate with no `by`, which is evaluated at the
    select grain wherever it appears (`SelectGrain.bare_is_select_grain`). One
    `by` fixed keys, a `group ... by`, and a rowset's output (aggregated in the
    rowset's own select) are not. A concept is walked once: lineage is a DAG."""
    _seen = set() if _seen is None else _seen
    if isinstance(expr, AggregateWrapper):
        return not expr.by and expr.grouping == AggregateGroupingMode.STANDARD
    if isinstance(expr, Function):
        if expr.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
            return True
        if expr.operator == FunctionType.GROUP:
            return False
        return any(reads_bare_aggregate(a, environment, _seen) for a in expr.arguments)
    if isinstance(expr, (ConceptRef, Concept)):
        concept = environment.concepts.get(expr.address)
        if (
            concept is None
            or expr.address in _seen
            or concept.lineage is None
            or isinstance(concept.lineage, (WindowItem, RowsetItem))
        ):
            return False
        _seen.add(expr.address)
        return reads_bare_aggregate(concept.lineage, environment, _seen)
    if isinstance(expr, FunctionCallWrapper):
        return reads_bare_aggregate(expr.content, environment, _seen)
    if isinstance(expr, Parenthetical):
        return reads_bare_aggregate(expr.content, environment, _seen)
    if isinstance(expr, (Comparison, Conditional)):
        return reads_bare_aggregate(
            expr.left, environment, _seen
        ) or reads_bare_aggregate(expr.right, environment, _seen)
    if isinstance(expr, (CaseWhen, CaseSimpleWhen, CaseElse)):
        return any(
            reads_bare_aggregate(part, environment, _seen) for part in _case_parts(expr)
        )
    return False


def window_orders_by_bare_aggregate(window: Any, environment: Environment) -> bool:
    """A window ordered by, or reading, an aggregate with no `by`: that value
    is read at the select grain, so the window is a value per select-grain
    tuple."""
    if not isinstance(window, (NumberingWindowItem, NavigationWindowItem)):
        return False
    if any(reads_bare_aggregate(o.expr, environment) for o in window.order_by):
        return True
    return isinstance(window, NavigationWindowItem) and reads_bare_aggregate(
        window.content, environment
    )


def _window_select_grain(
    lineage: Any, keys: set[str] | None, grain: Grain, environment: Environment
) -> list[str] | None:
    """The raw select grain a window ordered by a bare aggregate is keyed on,
    when its own keys do not already hold it."""
    if not window_orders_by_bare_aggregate(lineage, environment):
        return None
    # a ROLLUP's grouping() flags mark its rows; they are not dimensions
    raw = [
        a
        for a in raw_select_grain(grain, environment)
        if (c := environment.concepts.get(a)) is not None
        and c.derivation != Derivation.AGGREGATE
    ]
    return None if set(raw) <= set(keys or ()) else raw


def raw_select_grain(grain: Grain, environment: Environment) -> list[str]:
    """The grain an aggregate with no `by` is evaluated at: the select grain,
    with each key computed from a window ordered by such an aggregate
    (`top_x_by_metric`'s bucket) read as that window's own keys, since the
    aggregate cannot be grouped by a value computed from it."""
    out: list[str] = []
    for address in grain.component_order:
        concept = environment.concepts.get(address)
        lineage = concept.lineage if concept is not None else None
        if lineage is not None and any(
            window_orders_by_bare_aggregate(w, environment)
            for w in _gather_nested_windows(lineage)
        ):
            out.extend(
                r.address
                for r in _nested_window_grain_refs(lineage)
                if r.address != address
            )
        else:
            out.append(address)
    return list(dict.fromkeys(out))


def _grain_concept_refs(grain: Grain, environment: Environment) -> list[ConceptRef]:
    out: list[ConceptRef] = []
    for address in grain.component_order:
        concept = environment.concepts.get(address)
        if concept is None:
            # A select-local virtual (an injected grouping() flag) lives only
            # in the select's local scope; it is grain-relevant downstream but
            # is not a pinnable dimension here.
            continue
        out.append(concept.reference)
    return out


def _aggregate_pinnable_grain_refs(
    grain: Grain, environment: Environment
) -> list[ConceptRef]:
    """Grain components usable as a bare aggregate's pinned ``by`` dims.

    A grouping-set identity (``grouping()``/``grouping_id()``) is an *output*
    of its grouping pass, not a grouping dimension: it enters the select grain
    as row identity (rollup NULL-padding makes the visible dims non-unique),
    but pinning sibling aggregates by it is circular — flag A's ``by`` would
    contain flag B and vice versa (build RecursionError)."""
    out: list[ConceptRef] = []
    for address in grain.component_order:
        concept = environment.concepts.get(address)
        if concept is None:
            continue
        lineage = concept.lineage
        if isinstance(lineage, AggregateWrapper) and lineage.function.operator in (
            FunctionType.GROUPING,
            FunctionType.GROUPING_ID,
        ):
            continue
        rows = _rows_beside_bare_aggregate(concept, environment)
        out += [concept.reference] if rows is None else rows
    return list({r.address: r for r in out}.values())


def _rows_beside_bare_aggregate(
    concept: Concept, environment: Environment
) -> list[ConceptRef] | None:
    """The row keys of a value mixing a bare aggregate and a row (`count(x) +
    z`), or None for another value. Its aggregate is at the select grain, which
    a value computed from it cannot be a key of: the row is the key, for every
    bare aggregate beside it too (`SelectGrain.bare_is_select_grain`)."""
    if (
        concept.derivation != Derivation.BASIC
        or concept.address in concept.grain.components
        or not concept.grain.components
        or not _reads_bare_aggregate(concept.lineage, environment)
    ):
        return None
    return [
        c.reference
        for a in concept.grain.component_order
        if (c := environment.concepts.get(a)) is not None
    ]


def _row_grain_concept_refs(expr) -> list[ConceptRef]:
    """Concept arguments that determine a row-wise expression's grain.

    Unlike the flat ``.concept_arguments`` property, a navigation window's
    ``order by`` is excluded: lead/lag emit one value per operand row, so the
    order-by is internal navigation, not a grain dimension. Flattening it up
    would let a wrapping row-op descend the order key to ITS key (a window
    ``order by date.week_seq`` drags the result to date.id), finer than the
    window lives at and blocking the round-into-window merge (q2.1). The
    window's own grain (``_navigation_window_to_concept``) still includes its
    order-by; only outer inference excludes it. Unhandled node types fall back
    to the flat property, preserving prior behavior."""
    if isinstance(expr, ConceptRef):
        return [expr]
    if isinstance(expr, FunctionCallWrapper):
        return _row_grain_concept_refs(expr.content)
    if isinstance(expr, Parenthetical):
        return _row_grain_concept_refs(expr.content)
    if isinstance(expr, NavigationWindowItem):
        out = _row_grain_concept_refs(expr.content)
        for item in expr.over:
            out += _row_grain_concept_refs(item)
        return out
    if isinstance(expr, Function):
        out = []
        for arg in expr.arguments:
            out += _row_grain_concept_refs(arg)
        return out
    if isinstance(expr, (Comparison, Conditional)):
        return _row_grain_concept_refs(expr.left) + _row_grain_concept_refs(expr.right)
    if isinstance(expr, Between):
        return (
            _row_grain_concept_refs(expr.left)
            + _row_grain_concept_refs(expr.low)
            + _row_grain_concept_refs(expr.high)
        )
    return list(get_concept_arguments(expr))


def _non_aggregate_row_refs(expr, environment: Environment) -> list[ConceptRef]:
    """Concept refs of an expression's NON-aggregate row-scalar parts. Aggregate
    boundaries (inline wrappers and refs to aggregate concepts) contribute
    nothing — their inputs are already collapsed and their grain arrives via
    `_aggregate_by_grain_refs`. Unhandled node types (windows, subselects)
    contribute nothing, preserving prior grain inference for those shapes."""
    if isinstance(expr, AggregateWrapper):
        return []
    if isinstance(expr, ConceptRef):
        concept = environment.concepts.get(expr.address)
        if concept is None or concept.is_aggregate:
            return []
        return [expr]
    if isinstance(expr, (FunctionCallWrapper, Parenthetical)):
        return _non_aggregate_row_refs(expr.content, environment)
    if isinstance(expr, (Function, CaseWhen, CaseSimpleWhen, CaseElse)):
        out: list[ConceptRef] = []
        for arg in _case_or_function_parts(expr):
            out += _non_aggregate_row_refs(arg, environment)
        return out
    if isinstance(expr, (Comparison, Conditional)):
        return _non_aggregate_row_refs(
            expr.left, environment
        ) + _non_aggregate_row_refs(expr.right, environment)
    return []


def _function_of_addresses(
    concept: Concept, addresses: set[str], environment: Environment
) -> bool:
    """Whether `concept` is a row scalar of `addresses` alone."""
    return _is_function_of(concept, addresses, environment, {})


def _is_function_of(
    concept: Concept,
    addresses: set[str],
    environment: Environment,
    memo: dict[str, bool],
) -> bool:
    # memoized per address down one walk: a lineage that reuses a parent along
    # several paths (`b <- a + a`) is a DAG, and a tree expansion costs 2**depth
    if concept.address in addresses:
        return True
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    known = memo.get(concept.address)
    if known is None:
        known = memo[concept.address] = all(
            _is_function_of(
                environment.concepts[ref.address], addresses, environment, memo
            )
            for ref in concept.lineage.concept_arguments
        )
    return known


def _pin_anchors(expr: Any) -> set[str]:
    if isinstance(expr, Function) and expr.operator == FunctionType.GRAIN_PIN:
        return {a.address for a in expr.arguments[1:] if isinstance(a, ConceptRef)}
    return set()


def _is_alias(expr: Any) -> bool:
    return isinstance(expr, Function) and expr.operator == FunctionType.ALIAS


def _renames_key(expr: Any, environment: Environment) -> bool:
    if not _is_alias(expr):
        return False
    source = environment.concepts.get(expr.concept_arguments[0].address)
    return source is not None and source.purpose == Purpose.KEY


def _aggregate_by_grain_refs(expr, environment: Environment) -> tuple[list[str], bool]:
    """Grain-determining addresses for a row-wise expression that combines
    aggregates (e.g. ``sum(a) + sum(b) by x, y``), plus whether any aggregate
    carried an explicit ``by``.

    By-aggregates contribute their ``by`` keys; abstract aggregates contribute
    nothing (they resolve to the enclosing select grain at build time). The
    aggregate *inputs* are never traversed: the aggregate has already collapsed
    them, so descending would surface source-datasource grain keys (often a
    surrogate primary key) and yield a spurious — frequently circular — grain.
    """
    refs: list[str] = []
    has_by = False
    if isinstance(expr, AggregateWrapper):
        if expr.by:
            for b in expr.by:
                refs.extend(a.address for a in get_concept_arguments(b))
            return refs, True
        return refs, False
    if isinstance(expr, ConceptRef):
        concept = environment.concepts.get(expr.address)
        if concept is not None and concept.is_aggregate and concept.grain.components:
            return list(concept.grain.component_order), True
        return refs, False
    if isinstance(expr, FunctionCallWrapper):
        return _aggregate_by_grain_refs(expr.content, environment)
    if isinstance(expr, Parenthetical):
        return _aggregate_by_grain_refs(expr.content, environment)
    if isinstance(expr, (Comparison, Conditional)):
        left_refs, left_by = _aggregate_by_grain_refs(expr.left, environment)
        right_refs, right_by = _aggregate_by_grain_refs(expr.right, environment)
        return left_refs + right_refs, left_by or right_by
    if isinstance(expr, (Function, CaseWhen, CaseSimpleWhen, CaseElse)):
        for arg in _case_or_function_parts(expr):
            arg_refs, arg_by = _aggregate_by_grain_refs(arg, environment)
            refs.extend(arg_refs)
            has_by = has_by or arg_by
        return refs, has_by
    return refs, False


def _grain_reads(grain: Grain, address: str, environment: Environment) -> bool:
    """Whether a component of `grain` is computed from `address`. Never the
    all-rows constant: it only groups an aggregate (`count(x) by *`), which is
    at its own grain, inlined into a computed component or not."""
    if address == ALL_ROWS_ADDRESS:
        return False
    seen = set(grain.components)
    stack = list(seen)
    while stack:
        concept = environment.concepts.get(stack.pop())
        if concept is None or concept.lineage is None:
            continue
        for arg in concept.lineage.concept_arguments:
            if arg.address == address:
                return True
            if arg.address not in seen:
                seen.add(arg.address)
                stack.append(arg.address)
    return False


def _row_grain(pkeys: set[str], grain: Grain, environment: Environment) -> Grain:
    # already reduced: re-reducing would drop a grouping spec's select-local
    # flags, the only row identity rollup subtotals have
    if pkeys == grain.components:
        return Grain(
            components=set(grain.components),
            component_order=list(grain.component_order),
        )
    return Grain.from_concepts(pkeys, environment)


_PASS_KEYS = (FunctionType.GROUPING, FunctionType.GROUPING_ID)


def _reads_bare_aggregate(expr, environment: Environment) -> bool:
    """Whether a row-wise expression reads an aggregate with no `by`, which
    resolves to the select grain (the `count(x)` of `count(x) * min(y) by k`).
    `grouping()` is a key of its pass, not a value read at the grain."""
    if isinstance(expr, AggregateWrapper):
        return not expr.by and expr.function.operator not in _PASS_KEYS
    if isinstance(expr, ConceptRef):
        concept = environment.concepts.get(expr.address)
        if concept is None or not concept.is_aggregate or concept.grain.components:
            return False
        lineage = concept.lineage
        if isinstance(lineage, AggregateWrapper):
            return not lineage.by and lineage.function.operator not in _PASS_KEYS
        return not (isinstance(lineage, Function) and lineage.operator in _PASS_KEYS)
    if isinstance(expr, (FunctionCallWrapper, Parenthetical)):
        return _reads_bare_aggregate(expr.content, environment)
    if isinstance(expr, (Comparison, Conditional)):
        return _reads_bare_aggregate(expr.left, environment) or _reads_bare_aggregate(
            expr.right, environment
        )
    if isinstance(expr, (Function, CaseWhen, CaseSimpleWhen, CaseElse)):
        if isinstance(expr, Function) and (
            expr.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        ):
            return expr.operator not in _PASS_KEYS
        return any(
            _reads_bare_aggregate(arg, environment)
            for arg in _case_or_function_parts(expr)
        )
    return False


# the lineage a concept is read with at a select's grain
SelectGrainLineage = (
    Function
    | WindowItem
    | FilterItem
    | AggregateWrapper
    | RowsetItem
    | SubselectItem
    | MultiSelectLineage
    | Comparison
    | None
)


def select_grain_and_keys(
    concept: Concept,
    grain: Grain,
    environment: Environment,
    pin_bare_aggregates: bool = True,
    _memo: dict[tuple[str, bool], Any] | None = None,
) -> tuple[
    SelectGrainLineage,
    Grain,
    set[str] | None,
]:
    # One walk shares its parents' answers: the grain does not change
    # down the recursion, and a lineage that reuses a parent along several
    # paths (`b <- a + a`) would otherwise be expanded as a tree, 2**depth.
    memo: dict[tuple[str, bool], Any] = {} if _memo is None else _memo
    memo_key = (concept.address, pin_bare_aggregates)
    if memo_key not in memo:
        memo[memo_key] = _select_grain_and_keys(
            concept, grain, environment, pin_bare_aggregates, memo
        )
    return memo[memo_key]


def _select_grain_and_keys(
    concept: Concept,
    grain: Grain,
    environment: Environment,
    pin_bare_aggregates: bool,
    memo: dict[tuple[str, bool], Any],
) -> tuple[
    SelectGrainLineage,
    Grain,
    set[str] | None,
]:
    # The wrapper is a syntactic marker; semantic shape comes from its
    # inlined body. The build phase will strip the wrapper via
    # `_build_function_call_wrapper`, so we can unwrap here too.
    new_lineage = cast(
        SelectGrainLineage,
        (
            concept.lineage.content
            if isinstance(concept.lineage, FunctionCallWrapper)
            else concept.lineage
        ),
    )
    final_grain = grain if not concept.grain.components else concept.grain
    keys = concept.keys
    # a constant is at the select's grain, unless that grain is computed
    # from it (`union(amt, zero)` selected beside `zero`): it keeps its own
    if concept.purpose == Purpose.CONSTANT and _grain_reads(
        grain, concept.address, environment
    ):
        final_grain = concept.grain
    if not new_lineage:
        return new_lineage, final_grain, keys

    if isinstance(new_lineage, RowsetItem):
        # A rowset/union output defines its own row identity and must not
        # inherit the consuming select's grain. When that select aggregates
        # over this very output (e.g. `sum(u.v) by u.k`), the inherited grain
        # would be the aggregate itself — a cyclic grain whose parent-concept
        # walk re-adds the aggregate forever (planner RecursionError, q05).
        # Keep the rowset's own grain (abstract for a union, since its stack
        # has no narrower key than the full row).
        return new_lineage, concept.grain, keys
    inherited = _grain_inherited_lineage(
        concept, new_lineage, grain, environment, pin_bare_aggregates
    )
    if inherited is not None:
        return inherited, grain, set(grain.components)
    if (raw := _window_select_grain(new_lineage, keys, grain, environment)) is not None:
        # ordered by an aggregate with no `by`, the window reads values
        # at the select grain (`SelectGrain.bare_expression_on_grain`):
        # it is one value per select-grain tuple, not per its arguments
        final_grain = Grain(
            components=set(raw),
            component_order=raw,
            where_clause=grain.where_clause,
        )
        return new_lineage, final_grain, set(keys or ()) | set(raw)
    if (
        concept.derivation == Derivation.BASIC
        and concept.purpose == Purpose.KEY
        and not _renames_key(new_lineage, environment)
    ):
        # a derived key is its own grain, whatever its inputs are keyed on;
        # a renamed key keeps its source's rows
        return new_lineage, Grain(components={concept.address}), None
    # an expression of constants (`1 - 10`) is a constant: at the
    # select's grain, as `1` is, never at the empty grain of no inputs
    if concept.derivation == Derivation.BASIC and concept.purpose != Purpose.CONSTANT:
        final_grain = _basic_row_grain(concept, new_lineage, grain, environment, memo)
        return new_lineage, final_grain, final_grain.components
    return new_lineage, final_grain, keys


def _grain_inherited_lineage(
    concept: Concept,
    new_lineage: Any,
    grain: Grain,
    environment: Environment,
    pin_bare_aggregates: bool,
) -> Any:
    """A lineage resolving to the select's grain, rewritten to name it, or
    None. A bare aggregate function is a responsive aggregate like an empty
    `by`: it resolves to this statement's grain, the abstract grain
    included; so does an aggregate wrapper with no `by` (pinned to the
    grain's refs only under `pin_bare_aggregates`), and a numbering window
    with no arguments."""
    if isinstance(new_lineage, Function) and concept.is_aggregate:
        aggregate_grain_components = cast(
            list[ConceptRef | Concept],
            _aggregate_pinnable_grain_refs(grain, environment),
        )
        return AggregateWrapper(
            function=new_lineage,
            by=aggregate_grain_components,
            grain_inherited=True,
        )
    if isinstance(new_lineage, AggregateWrapper) and not new_lineage.by:
        if not pin_bare_aggregates:
            return new_lineage
        wrapper_grain_components = cast(
            list[ConceptRef | Concept],
            _aggregate_pinnable_grain_refs(grain, environment),
        )
        return AggregateWrapper(
            function=new_lineage.function,
            by=wrapper_grain_components,
            grouping=new_lineage.grouping,
            grouping_sets=new_lineage.grouping_sets,
            grain_inherited=True,
        )
    if isinstance(new_lineage, NumberingWindowItem) and not new_lineage.arguments:
        return NumberingWindowItem(
            type=new_lineage.type,
            arguments=_grain_concept_refs(grain, environment),
            over=new_lineage.over,
            order_by=new_lineage.order_by,
        )
    return None


def _basic_row_grain(
    concept: Concept,
    new_lineage: Any,
    grain: Grain,
    environment: Environment,
    memo: dict[tuple[str, bool], Any],
) -> Grain:
    """The rows a row-level expression is read on. A row-wise combination
    of aggregates is a metric whose grain is the union of its aggregates'
    `by` keys — not the keys of the aggregate inputs (see
    `_aggregate_by_grain_refs`). A row-scalar PEER of those aggregates
    (`sum(z) by x + w`, w at id grain) keeps its own row identity in the
    grain: the sum is constant within x but the expression still varies
    per w's row. Any other expression is at its parents' keys."""
    assert new_lineage
    by_refs, has_by_aggregate = _aggregate_by_grain_refs(new_lineage, environment)
    reads_bare = _reads_bare_aggregate(new_lineage, environment)
    if has_by_aggregate or reads_bare:
        pkeys: set[str] = set(by_refs)
        if reads_bare:
            pkeys |= set(grain.components) - {concept.address}
        pkeys |= _aggregate_peer_keys(new_lineage, pkeys, grain, environment, memo)
        return _row_grain(pkeys, grain, environment)
    pkeys = set()
    for x_ref in _row_grain_concept_refs(new_lineage):
        x = environment.concepts[x_ref.address]
        if isinstance(x, UndefinedConcept):
            continue
        if x.derivation == Derivation.UNNEST:
            pkeys.add(x.address)
            continue
        _, _, parent_keys = select_grain_and_keys(x, grain, environment, _memo=memo)
        if parent_keys:
            pkeys.update(parent_keys)
        elif x.purpose == Purpose.KEY and _is_alias(new_lineage):
            # a renamed key has its origin's grain: the rows that
            # bind it, or the key itself where only its table does
            pkeys |= environment.bound_on(x.address) or {x.address}
    return _row_grain(pkeys, grain, environment)


def reads_total(expr: Any, environment: Environment, keyless: bool = False) -> bool:
    """Whether `expr` is a total over all rows or a value over one, what
    `Grain.total` records of a concept: one level of names is read, each
    carrying its own. A bare aggregate is a total only in a `keyless` select."""
    if isinstance(expr, AggregateWrapper):
        if not expr.by:
            return keyless and expr.grouping == AggregateGroupingMode.STANDARD
        return any(
            a.address == ALL_ROWS_ADDRESS
            for by in expr.by
            for a in get_concept_arguments(by)
        )
    if isinstance(expr, Function) and (
        expr.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
    ):
        return keyless
    if isinstance(expr, RowsetItem):
        return False
    if isinstance(expr, ConceptRef):
        concept = environment.concepts.get(expr.address)
        return isinstance(concept, Concept) and (
            concept.grain.total or (keyless and reads_bare_aggregate(expr, environment))
        )
    parts = inline_parts(expr)
    if not parts and isinstance(expr, (WindowItem, FilterItem)):
        parts = list(expr.concept_arguments)
    return any(reads_total(p, environment, keyless) for p in parts)


def with_total_grain(
    concept: Concept, environment: Environment, keyless: bool = False
) -> Concept:
    """`concept`, its grain saying whether it reads a total."""
    total = reads_total(concept.lineage, environment, keyless)
    if concept.grain.total != total:
        concept.grain = replace(concept.grain, total=total)
    return concept


def set_select_grain(
    concept: Concept,
    grain: Grain,
    environment: Environment,
    pin_bare_aggregates: bool = True,
) -> Concept:
    """Assign a mutable concept the appropriate grain/keys for a select"""
    new_lineage, final_grain, keys = select_grain_and_keys(
        concept, grain, environment, pin_bare_aggregates=pin_bare_aggregates
    )
    pinned = concept.__class__(
        name=concept.name,
        datatype=concept.datatype,
        purpose=concept.purpose,
        granularity=concept.granularity,
        derivation=concept.derivation,
        metadata=concept.metadata,
        lineage=new_lineage,
        grain=final_grain,
        namespace=concept.namespace,
        keys=keys,
        modifiers=concept.modifiers,
        pseudonyms=concept.pseudonyms,
    )
    return with_total_grain(pinned, environment, keyless=grain.abstract)


def _aggregate_peer_keys(
    lineage: Any,
    read_on: set[str],
    grain: Grain,
    environment: Environment,
    memo: dict[tuple[str, bool], Any],
) -> set[str]:
    """The row identity each row-scalar peer of an expression's aggregates
    keeps in its grain; a scalar of the aggregates' keys (`read_on`) is read
    on their rows and adds none."""
    pkeys: set[str] = set()
    read_on = set(read_on)
    pins = _pin_anchors(lineage)
    for x_ref in _non_aggregate_row_refs(lineage, environment):
        x = environment.concepts[x_ref.address]
        if isinstance(x, UndefinedConcept):
            continue
        # a scalar of the keys is read on the aggregates' rows
        if _function_of_addresses(x, read_on, environment):
            continue
        if x.derivation == Derivation.UNNEST:
            pkeys.add(x.address)
            continue
        _, _, parent_keys = select_grain_and_keys(x, grain, environment, _memo=memo)
        if parent_keys:
            pkeys.update(parent_keys)
        elif x.purpose == Purpose.KEY:
            # A bare key peer has no keys of its own; its row
            # identity is itself (`coalesce(min(id) by cell, id)`
            # varies per id, not per cell). A pinned value is
            # evaluated on the rows its pin key is read on.
            pkeys |= (
                environment.bound_on(x.address) if x.address in pins else {x.address}
            ) or {x.address}
    return pkeys
