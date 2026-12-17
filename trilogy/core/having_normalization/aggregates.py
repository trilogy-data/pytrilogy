"""Reading the aggregates out of an author expression: their names and
signatures, the wrappers a condition or a grouping holds, and the child
expressions every walk over the tree descends through."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from typing import Any, cast

from trilogy.core.enums import (
    AggregateGroupingMode,
    BooleanOperator,
    FunctionClass,
    FunctionType,
)
from trilogy.core.models.author import (
    AggregateWrapper,
    Between,
    CaseElse,
    CaseWhen,
    Comparison,
    Concept,
    ConceptRef,
    Conditional,
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
    Parenthetical,
    ReferenceReplacements,
    SubselectComparison,
    SubselectItem,
)
from trilogy.core.models.core import ListWrapper, MapWrapper, TupleWrapper

_GROUPING_FNS = (FunctionType.GROUPING, FunctionType.GROUPING_ID)


def _strip_local_namespace(address: str) -> str:
    return address.removeprefix("local.")


def _macro_inner_aggregate(node: Any) -> Any | None:
    """If ``node`` is a ``def``-macro invocation whose body is a single aggregate
    (``@rollup_sales()`` -> ``sum(...) by rollup ...``), return that inner
    aggregate node, else ``None``. Lets HAVING/SELECT aggregate matching see
    through the ``FunctionCallWrapper`` produced by macro expansion."""
    if isinstance(node, FunctionCallWrapper):
        inner = node.content
        if isinstance(inner, AggregateWrapper) or (
            isinstance(inner, Function)
            and inner.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        ):
            return inner
    return None


def _concept_address(c: Any, rename: Mapping[str, str] | None = None) -> str:
    if isinstance(c, (AggregateWrapper, Function)):
        nested = _render_aggregate(c)
        if nested:
            return nested
        # A composite (non-aggregate) argument like `a || b` embeds concept refs
        # that `rename` must reach: after the parse layer rewrites a HAVING
        # copy's inner ref to the SELECT alias while the SELECT copy keeps the
        # source name, the two aggregate signatures only compare equal once the
        # rename is pushed through the whole expression. Both compared sides run
        # this, so the rendered key need only be self-consistent.
        if isinstance(c, Function) and rename:
            replacements: ReferenceReplacements = [
                (src, ConceptRef(address=tgt)) for src, tgt in rename.items()
            ]
            return str(c.with_reference_replacement(replacements))
    addr = c.address if isinstance(c, (ConceptRef, Concept)) else str(c)
    return rename.get(addr, addr) if rename is not None else addr


def _aggregate_full_signature(
    node: Any,
    rename: Mapping[str, str] | None = None,
) -> tuple[Any, tuple[str, ...], tuple[str, ...]] | None:
    """Signature (operator, args, by) for matching aggregates across SELECT/HAVING.

    ``rename`` maps pure-rename SELECT sources to their alias addresses so a
    SELECT ``by rollup sales.channel`` and a HAVING ``by ... local.channel``
    (which finalize rewrites to the output grain) compare equal.

    Returns ``None`` for non-aggregate nodes.
    """
    inner = _macro_inner_aggregate(node)
    if inner is not None:
        return _aggregate_full_signature(inner, rename)
    if isinstance(node, AggregateWrapper):
        return (
            node.function.operator,
            tuple(_concept_address(a, rename) for a in node.function.arguments),
            tuple(sorted(_concept_address(c, rename) for c in node.by)),
        )
    if isinstance(node, Function) and (
        node.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
    ):
        return (
            node.operator,
            tuple(_concept_address(a, rename) for a in node.arguments),
            (),
        )
    return None


def _render_aggregate(node: Any) -> str:
    sig = _aggregate_full_signature(node)
    if sig is None:
        return ""
    op, args, by = sig
    op_name = (op.value if hasattr(op, "value") else str(op)).lower()
    rendered = f"{op_name}({', '.join(args)})"
    if by:
        rendered += f" by {', '.join(by)}"
    return rendered


def scalar_where_aggregate_advice(alias: str, node: Any) -> str:
    """Advice for a WHERE aggregate a grainless select also projects.

    A WHERE aggregate gates on the WHERE-unfiltered universe while the
    projection is filtered, so the two are different numbers. A grouped select
    keys them apart by its grain; a grainless one has no such key, and `alias`
    would have to name both. Both readings are reachable today, so name both
    instead of routing everything to HAVING: HAVING gates the filtered value,
    an explicitly pinned grain gates the unfiltered one.
    """
    sig = _aggregate_full_signature(node)
    rendered = _render_aggregate(node)
    if rendered and sig is not None and not sig[2]:
        unfiltered = f"write it as `{rendered} by * > ...` in WHERE"
    else:
        unfiltered = "give the WHERE aggregate an explicit `by <grain>`"
    return (
        f"a select with no grouping key has no grain to keep the two apart, so "
        f"`{alias}` would name both the WHERE-filtered value you are selecting "
        f"and the unfiltered value you are gating on. Pick one: to gate on the "
        f"selected (filtered) value, use `having {alias} > ...`; to gate on the "
        f"whole-table value, {unfiltered}."
    )


def _collect_condition_aggregates(node: Any) -> list[Any]:
    """Walk a WHERE/HAVING conditional tree and return outer aggregate nodes.

    Recognizes both ``AggregateWrapper`` and bare ``Function`` calls whose operator
    is an aggregate function. Does not descend into the inner argument expression
    of an aggregate — nested aggregates are matched by the outer signature.
    """
    found: list[Any] = []
    if isinstance(node, AggregateWrapper):
        found.append(node)
        return found
    if _macro_inner_aggregate(node) is not None:
        # `@rollup_agg()` macro wrapping a single aggregate — match as a whole.
        found.append(node)
        return found
    if isinstance(node, FunctionCallWrapper):
        found.extend(_collect_condition_aggregates(node.content))
        for macro_arg in node.args:
            found.extend(_collect_condition_aggregates(macro_arg))
        return found
    if isinstance(node, Function) and (
        node.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
    ):
        found.append(node)
        return found
    if isinstance(node, (Comparison, Conditional)):
        found.extend(_collect_condition_aggregates(node.left))
        found.extend(_collect_condition_aggregates(node.right))
    elif isinstance(node, Parenthetical):
        found.extend(_collect_condition_aggregates(node.content))
    elif isinstance(node, Between):
        found.extend(_collect_condition_aggregates(node.left))
        found.extend(_collect_condition_aggregates(node.low))
        found.extend(_collect_condition_aggregates(node.high))
    elif isinstance(node, Function):
        for arg in node.arguments:
            found.extend(_collect_condition_aggregates(arg))
    return found


def _aggregate_node_has_nested_aggregate(node: Any) -> bool:
    """True if the aggregate node's argument expression contains another aggregate.

    Nested aggregates (``avg(sum(x) by ...)``) cannot be rendered as inline SQL
    and must be materialized via a SELECT alias.
    """
    if isinstance(node, AggregateWrapper):
        args: list[Any] = list(node.function.arguments)
    elif isinstance(node, Function) and (
        node.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
    ):
        args = list(node.arguments)
    else:
        return False
    stack: list[Any] = list(args)
    while stack:
        cur = stack.pop()
        if _aggregate_full_signature(cur) is not None:
            return True
        if isinstance(cur, Parenthetical):
            stack.append(cur.content)
        elif isinstance(cur, Function):
            stack.extend(cur.arguments)
    return False


def _child_exprs(node: Any) -> Iterator[Any]:
    """Direct child expressions of a composite ``Expr`` node — the value-bearing
    sub-expressions an aggregate could be nested in. Covers every non-leaf member
    of the ``Expr`` union (author.py); leaves (``ConceptRef``, scalars) yield
    nothing. Filter/window/subselect carry their value in ``content``/``arguments``
    only — their ``where``/``order_by`` are conditions, not part of the projected
    value, so they are intentionally not descended here.

    Keep in sync with the ``Expr`` union; ``test_aggregate_wrapper_collection``'s
    exhaustiveness guard fails if a new composite type is added without coverage.
    """
    if isinstance(node, (Comparison, Conditional)):
        yield node.left
        yield node.right
    elif isinstance(node, Between):
        yield node.left
        yield node.low
        yield node.high
    elif isinstance(node, Parenthetical):
        yield node.content
    elif isinstance(node, CaseWhen):
        yield node.comparison
        yield node.expr
    elif isinstance(node, CaseElse):
        yield node.expr
    elif isinstance(node, AggregateWrapper):
        yield from node.function.arguments
    elif isinstance(node, Function):
        yield from node.arguments
    elif isinstance(node, FunctionCallWrapper):
        # `def` macro expansion (`@rollup_agg(x)`): the body in `content`
        # already has the call's arguments substituted, so it is the only
        # child. Yielding the raw args too would read an argument the body
        # only aggregates over (`max(value ? taxon = c) by *`) as a row
        # input, and a select would pin the expression to that key.
        yield node.content
    elif isinstance(node, (FilterItem, NavigationWindowItem)):
        yield node.content
    elif isinstance(node, NumberingWindowItem):
        yield from node.arguments
    elif isinstance(node, SubselectItem):
        yield node.content
    elif isinstance(node, (TupleWrapper, ListWrapper)):
        yield from node
    elif isinstance(node, MapWrapper):
        yield from node.keys()
        yield from node.values()


def _expression_contains_window(node: Any) -> bool:
    if isinstance(node, (NavigationWindowItem, NumberingWindowItem)):
        return True
    return any(_expression_contains_window(child) for child in _child_exprs(node))


def _window_key_addresses(node: Any) -> set[str]:
    if isinstance(node, (NavigationWindowItem, NumberingWindowItem)):
        refs = {
            expr.address
            for expr in [
                *node.over,
                *(item.expr for item in node.order_by),
            ]
            if isinstance(expr, ConceptRef)
        }
        if isinstance(node, NavigationWindowItem):
            refs |= _window_key_addresses(node.content)
        else:
            for argument in node.arguments:
                refs |= _window_key_addresses(argument)
        return refs
    return {
        address
        for child in _child_exprs(node)
        for address in _window_key_addresses(child)
    }


def _collect_aggregate_wrappers(
    node: Any, predicate: Callable[[Any], bool]
) -> list[AggregateWrapper]:
    """Every ``AggregateWrapper`` matching ``predicate`` anywhere in an expression
    tree — so a target agg nested inside ``coalesce(...)``, a ``case``, a ``def``
    macro, a window, a filter, etc. is still found. A matching node is returned
    without descending into it (an aggregate won't nest a same-class aggregate)."""
    if predicate(node):
        return [cast(AggregateWrapper, node)]
    found: list[AggregateWrapper] = []
    for child in _child_exprs(node):
        found += _collect_aggregate_wrappers(child, predicate)
    return found


def _and_atoms(node: Any) -> list[Any]:
    if isinstance(node, Parenthetical):
        return _and_atoms(node.content)
    if isinstance(node, Conditional) and node.operator == BooleanOperator.AND:
        return _and_atoms(node.left) + _and_atoms(node.right)
    return [node]


def _reads_set(node: Any) -> bool:
    return any(arg for group in node.existence_arguments for arg in group)


def _is_grouping_aggregate(node: Any) -> bool:
    return (
        isinstance(node, AggregateWrapper) and node.function.operator in _GROUPING_FNS
    )


def _is_standard_grouping_aggregate(node: Any) -> bool:
    return (
        _is_grouping_aggregate(node) and node.grouping == AggregateGroupingMode.STANDARD
    )


def _collect_standard_grouping_wrappers(node: Any) -> list[AggregateWrapper]:
    """All STANDARD-mode ``grouping()``/``grouping_id()`` wrappers anywhere in an
    expression tree (e.g. nested inside a ``case`` that derives a rollup level)."""
    return _collect_aggregate_wrappers(node, _is_standard_grouping_aggregate)


def _is_window_item(node: Any) -> bool:
    return isinstance(node, (NavigationWindowItem, NumberingWindowItem))


def _bare_row_refs(node: Any) -> list[ConceptRef]:
    """Concept references of an expression reachable without crossing an
    aggregate or window boundary — the references that must exist as row-level
    columns of the post-aggregation result for the expression to evaluate.

    A ref *inside* an aggregate/window is not one: the computed value is
    materialized (or validated) separately and its operands are collapsed away
    by the grouping. This is the distinction between a raw concept being an
    operand of a selected expression and it being available at the output
    grain — ``count(x ? dim is not null) as c`` consumes ``dim`` but does not
    carry it through the group CTE, so a bare HAVING reference to ``dim`` still
    needs the semijoin rewrite (q72)."""
    if isinstance(node, ConceptRef):
        return [node]
    if isinstance(node, (AggregateWrapper, NavigationWindowItem, NumberingWindowItem)):
        return []
    if isinstance(node, Function):
        if (
            node.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
            or node.operator in _GROUPING_FNS
        ):
            return []
        out: list[ConceptRef] = []
        for arg in node.arguments:
            out += _bare_row_refs(arg)
        return out
    if isinstance(node, FunctionCallWrapper):
        return _bare_row_refs(node.content)
    if isinstance(node, Parenthetical):
        return _bare_row_refs(node.content)
    if isinstance(node, SubselectComparison):
        # The existence RHS is sourced as an independent subselect; only the
        # row side must resolve at the output grain.
        return _bare_row_refs(node.left)
    if isinstance(node, (Comparison, Conditional)):
        return _bare_row_refs(node.left) + _bare_row_refs(node.right)
    if isinstance(node, Between):
        return (
            _bare_row_refs(node.left)
            + _bare_row_refs(node.low)
            + _bare_row_refs(node.high)
        )
    if isinstance(node, CaseWhen):
        return _bare_row_refs(node.comparison) + _bare_row_refs(node.expr)
    if isinstance(node, CaseElse):
        return _bare_row_refs(node.expr)
    if isinstance(node, FilterItem):
        return _bare_row_refs(node.content) + _bare_row_refs(node.where.conditional)
    return []
