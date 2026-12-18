"""The windows an expression nests, and the subexpressions a walk over one
reads."""

from __future__ import annotations

from typing import Any

from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    get_concept_arguments,
)
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    Parenthetical,
)
from trilogy.core.models.author.functions import (
    AggregateGrouping,
    AggregateWrapper,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
    OrderItem,
    WindowItem,
)
from trilogy.core.models.author.lineage import (
    DeriveItem,
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
    SubqueryItem,
    SubselectItem,
)


def _window_over_refs(over: list) -> list[ConceptRef | Concept]:
    """Flatten a window's `over` list to concept references for grain
    purposes. Expression items (e.g. `partition by upper(country)`) are
    replaced with their dependent concept refs since they carry no address
    until they're materialized at build time."""
    refs: list[ConceptRef | Concept] = []
    for item in over:
        if isinstance(item, (ConceptRef, Concept)):
            refs.append(item)
        else:
            refs.extend(get_concept_arguments(item))
    return refs


_WINDOW_ITEM_TYPES = (NumberingWindowItem, NavigationWindowItem, WindowItem)


def _subexpressions(node: Any) -> list[Any]:
    """The expressions a window may hide under in a wrapping lineage."""
    if isinstance(
        node,
        (
            Parenthetical,
            FunctionCallWrapper,
            NavigationWindowItem,
            FilterItem,
            SubselectItem,
            SubqueryItem,
            RowsetItem,
        ),
    ):
        return [node.content]
    if isinstance(node, (Function, NumberingWindowItem)):
        return [node.arguments]
    if isinstance(node, Between):
        return [node.left, node.low, node.high]
    if isinstance(node, (Conditional, Comparison)):
        return [node.left, node.right]
    if isinstance(node, CaseWhen):
        return [node.comparison, node.expr]
    if isinstance(node, (OrderItem, CaseSimpleWhen, CaseElse, DeriveItem)):
        return [node.expr]
    if isinstance(node, AggregateWrapper):
        return [node.function, node.by]
    return [node.by] if isinstance(node, AggregateGrouping) else []


def _orderings(node: Any) -> list[Any]:
    """A window's partition and order, a select's order."""
    if isinstance(node, _WINDOW_ITEM_TYPES):
        return [node.over, node.order_by]
    if isinstance(node, (SubselectItem, SelectLineage, MultiSelectLineage)):
        return [node.order_by]
    return []


def _walk_nested_windows(node: Any, found: list, seen: set[int]) -> None:
    if node is None or isinstance(node, (str, int, float, bool, ConceptRef)):
        return
    if id(node) in seen:
        return
    seen.add(id(node))
    if isinstance(node, _WINDOW_ITEM_TYPES):
        found.append(node)
        return
    for child in _subexpressions(node):
        if isinstance(child, (list, tuple)):
            for item in child:
                _walk_nested_windows(item, found, seen)
        elif child is not None:
            _walk_nested_windows(child, found, seen)


def _gather_nested_windows(lineage: Any) -> list:
    """Every window item nested anywhere inside `lineage` (e.g. under a CASE,
    arithmetic, or comparison wrapper). Descent stops at each window — a window's
    own `over`/`order_by` are deliberately not searched, since those carry the
    aggregate we must *not* surface as a grain key."""
    found: list = []
    _walk_nested_windows(lineage, found, set())
    return found


def _nested_window_grain_refs(lineage: Any) -> list[ConceptRef | Concept]:
    """Partition/anchor keys of windows nested in a non-window lineage."""
    refs: list[ConceptRef | Concept] = []
    for window in _gather_nested_windows(lineage):
        refs.extend(_window_over_refs(list(window.over or [])))
        if isinstance(window, NumberingWindowItem):
            refs.extend(window.arguments or [])
    return refs
