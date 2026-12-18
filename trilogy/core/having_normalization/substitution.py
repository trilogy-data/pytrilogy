"""Replacing the aggregates of a condition tree by the concepts that
name them."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from trilogy.core.having_normalization.aggregates import _aggregate_full_signature
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    Parenthetical,
)
from trilogy.core.models.author.functions import (
    Function,
    NavigationWindowItem,
    NumberingWindowItem,
    OrderItem,
)


def _substitute_condition_tree(node: Any, match_leaf: Any) -> Any:
    """Walk a HAVING conditional tree, replacing any node for which
    ``match_leaf(node)`` returns a ``ConceptRef`` with that reference. A
    ``None`` return leaves the node to the structural recursion. Matched
    nodes are leaves — we do not descend into their argument expressions."""
    replacement = match_leaf(node)
    if replacement is not None:
        return replacement
    if isinstance(node, Comparison):
        # Preserve the concrete class (e.g. SubselectComparison) — a plain
        # Comparison rebuild would strip a membership's existence semantics,
        # leaving the HAVING set-concept to render as a bare column.
        return type(node)(
            left=_substitute_condition_tree(node.left, match_leaf),
            right=_substitute_condition_tree(node.right, match_leaf),
            operator=node.operator,
        )
    if isinstance(node, Conditional):
        return Conditional(
            left=_substitute_condition_tree(node.left, match_leaf),
            right=_substitute_condition_tree(node.right, match_leaf),
            operator=node.operator,
        )
    if isinstance(node, Parenthetical):
        return Parenthetical(
            content=_substitute_condition_tree(node.content, match_leaf)
        )
    if isinstance(node, Between):
        return Between(
            left=_substitute_condition_tree(node.left, match_leaf),
            low=_substitute_condition_tree(node.low, match_leaf),
            high=_substitute_condition_tree(node.high, match_leaf),
        )
    if isinstance(node, Function):
        return _substitute_function(node, match_leaf)
    # A window's inner order-by/operand may itself be an aggregate that matches a
    # SELECT alias (`rank(k) over (order by sum(x) desc)` alongside `sum(x) as t`).
    # Descend so it's rewritten to the materialized column — otherwise the renderer
    # re-derives the anonymous inline aggregate against a CTE that only has the
    # projected one, emitting an INVALID_REFERENCE_BUG sentinel.
    if isinstance(node, (NumberingWindowItem, NavigationWindowItem)):
        return _substitute_window(node, match_leaf)
    return node


def _substitute_function(node: Function, match_leaf: Any) -> Function:
    new_args = [_substitute_condition_tree(a, match_leaf) for a in node.arguments]
    if all(a is b for a, b in zip(new_args, node.arguments)):
        return node
    replacement_fn = Function.__new__(Function)
    replacement_fn.__dict__.update(node.__dict__)
    replacement_fn.arguments = new_args
    return replacement_fn


def _substitute_window(
    node: NumberingWindowItem | NavigationWindowItem, match_leaf: Any
) -> NumberingWindowItem | NavigationWindowItem:
    new_order = [
        OrderItem(expr=_substitute_condition_tree(o.expr, match_leaf), order=o.order)
        for o in node.order_by
    ]
    new_over = [_substitute_condition_tree(o, match_leaf) for o in node.over]
    order_changed = any(a.expr is not b.expr for a, b in zip(new_order, node.order_by))
    over_changed = any(a is not b for a, b in zip(new_over, node.over))
    if isinstance(node, NumberingWindowItem):
        new_args = [_substitute_condition_tree(a, match_leaf) for a in node.arguments]
        if not (
            order_changed
            or over_changed
            or any(a is not b for a, b in zip(new_args, node.arguments))
        ):
            return node
        return NumberingWindowItem(
            type=node.type,
            arguments=new_args,
            order_by=new_order,
            over=new_over,
        )
    new_content = _substitute_condition_tree(node.content, match_leaf)
    if not (order_changed or over_changed or new_content is not node.content):
        return node
    return NavigationWindowItem(
        type=node.type,
        content=new_content,
        order_by=new_order,
        over=new_over,
        offset=node.offset,
    )


def _substitute_having_aggregates(
    node: Any,
    sig_to_ref: dict[tuple[Any, tuple[str, ...], tuple[str, ...]], ConceptRef],
    rename: Mapping[str, str] | None = None,
) -> Any:
    """Rewrite a HAVING conditional tree, replacing matched aggregates with
    ``ConceptRef`` to the SELECT alias."""

    def match(n: Any) -> ConceptRef | None:
        sig = _aggregate_full_signature(n, rename)
        return sig_to_ref.get(sig) if sig is not None else None

    return _substitute_condition_tree(node, match)
