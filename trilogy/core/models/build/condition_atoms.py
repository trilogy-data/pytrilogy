"""A condition's atoms and literals: its decomposition, literal values and the
allowed-value map."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum

from trilogy.constants import MagicConstants
from trilogy.core.enums import BooleanOperator, ComparisonOperator
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
)
from trilogy.core.models.core import ListWrapper, TupleWrapper

CONDITION_TYPES = (
    BuildSubselectComparison,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildBetween,
)


def decompose_condition(
    conditional: BoolExpr,
) -> list[BuildSubselectComparison | BoolExpr]:
    chunks: list[BuildSubselectComparison | BoolExpr] = []
    # `(a and b) and c` is three atoms, as `a and b and c` is; any other
    # parenthetical is one atom, kept as written
    while (
        isinstance(conditional, BuildParenthetical)
        and isinstance(conditional.content, BuildConditional)
        and conditional.content.operator == BooleanOperator.AND
    ):
        conditional = conditional.content
    if not isinstance(conditional, BuildConditional):
        return [conditional]
    if conditional.operator == BooleanOperator.AND:
        if not (
            isinstance(conditional.left, CONDITION_TYPES)
            and isinstance(
                conditional.right,
                CONDITION_TYPES,
            )
        ):
            chunks.append(conditional)
        else:
            for val in [conditional.left, conditional.right]:
                if isinstance(val, (BuildConditional, BuildParenthetical)):
                    chunks.extend(decompose_condition(val))
                else:
                    chunks.append(val)
    else:
        chunks.append(conditional)
    return chunks


# Only genuine literals have an enumerable allowed-value set. Anything else
# (a concept, or an expression node like BuildFunction) is not reasoned over.
_LITERAL_TYPES = (str, bytes, bool, int, float, Decimal, date, timedelta, Enum)


def _literal_values(value: object) -> set[object] | None:
    # `x in ('A')` holds a parenthesized literal, not a one-element tuple.
    while isinstance(value, BuildParenthetical):
        value = value.content
    if isinstance(value, (TupleWrapper, ListWrapper, tuple, list, set)):
        if all(isinstance(v, _LITERAL_TYPES) for v in value):
            return set(value)
        return None
    if isinstance(value, _LITERAL_TYPES):
        return {value}
    return None


def _build_allowed_map(
    atoms: list[BoolExpr],
) -> dict[str, set[object]]:
    result: dict[str, set[object]] = {}
    for atom in atoms:
        if not isinstance(atom, BuildComparison):
            continue
        if atom.operator not in (
            ComparisonOperator.EQ,
            ComparisonOperator.IS,
            ComparisonOperator.IN,
        ):
            continue
        if isinstance(atom.left, BuildConcept) and not isinstance(
            atom.right, BuildConcept
        ):
            values = _literal_values(atom.right)
            if values is not None:
                result[atom.left.address] = values
        elif isinstance(atom.right, BuildConcept) and not isinstance(
            atom.left, BuildConcept
        ):
            values = _literal_values(atom.left)
            if values is not None:
                result[atom.right.address] = values
    return result


def is_null_literal(value: object) -> bool:
    return value is None or value is MagicConstants.NULL


def _flip_op(op: ComparisonOperator) -> ComparisonOperator | None:
    """Mirror an asymmetric comparator so ``X <op> Y`` becomes ``Y <op'> X``.
    Symmetric comparators (``=``/``!=``) mirror to themselves. Returns
    ``None`` for operators we don't flip (``IN``, ``LIKE``, etc.)."""
    if op == ComparisonOperator.LT:
        return ComparisonOperator.GT
    if op == ComparisonOperator.GT:
        return ComparisonOperator.LT
    if op == ComparisonOperator.LTE:
        return ComparisonOperator.GTE
    if op == ComparisonOperator.GTE:
        return ComparisonOperator.LTE
    if op == ComparisonOperator.EQ:
        return ComparisonOperator.EQ
    if op == ComparisonOperator.NE:
        return ComparisonOperator.NE
    return None


def _literal_value(value: object) -> object | None:
    """Return the Python literal carried by ``value``, unwrapping parens.

    ``None`` is returned for anything that isn't a concrete literal (concepts,
    functions, the NULL sentinel, etc.); callers use that as "can't fold"."""
    while isinstance(value, BuildParenthetical):
        value = value.content  # type: ignore[assignment]
    if is_null_literal(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, str, date, datetime)):
        return value
    if isinstance(value, (ListWrapper, TupleWrapper)):
        members: list[object] = []
        for item in value:
            literal = _literal_value(item)
            if literal is None:
                return None
            members.append(literal)
        return tuple(members)
    return None


def _eval_literal_comparison(
    left: object, op: ComparisonOperator, right: object
) -> bool | None:
    """Statically evaluate a literal ``<op>`` comparison, or ``None`` if the
    operator isn't one we fold or the types don't compare cleanly."""
    try:
        if op == ComparisonOperator.EQ or op == ComparisonOperator.IS:
            return left == right
        if op == ComparisonOperator.NE:
            return left != right
        if op == ComparisonOperator.LT:
            return left < right  # type: ignore[operator]
        if op == ComparisonOperator.GT:
            return left > right  # type: ignore[operator]
        if op == ComparisonOperator.LTE:
            return left <= right  # type: ignore[operator]
        if op == ComparisonOperator.GTE:
            return left >= right  # type: ignore[operator]
        if op == ComparisonOperator.IN:
            if isinstance(right, tuple):
                return left in right
            return None
        if op == ComparisonOperator.NOT_IN:
            if isinstance(right, tuple):
                return left not in right
            return None
    except TypeError:
        return None
    return None
