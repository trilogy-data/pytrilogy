"""Folding a constant while building: a literal comparison, a bare
constant, and what a materialized constant reads."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import ComparisonOperator, Derivation, FunctionType
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    FilterItem,
    Function,
    WindowItem,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildParamaterizedConceptReference,
)
from trilogy.core.models.build.conditions import BuildComparison
from trilogy.core.models.build.functions import BuildFunction


def _constant_bool_comparison(value: bool) -> BuildComparison:
    # WHERE/HAVING that constant-folds to a bool needs to round-trip through
    # the BoolExpr pipeline. `1=1` / `1=0` renders portably and has no
    # row_arguments, so downstream optimizers see a no-op condition.
    return BuildComparison(
        left=1, right=1 if value else 0, operator=ComparisonOperator.EQ
    )


def requires_concept_nesting(
    expr,
) -> AggregateWrapper | WindowItem | FilterItem | Function | None:
    if isinstance(expr, (AggregateWrapper, WindowItem, FilterItem)):
        return expr
    if isinstance(expr, Function) and expr.operator in (
        FunctionType.GROUP,
        FunctionType.PARENTHETICAL,
    ):
        # group by requires nesting
        return expr
    return None


FOLDED_SCALARS = (str, int, float, Decimal, date, datetime, MagicConstants)


def _bare_constant(expr: Any) -> Any:
    """A folded CASE branch as its bare value: a typed literal (`'..'::date`)
    builds to a CONSTANT, which would bind as a parameter the author concept
    (still a CASE) cannot hydrate."""
    if (
        isinstance(expr, BuildFunction)
        and expr.operator == FunctionType.CONSTANT
        and len(expr.arguments) == 1
        and isinstance(expr.arguments[0], FOLDED_SCALARS)
        and not isinstance(expr.arguments[0], bool)
    ):
        return expr.arguments[0]
    return expr


_LITERAL_COMPARISONS: list[tuple[ComparisonOperator, Callable[[Any, Any], bool]]] = [
    (ComparisonOperator.EQ, lambda a, b: a == b),
    (ComparisonOperator.NE, lambda a, b: a != b),
    (ComparisonOperator.LT, lambda a, b: a < b),
    (ComparisonOperator.LTE, lambda a, b: a <= b),
    (ComparisonOperator.GT, lambda a, b: a > b),
    (ComparisonOperator.GTE, lambda a, b: a >= b),
]


def _fold_literal_comparison(
    left: Any, operator: ComparisonOperator, right: Any
) -> bool | None:
    """Two literals compared at build time, as the engine compares them: a
    NULL operand makes `=` and the orders UNKNOWN, which is left to the engine
    (formal/Trilogy/Casts.lean, `fold_null_unknown`); None when not folded."""
    if operator == ComparisonOperator.IS:
        return left is right
    if operator == ComparisonOperator.IS_NOT:
        return left is not right
    compare = next((f for op, f in _LITERAL_COMPARISONS if op == operator), None)
    if compare is None or left is None or right is None:
        return None
    try:
        return compare(left, right)
    except TypeError:
        return None


def is_constant(x):
    return isinstance(
        x, (str, int, float, bool, MagicConstants, BuildParamaterizedConceptReference)
    )


def materialize_constant(x):
    if isinstance(x, BuildParamaterizedConceptReference):
        return x.value
    elif x == MagicConstants.NULL:
        return None
    return x


def _constant_value(value: Any) -> Any:
    """The literal a `const` concept is bound to, else `value` itself."""
    if isinstance(value, BuildParamaterizedConceptReference):
        value = value.concept
    while (
        isinstance(value, BuildConcept)
        and value.derivation == Derivation.CONSTANT
        and isinstance(value.lineage, BuildFunction)
        and value.lineage.operator == FunctionType.CONSTANT
        and len(value.lineage.arguments) == 1
    ):
        value = value.lineage.arguments[0]
    return value
