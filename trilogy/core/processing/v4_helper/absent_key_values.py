"""What an expression reads on a row that names no member of a key."""

from enum import Enum

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    NULL_STRICT_FUNCTIONS,
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    FunctionType,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseWhen,
    BuildFilterItem,
    BuildFunction,
)


class _Unknown(Enum):
    UNKNOWN = "unknown"


UNKNOWN = _Unknown.UNKNOWN
NULL = MagicConstants.NULL
_LITERALS = (bool, int, float, str, MagicConstants)
_NULL_SKIPPING_AGGREGATES = frozenset(
    {
        FunctionType.SUM,
        FunctionType.COUNT,
        FunctionType.COUNT_DISTINCT,
        FunctionType.AVG,
        FunctionType.MIN,
        FunctionType.MAX,
    }
)


def value_without(expr: object, key: str) -> object:
    """`expr` where `key` is NULL: a literal, or `UNKNOWN`."""
    if isinstance(expr, BuildConcept):
        return _concept_without(expr, key)
    if isinstance(expr, BuildParenthetical):
        return value_without(expr.content, key)
    if isinstance(expr, BuildConditional):
        return _conditional_without(expr, key)
    if isinstance(expr, BuildComparison):
        return _comparison_without(expr, key)
    if isinstance(expr, BuildFunction):
        return _function_without(expr, key)
    return expr if isinstance(expr, _LITERALS) else UNKNOWN


def _concept_without(concept: BuildConcept, key: str) -> object:
    if concept.address == key:
        return NULL
    if concept.derivation == Derivation.ROOT:
        return NULL if key in (concept.keys or ()) else UNKNOWN
    if isinstance(concept.lineage, BuildFilterItem):
        content = value_without(concept.lineage.content, key)
        return content if content is NULL else UNKNOWN
    if concept.derivation == Derivation.BASIC:
        return value_without(concept.lineage, key)
    return UNKNOWN


def _conditional_without(expr: BuildConditional, key: str) -> object:
    sides = [value_without(side, key) for side in (expr.left, expr.right)]
    decides = expr.operator == BooleanOperator.OR
    if any(side is decides for side in sides):
        return decides
    if UNKNOWN in sides:
        return UNKNOWN
    return NULL if NULL in sides else not decides


def _comparison_without(expr: BuildComparison, key: str) -> object:
    left, right = value_without(expr.left, key), value_without(expr.right, key)
    if expr.operator in (ComparisonOperator.IS, ComparisonOperator.IS_NOT):
        if right is not NULL or left is UNKNOWN:
            return UNKNOWN
        return (left is NULL) == (expr.operator == ComparisonOperator.IS)
    if expr.operator in (ComparisonOperator.IN, ComparisonOperator.NOT_IN):
        return UNKNOWN
    return NULL if left is NULL or right is NULL else UNKNOWN


def _function_without(expr: BuildFunction, key: str) -> object:
    if expr.operator == FunctionType.CASE:
        return _case_without(expr, key)
    if expr.operator == FunctionType.COALESCE:
        reads = (value_without(arg, key) for arg in expr.arguments)
        return next((read for read in reads if read is not NULL), NULL)
    if expr.operator == FunctionType.GRAIN_PIN:
        return UNKNOWN
    if expr.operator in NULL_STRICT_FUNCTIONS and any(
        value_without(arg, key) is NULL for arg in expr.arguments
    ):
        return NULL
    return UNKNOWN


def _case_without(expr: BuildFunction, key: str) -> object:
    for branch in expr.arguments:
        if isinstance(branch, BuildCaseElse):
            return value_without(branch.expr, key)
        if not isinstance(branch, BuildCaseWhen):
            return UNKNOWN
        taken = value_without(branch.comparison, key)
        if taken is True:
            return value_without(branch.expr, key)
        if taken is UNKNOWN:
            return UNKNOWN
    return NULL


def adds_nothing_without(aggregate: BuildConcept, key: str) -> bool:
    """Whether a row where `key` is NULL leaves `aggregate` as it was."""
    if not isinstance(aggregate.lineage, BuildAggregateWrapper):
        return False
    function = aggregate.lineage.function
    if function.operator not in _NULL_SKIPPING_AGGREGATES:
        return False
    read = value_without(function.arguments[0], key)
    return read is NULL or (
        function.operator == FunctionType.SUM and read is not UNKNOWN and read == 0
    )
