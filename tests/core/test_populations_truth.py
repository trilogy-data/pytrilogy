import pytest

from trilogy.constants import MagicConstants
from trilogy.core.enums import BooleanOperator, ComparisonOperator, FunctionType
from trilogy.core.functions.factory import FunctionFactory
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    Parenthetical,
)
from trilogy.core.models.environment.environment import Environment
from trilogy.core.populations import _truth


def _cmp(left, op, right) -> Comparison:
    return Comparison(left=left, right=right, operator=op)


def _coalesce(*args):
    return FunctionFactory(Environment()).create_function(
        list(args), FunctionType.COALESCE
    )


TRUE = _cmp(1, ComparisonOperator.EQ, 1)
FALSE = _cmp(1, ComparisonOperator.EQ, 2)
NULL = _cmp(MagicConstants.NULL, ComparisonOperator.EQ, 1)


@pytest.mark.parametrize(
    "condition,expected",
    [
        (TRUE, True),
        (FALSE, False),
        (NULL, None),
        (Parenthetical(content=TRUE), True),
        (_cmp(_coalesce(MagicConstants.NULL, 2), ComparisonOperator.EQ, 2), True),
        (_cmp(_coalesce(MagicConstants.NULL), ComparisonOperator.EQ, 2), None),
        (Conditional(left=FALSE, right=NULL, operator=BooleanOperator.AND), False),
        (Conditional(left=TRUE, right=NULL, operator=BooleanOperator.AND), None),
        (Conditional(left=NULL, right=TRUE, operator=BooleanOperator.OR), True),
        (Conditional(left=FALSE, right=FALSE, operator=BooleanOperator.OR), False),
        (Conditional(left=FALSE, right=NULL, operator=BooleanOperator.OR), None),
    ],
)
def test_kleene_truth_with_columns_unknown(condition, expected):
    assert _truth(condition) is expected
