"""Membership and pattern tests rewritten into their row-tuple and
equality forms."""

from __future__ import annotations

from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    ComparisonOperator,
    FunctionType,
    InfiniteFunctionArgs,
    Purpose,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.like_patterns import literal_value, matches_any
from trilogy.core.models.author.conditions import Comparison
from trilogy.core.models.author.functions import Function
from trilogy.core.models.core import (
    ArrayType,
    TupleWrapper,
    arg_to_datatype,
    merge_datatypes,
)


def row_tuple_function(elements: list[Any]) -> Function:
    """Wrap an ordered tuple of column expressions as a ROW_TUPLE function so its
    components surface as concept arguments (for sourcing) and the operand renders
    as a composite row constructor."""
    merged = merge_datatypes([arg_to_datatype(e) for e in elements])
    return Function(
        operator=FunctionType.ROW_TUPLE,
        output_datatype=ArrayType(type=merged),
        output_purpose=Purpose.PROPERTY,
        arguments=list(elements),
        arg_count=InfiniteFunctionArgs,
    )


def rewrite_composite_membership(left: Any, right: Any, operator: ComparisonOperator):
    """When both sides of an `in`/`not in` are tuples, rewrite them into ROW_TUPLE
    functions for row-wise (composite) membership. Leaves scalar-vs-tuple value-list
    membership and all non-membership comparisons untouched."""
    if operator not in (ComparisonOperator.IN, ComparisonOperator.NOT_IN):
        return left, right
    left_tuple = isinstance(left, TupleWrapper)
    right_tuple = isinstance(right, TupleWrapper)
    # `x in (a, b, c)` (scalar left) stays an ordinary value-list membership
    if not left_tuple:
        return left, right
    if not right_tuple:
        raise InvalidSyntaxException(
            f"A column tuple {tuple(str(v) for v in left.val)} can only be tested for "
            f"membership against a tuple of the same arity, e.g. `(a, b) in (set.a, "
            f"set.b)`."
        )
    if len(left.val) != len(right.val):
        raise InvalidSyntaxException(
            "Composite membership requires both tuples to have the same number of "
            f"elements; got {len(left.val)} and {len(right.val)}."
        )
    return row_tuple_function(list(left.val)), row_tuple_function(list(right.val))


def resolve_subquery_membership(left: Any, right: Any) -> tuple[Any, Any]:
    """Reconcile a `(select ...)` subquery RHS with the membership left side.

    A single-output subquery is a scalar membership set (`x in (select rs.x)`).
    A multi-output subquery is a row-tuple set, admissible only against a left
    tuple of the same arity — the left is lowered to ROW_TUPLE so membership
    stays row-wise, the same build shape as authored `(a, b) in (rs.a, rs.b)`."""
    right_arity = len(right.contents)
    if isinstance(left, TupleWrapper):
        left_arity = len(left.val)
        if left_arity != right_arity:
            raise InvalidSyntaxException(
                f"Tuple membership arity mismatch: left side has {left_arity} "
                f"field{'s' if left_arity != 1 else ''} but the subquery selects "
                f"{right_arity} field{'s' if right_arity != 1 else ''}."
            )
        return row_tuple_function(list(left.val)), right
    if right_arity != 1:
        raise InvalidSyntaxException(
            "a scalar value cannot be tested for membership against a "
            f"`(select ...)` subquery that projects {right_arity} columns; wrap "
            f"the left side in a {right_arity}-field tuple, or project a single "
            "column from the subquery."
        )
    return left, right


# (ComparisonOperator defines __eq__ without __hash__, so pairs, not a dict.)
_EXACT_LIKE = (
    (ComparisonOperator.LIKE, ComparisonOperator.EQ),
    (ComparisonOperator.NOT_LIKE, ComparisonOperator.NE),
)


def like_or_equality(left: Any, right: Any, operator: ComparisonOperator) -> Comparison:
    """A `like` whose literal pattern has no wildcard is that string's
    equality; stated as one, it reaches what reads equalities (a partition's
    `complete where`, value pins). A `like '%'` keeps every non-NULL string,
    so it is `is not null`, which the NOT NULL strip can drop."""
    if (
        operator in (ComparisonOperator.LIKE, ComparisonOperator.ILIKE)
        and isinstance(right, str)
        and matches_any(right)
    ):
        return Comparison(
            left=left, right=MagicConstants.NULL, operator=ComparisonOperator.IS_NOT
        )
    exact = next((eq for like, eq in _EXACT_LIKE if like == operator), None)
    if exact is not None and isinstance(right, str):
        value = literal_value(right)
        if value is not None:
            return Comparison(left=left, right=value, operator=exact)
    return Comparison(left=left, right=right, operator=operator)
