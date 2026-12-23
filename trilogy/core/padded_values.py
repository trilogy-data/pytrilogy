"""What an expression is on the row padded beside a total: every key NULL, an
aggregate over its group of no rows, and each one-row value as it is
(`formal/Trilogy/Population.lean`, `Expr.eval`)."""

from collections.abc import Collection
from dataclasses import replace
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
    WindowType,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildFilterItem,
    BuildFunction,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
)
from trilogy.core.models.build.lineage import BuildRowsetItem

NULL = MagicConstants.NULL
COUNTS = (FunctionType.COUNT, FunctionType.COUNT_DISTINCT)
WINDOW_COUNTS = (WindowType.COUNT, WindowType.COUNT_DISTINCT)
# each reads its own rows, or makes them
ROW_MAKING = (FunctionType.UNNEST, FunctionType.UNION, FunctionType.GROUP)


class UnknownOnPadding(Exception):
    """The expression reads something the padded row does not hold."""


def typed_null(datatype: Any) -> BuildFunction:
    return BuildFunction(
        operator=FunctionType.CAST,
        arguments=[NULL, datatype],  # type: ignore[list-item]
        output_data_type=datatype,
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    )


def is_null(value: Any) -> bool:
    if isinstance(value, BuildParenthetical):
        return is_null(value.content)
    return value is NULL or (
        isinstance(value, BuildFunction)
        and value.operator == FunctionType.CAST
        and value.arguments[0] is NULL
    )


def _concept(concept: BuildConcept, held: Collection[str]) -> Any:
    lineage = concept.lineage
    if concept.address in held or concept.derivation == Derivation.CONSTANT:
        return concept
    if isinstance(lineage, BuildAggregateWrapper):
        # a total's too: the row is padded where the select kept none
        return _aggregate(lineage, concept.datatype)
    if isinstance(lineage, BuildRowsetItem) and not lineage.rowset.scalar:
        # a body's column is a key of its reader, of a one-row body too
        return typed_null(concept.datatype)
    if lineage is None or isinstance(lineage, BuildRowsetItem):
        if concept.granularity == Granularity.SINGLE_ROW:
            raise UnknownOnPadding(concept.address)
        return typed_null(concept.datatype)
    return on_padded_row(lineage, held, concept.datatype)


def _aggregate(wrapper: BuildAggregateWrapper, datatype: Any) -> Any:
    return 0 if wrapper.function.operator in COUNTS else typed_null(datatype)


def on_padded_row(expr: Any, held: Collection[str], datatype: Any = None) -> Any:
    """`expr` over the one-row values in `held` alone."""
    if isinstance(expr, BuildConcept):
        return _concept(expr, held)
    if isinstance(expr, BuildSubselectComparison):
        raise UnknownOnPadding(str(expr))
    if isinstance(expr, BuildAggregateWrapper):
        return _aggregate(expr, datatype or expr.function.output_data_type)
    if isinstance(expr, BuildNumberingWindowItem):
        return typed_null(datatype or expr.output_datatype)
    if isinstance(expr, BuildNavigationWindowItem):
        # a count over a frame of no rows is 0, as over a group of none
        if expr.type in WINDOW_COUNTS:
            return 0
        return typed_null(datatype or expr.output_datatype)
    if isinstance(expr, BuildFilterItem):
        content = on_padded_row(expr.content, held, datatype)
        if is_null(content):
            return content
        raise UnknownOnPadding(str(expr))
    if isinstance(expr, BuildParenthetical):
        return BuildParenthetical(content=on_padded_row(expr.content, held, datatype))
    if isinstance(expr, BuildFunction):
        if expr.operator in ROW_MAKING:
            raise UnknownOnPadding(str(expr))
        return replace(expr, arguments=[on_padded_row(a, held) for a in expr.arguments])
    if isinstance(expr, BuildCaseWhen):
        return replace(
            expr,
            comparison=on_padded_row(expr.comparison, held),
            expr=on_padded_row(expr.expr, held),
        )
    if isinstance(expr, BuildCaseSimpleWhen):
        return replace(
            expr,
            value_expr=on_padded_row(expr.value_expr, held),
            expr=on_padded_row(expr.expr, held),
        )
    if isinstance(expr, BuildCaseElse):
        return replace(expr, expr=on_padded_row(expr.expr, held))
    if isinstance(expr, (BuildComparison, BuildConditional)):
        return replace(
            expr,
            left=on_padded_row(expr.left, held),
            right=on_padded_row(expr.right, held),
        )
    if isinstance(expr, BuildBetween):
        return replace(
            expr,
            left=on_padded_row(expr.left, held),
            low=on_padded_row(expr.low, held),
            high=on_padded_row(expr.high, held),
        )
    return expr
