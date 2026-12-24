"""What a lineage derives and how many rows it has: one answer for the author
and the built models alike, so it sits above both."""

from typing import Any

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.models.author.concept import Grain
from trilogy.core.models.author.conditions import Between, Comparison, Conditional
from trilogy.core.models.author.expressions import inline_parts
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    FilterItem,
    Function,
    FunctionCallWrapper,
    WindowItem,
)
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SubselectItem,
    UnionSelectLineage,
)
from trilogy.core.models.build.concept import BuildGrain
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
    BuildWindowItem,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSubselectItem,
    BuildUnionSelectLineage,
)


def calculate_derivation(lineage: Any, purpose: Purpose) -> Derivation:

    # FunctionCallWrapper is a syntactic marker for `@fn(...)` — derivation
    # is determined by the inlined body, not the wrapper itself.
    if isinstance(lineage, FunctionCallWrapper):
        lineage = lineage.content
    if not lineage:
        return Derivation.CONSTANT if purpose == Purpose.CONSTANT else Derivation.ROOT
    # in order: a union select is a multiselect, and is the narrower answer
    by_class: list[tuple[tuple[Any, ...], Derivation]] = [
        ((BuildWindowItem, WindowItem), Derivation.WINDOW),
        ((BuildFilterItem, FilterItem), Derivation.FILTER),
        ((BuildAggregateWrapper, AggregateWrapper), Derivation.AGGREGATE),
        ((BuildRowsetItem, RowsetItem), Derivation.ROWSET),
        ((BuildSubselectItem, SubselectItem), Derivation.SUBSELECT),
        # A boolean predicate (`a and b`, `between`) is a row-level basic
        # derivation, just like a single comparison — its parents are
        # sourced and the predicate is computed inline. Without this a
        # Conditional/Between lineage falls through to ROOT and the
        # planner can't source it.
        (
            (
                BuildComparison,
                Comparison,
                BuildConditional,
                Conditional,
                BuildBetween,
                Between,
            ),
            Derivation.BASIC,
        ),
        ((BuildUnionSelectLineage, UnionSelectLineage), Derivation.TVF_UNION),
        ((BuildMultiSelectLineage, MultiSelectLineage), Derivation.MULTISELECT),
    ]
    for classes, derivation in by_class:
        if isinstance(lineage, classes):
            return derivation
    if isinstance(lineage, (BuildFunction, Function)):
        operated = _function_derivation(lineage.operator)
        if operated is not None and not _names_constant(lineage):
            return operated
    if isinstance(lineage, BuildFunction):
        if not lineage.concept_arguments or all(
            x.derivation == Derivation.CONSTANT for x in lineage.concept_arguments
        ):
            return Derivation.CONSTANT
        return Derivation.BASIC
    if purpose == Purpose.CONSTANT:
        return Derivation.CONSTANT
    return Derivation.ROOT


def _names_constant(lineage: BuildFunction | Function) -> bool:
    """`one as c`: the alias holds the constant's value, reading no concept."""
    return (
        isinstance(lineage, BuildFunction)
        and lineage.operator == FunctionType.ALIAS
        and not lineage.concept_arguments
    )


def lineage_has_inline_aggregate(node: Any) -> bool:
    # True if the lineage tree contains an aggregate anywhere (e.g. the inline
    # sums in `sum(x)/greatest(sum(1),1)`). Named concepts are NOT recursed
    # into — their granularity is already reflected via concept_arguments.
    if isinstance(node, (AggregateWrapper, BuildAggregateWrapper)):
        return True
    if isinstance(node, (Function, BuildFunction)):
        if node.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
            return True
        return any(lineage_has_inline_aggregate(a) for a in node.arguments)
    return any(lineage_has_inline_aggregate(a) for a in inline_parts(node))


def calculate_granularity(
    derivation: Derivation, grain: Grain | BuildGrain, lineage: Any
) -> Granularity:
    if derivation == Derivation.CONSTANT:
        return Granularity.SINGLE_ROW
    elif isinstance(lineage, (RowsetItem, BuildRowsetItem)) and lineage.rowset.scalar:
        # an inline `(select ...)` scalar subquery is one row by construct,
        # whatever its body's grain: it cross-joins beside anything
        return Granularity.SINGLE_ROW
    elif isinstance(lineage, (RowsetItem, BuildRowsetItem)) and grain.components:
        # a total's handle is a column of each body row: a join pads it
        return Granularity.MULTI_ROW
    elif derivation == Derivation.AGGREGATE:
        if all(x == ALL_ROWS_ADDRESS for x in grain.components):
            return Granularity.SINGLE_ROW
    elif derivation == Derivation.FILTER and isinstance(lineage, BuildFilterItem):
        # `x ? c` is a per-row value: one row only when `c` reads one too
        # (`Filters.filtered_total_is_per_row`)
        if all(
            x.granularity == Granularity.SINGLE_ROW
            for x in (*lineage.content_concept_arguments, *lineage.where.row_arguments)
        ):
            return Granularity.SINGLE_ROW
    elif (
        lineage
        and isinstance(lineage, (Function, BuildFunction))
        and lineage.operator
        in (FunctionType.UNNEST, FunctionType.UNION, FunctionType.DATE_SPINE)
    ):
        return Granularity.MULTI_ROW
    elif lineage and all(
        x.granularity == Granularity.SINGLE_ROW for x in lineage.concept_arguments
    ):
        return Granularity.SINGLE_ROW
    elif grain.abstract and lineage_has_inline_aggregate(lineage):
        # A grand-total grain reached BY AGGREGATION is single-row — covers
        # BASIC-over-aggregate scalars (e.g. sum(x)/greatest(sum(1),1)) whose
        # flattened concept_arguments look multi-row. Gate on an inline
        # aggregate so an abstract grain produced by a multi-row UNION/bag
        # passthrough (e.g. renaming a union output) stays multi-row.
        return Granularity.SINGLE_ROW
    return Granularity.MULTI_ROW


def _function_derivation(operator: FunctionType) -> Derivation | None:
    """What a function's operator alone derives, tested in order: an
    aggregate, an unnest, a recursion edge, a union, a `group`, an alias and a
    single-row function."""
    if operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
        return Derivation.AGGREGATE
    if operator in FunctionClass.ONE_TO_MANY.value:
        return Derivation.UNNEST
    by_operator = {
        FunctionType.RECURSE_EDGE: Derivation.RECURSIVE,
        FunctionType.UNION: Derivation.UNION,
        FunctionType.GROUP: Derivation.GROUP_TO,
        FunctionType.ALIAS: Derivation.BASIC,
    }
    if operator in by_operator:
        return by_operator[operator]
    if operator in FunctionClass.SINGLE_ROW.value:
        return Derivation.CONSTANT
    return None
