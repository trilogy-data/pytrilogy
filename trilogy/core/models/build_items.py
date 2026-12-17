"""The built items an expression holds: CASE branches, windows, ORDER BY
items and filters."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING

from trilogy.core.enums import (
    NAVIGATION_WINDOW_TYPES,
    NUMBERING_WINDOW_TYPES,
    Ordering,
    Purpose,
    WindowType,
)
from trilogy.core.models.build_args import BuildConceptArgs
from trilogy.core.models.build_concept import (
    BuildConcept,
    get_concept_arguments,
    get_rendered_concept_arguments,
)
from trilogy.core.models.core import DataType, DataTyped, arg_to_datatype

if TYPE_CHECKING:
    from trilogy.core.models.build import (
        BuildBetween,
        BuildComparison,
        BuildConditional,
        BuildExpr,
        BuildSubselectComparison,
        BuildWhereClause,
    )


@dataclass(slots=True)
class BuildOrderItem(DataTyped, BuildConceptArgs):
    expr: BuildExpr
    order: Ordering

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        base: list[BuildConcept] = []
        x = self.expr
        if isinstance(x, BuildConcept):
            base += [x]
        elif isinstance(x, BuildConceptArgs):
            base += x.concept_arguments
        return base

    @property
    def row_arguments(self) -> Sequence[BuildConcept]:
        if isinstance(self.expr, BuildConceptArgs):
            return self.expr.row_arguments
        return self.concept_arguments

    @property
    def existence_arguments(self) -> Sequence[tuple[BuildConcept, ...]]:
        if isinstance(self.expr, BuildConceptArgs):
            return self.expr.existence_arguments
        return []

    @property
    def output_datatype(self):
        return arg_to_datatype(self.expr)


@dataclass(slots=True)
class BuildNumberingWindowItem(DataTyped, BuildConceptArgs):
    type: WindowType
    arguments: list[BuildConcept]
    order_by: list[BuildOrderItem]
    over: list[BuildConcept] = field(default_factory=list)

    def __post_init__(self):
        assert (
            self.type in NUMBERING_WINDOW_TYPES
        ), f"BuildNumberingWindowItem requires a numbering window type, got {self.type}"

    def __repr__(self) -> str:
        return (
            f"{self.type}({self.arguments}, over={self.over}, order_by={self.order_by})"
        )

    def __str__(self):
        return self.__repr__()

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        output: list[BuildConcept] = []
        for arg in self.arguments:
            output += get_concept_arguments(arg)
        for order in self.order_by:
            output += order.concept_arguments
        for item in self.over:
            output += [item]
        return output

    @property
    def output_datatype(self):
        return DataType.INTEGER

    @property
    def output_purpose(self):
        return Purpose.PROPERTY


@dataclass(slots=True)
class BuildNavigationWindowItem(DataTyped, BuildConceptArgs):
    type: WindowType
    content: BuildConcept
    order_by: list[BuildOrderItem]
    over: list[BuildConcept] = field(default_factory=list)
    offset: int | None = None

    def __post_init__(self):
        assert (
            self.type in NAVIGATION_WINDOW_TYPES
        ), f"BuildNavigationWindowItem requires a navigation window type, got {self.type}"

    def __repr__(self) -> str:
        return f"{self.type}({self.content}, offset={self.offset}, over={self.over}, order_by={self.order_by})"

    def __str__(self):
        return self.__repr__()

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        output = get_concept_arguments(self.content)
        for order in self.order_by:
            output += order.concept_arguments
        for item in self.over:
            output += [item]
        return output

    @property
    def output_datatype(self):
        if self.type in (WindowType.COUNT, WindowType.COUNT_DISTINCT):
            return DataType.INTEGER
        return self.content.output_datatype

    @property
    def output_purpose(self):
        return Purpose.PROPERTY


# Build-side window expression union. See author.WindowItem for category split.
BuildWindowItem = BuildNumberingWindowItem | BuildNavigationWindowItem


@dataclass(slots=True)
class BuildCaseSimpleWhen(DataTyped, BuildConceptArgs):
    value_expr: BuildExpr
    expr: BuildExpr

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"WHEN {self.value_expr!s} THEN {self.expr!s}"

    @cached_property
    def concept_arguments(self):
        return get_concept_arguments(self.value_expr) + get_concept_arguments(self.expr)

    @property
    def output_datatype(self):
        return arg_to_datatype(self.expr)


@dataclass(slots=True)
class BuildCaseWhen(DataTyped, BuildConceptArgs):
    comparison: (
        BuildConditional | BuildSubselectComparison | BuildComparison | BuildBetween
    )
    expr: BuildExpr

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"WHEN {self.comparison!s} THEN {self.expr!s}"

    @cached_property
    def concept_arguments(self):
        return get_concept_arguments(self.comparison) + get_concept_arguments(self.expr)

    @property
    def output_datatype(self):
        return arg_to_datatype(self.expr)


@dataclass(slots=True)
class BuildCaseElse(DataTyped, BuildConceptArgs):
    expr: BuildExpr

    @cached_property
    def concept_arguments(self):
        return get_concept_arguments(self.expr)

    def output_datatype(self):
        return arg_to_datatype(self.expr)


@dataclass(slots=True)
class BuildFilterItem(BuildConceptArgs):
    content: BuildExpr
    where: BuildWhereClause

    def __str__(self):
        return f"<Filter: {self.content!s} where {self.where!s}>"

    @property
    def output_datatype(self):
        return arg_to_datatype(self.content)

    @property
    def output_purpose(self):
        return self.content.purpose

    @property
    def content_concept_arguments(self):
        if isinstance(self.content, BuildConcept):
            return [self.content]
        elif isinstance(self.content, BuildConceptArgs):
            return self.content.concept_arguments
        return []

    @cached_property
    def concept_arguments(self):
        return self.where.concept_arguments + get_concept_arguments(self.content)

    @property
    def rendered_concept_arguments(self):
        return (
            get_rendered_concept_arguments(self.content)
            + self.where.rendered_concept_arguments
        )
