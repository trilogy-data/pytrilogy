"""Built expressions: functions, the aggregate an aggregate concept wraps,
CASE branches, windows, ORDER BY items and filters."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from functools import cached_property
from typing import TYPE_CHECKING, Any

from trilogy.constants import MagicConstants
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    NAVIGATION_WINDOW_TYPES,
    NUMBERING_WINDOW_TYPES,
    DatePart,
    FunctionType,
    Ordering,
    Purpose,
    WindowType,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildConceptArgs,
    canonical_str_for_hash,
    get_concept_arguments,
    get_rendered_concept_arguments,
)
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildWhereClause,
)
from trilogy.core.models.build.rollups import aggregate_filter, rollup_operator
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    ArrayType,
    DataType,
    DataTyped,
    ListWrapper,
    MapType,
    MapWrapper,
    NumericType,
    TraitDataType,
    arg_to_datatype,
)

if TYPE_CHECKING:
    from trilogy.core.models.build.conditions import BuildSubselectComparison


def is_grain_pinned(value: object) -> bool:
    """A value evaluated on the select's rows (`grain_pin`): its anchors say
    where, and a row padded on one still evaluates it, so it proves none of
    them and no padded row lacks it."""
    if isinstance(value, BuildConcept):
        value = value.lineage
    return isinstance(value, BuildFunction) and value.operator == FunctionType.GRAIN_PIN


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

    def canonical_str(self) -> str:
        return f"{canonical_str_for_hash(self.expr)} {self.order}"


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

    def canonical_str(self) -> str:
        order_str = ",".join(canonical_str_for_hash(o) for o in self.order_by)
        over_str = ",".join(canonical_str_for_hash(o) for o in self.over)
        args_str = ",".join(canonical_str_for_hash(a) for a in self.arguments)
        return f"{self.type}([{args_str}], [{over_str}], [{order_str}])"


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

    def canonical_str(self) -> str:
        order_str = ",".join(canonical_str_for_hash(o) for o in self.order_by)
        over_str = ",".join(canonical_str_for_hash(o) for o in self.over)
        return (
            f"{self.type}({canonical_str_for_hash(self.content)} {self.offset},"
            f" [{over_str}], [{order_str}])"
        )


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

    def canonical_str(self) -> str:
        return (
            f"WHEN {canonical_str_for_hash(self.value_expr)} THEN"
            f" {canonical_str_for_hash(self.expr)}"
        )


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

    def canonical_str(self) -> str:
        return (
            f"WHEN {canonical_str_for_hash(self.comparison)} THEN"
            f" {canonical_str_for_hash(self.expr)}"
        )


@dataclass(slots=True)
class BuildCaseElse(DataTyped, BuildConceptArgs):
    expr: BuildExpr

    @cached_property
    def concept_arguments(self):
        return get_concept_arguments(self.expr)

    def output_datatype(self):
        return arg_to_datatype(self.expr)

    def canonical_str(self) -> str:
        return f"ELSE {canonical_str_for_hash(self.expr)}"


@dataclass(slots=True)
class BuildFunction(DataTyped, BuildConceptArgs):
    operator: FunctionType
    arguments: Sequence[
        int
        | float
        | str
        | date
        | datetime
        | MapWrapper[Any, Any]
        | TraitDataType
        | DataType
        | ArrayType
        | MapType
        | NumericType
        | DatePart
        | BuildConcept
        | BuildAggregateWrapper
        | BuildFunction
        | BuildWindowItem
        | BuildParenthetical
        | BuildCaseWhen
        | BuildCaseElse
        | list
        | ListWrapper[Any]
    ]
    output_data_type: CONCRETE_TYPES
    output_purpose: Purpose = field(default=Purpose.KEY)
    arg_count: int = field(default=1)
    valid_inputs: (
        set[DataType | ArrayType | MapType]
        | list[set[DataType | ArrayType | MapType]]
        | None
    ) = None

    def __repr__(self):
        return f'{self.operator.value}({",".join([str(a) for a in self.arguments])})'

    def __str__(self):
        return self.__repr__()

    @property
    def datatype(self):
        return self.output_data_type

    @property
    def output_datatype(self):
        return self.output_data_type

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        base = []
        for arg in self.arguments:
            base += get_concept_arguments(arg)
        return base

    @property
    def alias_arguments(self) -> list[BuildConcept]:
        if self.operator != FunctionType.ALIAS:
            return []
        return self.concept_arguments

    @property
    def aggregate_rollup_signature(self) -> tuple[FunctionType, tuple[str, ...]] | None:
        """`BuildConcept.rollup_signature` of an aggregate computing this."""
        operator = rollup_operator(self)
        if operator is None:
            return None
        arguments = self.arguments
        # `x ? c` and `case when c then x end` are one argument
        filtered = aggregate_filter(arguments[0]) if len(arguments) == 1 else None
        if filtered is not None:
            content, where = filtered
            argument = (
                f"<Filter: {content.canonical_address} where "
                f"{canonical_str_for_hash(where)}>"
            )
            return operator, (argument,)
        return (
            operator,
            tuple(
                sorted(
                    (
                        arg.canonical_address
                        if isinstance(arg, BuildConcept)
                        else canonical_str_for_hash(arg)
                    )
                    for arg in self.arguments
                )
            ),
        )

    @property
    def aggregate_filtered_rollup(
        self,
    ) -> tuple[tuple[FunctionType, tuple[str, ...]], BuildWhereClause] | None:
        """`BuildConcept.filtered_rollup` of an aggregate computing this."""
        if len(self.arguments) != 1:
            return None
        operator = rollup_operator(self)
        filtered = aggregate_filter(self.arguments[0])
        if operator is None or filtered is None:
            return None
        content, where = filtered
        return (operator, (content.canonical_address,)), where

    @property
    def rendered_concept_arguments(self) -> list[BuildConcept]:
        if self.operator in (FunctionType.GROUP, FunctionType.GRAIN_PIN):
            base = self.arguments[0]
            return get_rendered_concept_arguments(base)
        base = []
        for arg in self.arguments:
            base += get_rendered_concept_arguments(arg)
        return base

    @property
    def constant_value(self) -> Any:
        return self.arguments[0]

    @property
    def case_filter(self) -> tuple[BuildConcept, BuildWhereClause] | None:
        if self.operator != FunctionType.CASE:
            return None
        branches = list(self.arguments)
        last = branches[-1] if branches else None
        if isinstance(last, BuildCaseElse):
            if last.expr is not None and last.expr != MagicConstants.NULL:
                return None
            branches = branches[:-1]
        when = branches[0] if len(branches) == 1 else None
        if not isinstance(when, BuildCaseWhen):
            return None
        if not isinstance(when.expr, BuildConcept):
            return None
        return when.expr, BuildWhereClause(conditional=when.comparison)

    def canonical_str(self) -> str:
        rendered = ",".join(canonical_str_for_hash(a) for a in self.arguments)
        return f"{self.operator.value}({rendered})"


@dataclass(slots=True)
class BuildAggregateWrapper(BuildConceptArgs, DataTyped):
    function: BuildFunction
    by: list[BuildConcept] = field(default_factory=list)
    # True when the author pinned no grain (`sum(x)` not `sum(x) by ...`), so
    # `by` was filled from the resolution grain — i.e. the value silently took
    # the enclosing select's grain. Diagnostic metadata only, excluded from
    # equality; diagnostics warn on this in WHERE position.
    grain_inherited: bool = field(default=False, compare=False)

    def __str__(self):
        grain_str = [str(c) for c in self.by] if self.by else "abstract"
        return f"{self.function!s}<{grain_str}>"

    @property
    def is_abstract(self):
        if not self.by:
            return True
        return bool(all(x.address == ALL_ROWS_ADDRESS for x in self.by))

    def with_abstract_by(self) -> BuildAggregateWrapper:
        return BuildAggregateWrapper(function=self.function, by=[])

    @property
    def datatype(self):
        return self.function.datatype

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        return self.function.concept_arguments + self.by

    @property
    def output_datatype(self):
        return self.function.output_datatype

    @property
    def output_purpose(self):
        return self.function.output_purpose

    @property
    def as_aggregate(self) -> BuildAggregateWrapper:
        return self

    @property
    def reads_total(self) -> bool:
        return any(b.address == ALL_ROWS_ADDRESS for b in self.by)

    def canonical_str(self) -> str:
        if self.by:
            grain_str = (
                "["
                + ", ".join(sorted(canonical_str_for_hash(c) for c in self.by))
                + "]"
            )
        else:
            grain_str = "abstract"
        return f"{canonical_str_for_hash(self.function)}<{grain_str}>"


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

    @property
    def concept_filter(self) -> tuple[BuildConcept, BuildWhereClause] | None:
        if isinstance(self.content, BuildConcept):
            return self.content, self.where
        return None

    def canonical_str(self) -> str:
        return (
            f"<Filter: {canonical_str_for_hash(self.content)} where "
            f"{canonical_str_for_hash(self.where)}>"
        )


BuildExpr = (
    BuildWindowItem
    | BuildFilterItem
    | BuildConcept
    | BuildComparison
    | BuildConditional
    | BuildParenthetical
    | BuildBetween
    | BuildFunction
    | BuildAggregateWrapper
    | bool
    | MagicConstants
    | int
    | str
    | float
    | list
)

