from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from dataclasses import replace as dc_replace
from datetime import date, datetime
from functools import cached_property
from typing import Any

from trilogy.constants import VIRTUAL_CONCEPT_PREFIX, MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    DatePart,
    FunctionType,
    Purpose,
)
from trilogy.core.models.author import WhereClause
from trilogy.core.models.build_args import BuildConceptArgs, ConstantInlineable
from trilogy.core.models.build_concept import (
    BuildAggregateWrapper,
    BuildConcept,
    BuildMultiSelectLineage,
    get_concept_arguments,
    get_concept_row_arguments,
    get_rendered_concept_arguments,
)
from trilogy.core.models.build_items import (
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildFilterItem,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
    BuildOrderItem,
    BuildWindowItem,
)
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
    TupleWrapper,
    arg_to_datatype,
)
from trilogy.utility import string_to_hash

# Rollable aggregates re-aggregate their precomputed per-group values into the
# coarser-grain value (`Rollup.lean`). Additive ones re-sum, so each base row
# must sit in exactly one summary group (`Rollup.sum_exact` needs `Nodup`).
# Idempotent ones re-apply themselves and tolerate a row read twice
# (`Rollup.min_exact` does not). (`trilogy.core.processing.aggregate_rollup`
# builds on this; it lives here so the datasource column lookup can use it
# without a cycle.)
ADDITIVE_ROLLUP_FUNCTIONS = {FunctionType.COUNT, FunctionType.SUM}


IDEMPOTENT_ROLLUP_FUNCTIONS = {
    FunctionType.MIN,
    FunctionType.MAX,
    FunctionType.BOOL_AND,
    FunctionType.BOOL_OR,
}


ROLLUP_REAGGREGATES = {
    **{f: FunctionType.SUM for f in ADDITIVE_ROLLUP_FUNCTIONS},
    **{f: f for f in IDEMPOTENT_ROLLUP_FUNCTIONS},
}


def rollup_operator(function: BuildFunction) -> FunctionType | None:
    """The rollable aggregate `function` computes, if any. A distinct count of
    a key is a count of it (`Cover.count_distinct_of_key_exact`): each value
    is counted once either way, so partials of one are partials of the other,
    additive wherever the grain summed away partitions the key (the guard
    every re-summed count passes, `get_rollup_concepts`)."""
    operator = function.operator
    if operator in ROLLUP_REAGGREGATES:
        return operator
    if operator != FunctionType.COUNT_DISTINCT or len(function.arguments) != 1:
        return None
    filtered = aggregate_filter(function.arguments[0])
    key = filtered[0] if filtered else function.arguments[0]
    if isinstance(key, BuildConcept) and key.purpose == Purpose.KEY:
        return FunctionType.COUNT
    return None


def rollup_reaggregate(concept: BuildConcept) -> FunctionType:
    """The function that re-aggregates `concept`'s precomputed values."""
    assert isinstance(concept.lineage, BuildAggregateWrapper)
    operator = rollup_operator(concept.lineage.function)
    assert operator is not None
    return ROLLUP_REAGGREGATES[operator]


def _gen_agg_name(parent: BuildAggregateWrapper) -> str:
    target = parent.with_abstract_by() if parent.is_abstract else parent
    return f"{VIRTUAL_CONCEPT_PREFIX}_agg_{parent.function.operator.value}_{string_to_hash(_canonical_str_for_hash(target))}"


def _gen_window_name(parent: BuildWindowItem) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_window_{parent.type.value}_{string_to_hash(_canonical_str_for_hash(parent))}"


def _gen_filter_name(parent: BuildFilterItem) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_filter_{string_to_hash(_canonical_str_for_hash(parent))}"


def _gen_function_name(parent: BuildFunction) -> str:
    if parent.operator == FunctionType.GROUP:
        return f"{VIRTUAL_CONCEPT_PREFIX}_group_to_{string_to_hash(_canonical_str_for_hash(parent))}"
    return f"{VIRTUAL_CONCEPT_PREFIX}_func_{parent.operator.value}_{string_to_hash(_canonical_str_for_hash(parent))}"


def _gen_paren_name(parent: BuildParenthetical) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_paren_{string_to_hash(_canonical_str_for_hash(parent))}"


def _gen_comp_name(parent: BuildComparison) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_comp_{string_to_hash(_canonical_str_for_hash(parent))}"


def _gen_msl_name(parent: BuildMultiSelectLineage, output: str | None = None) -> str:
    """Named by the construct's authored outputs and which one this is. The
    lineage's repr is not an identity: it embeds build-local state (its
    `local_concepts`, the arms' author scopes) that grows as columns build,
    and every output of one construct shares it."""
    identity = "|".join(
        [type(parent).__name__, *sorted(parent.derived_concepts), f">{output}"]
    )
    return f"{VIRTUAL_CONCEPT_PREFIX}_msl_{string_to_hash(identity)}"


def _gen_default_name(parent: Any) -> str:
    return f"{VIRTUAL_CONCEPT_PREFIX}_{string_to_hash(_canonical_str_for_hash(parent))}"


# Initialized after classes are defined
_CONCEPT_NAME_GENERATORS: dict[type, Callable[[Any], str]] = {}


def generate_concept_name(
    parent: Any,
    merge_concepts: Iterable[str] | None = None,
    output: str | None = None,
) -> str:
    """`output`: the address of the concept named, for a lineage several
    outputs share (a multiselect / union)."""
    generator = _CONCEPT_NAME_GENERATORS.get(type(parent))
    if isinstance(parent, BuildMultiSelectLineage):
        canonical_name = _gen_msl_name(parent, output)
    elif generator:
        canonical_name = generator(parent)
    else:
        canonical_name = _gen_default_name(parent)
    if not merge_concepts:
        return canonical_name
    parts = sorted({canonical_name, *merge_concepts})
    return f"{VIRTUAL_CONCEPT_PREFIX}_merge_{string_to_hash('|'.join(parts))}"


def is_grain_pinned(value: object) -> bool:
    """A value evaluated on the select's rows (`grain_pin`): its anchors say
    where, and a row padded on one still evaluates it, so it proves none of
    them and no padded row lacks it."""
    if isinstance(value, BuildConcept):
        value = value.lineage
    return isinstance(value, BuildFunction) and value.operator == FunctionType.GRAIN_PIN


class BuildOperandArgs(BuildConceptArgs):
    """A predicate whose arguments are its operands', in operand order."""

    @property
    def operands(self) -> tuple:
        raise NotImplementedError

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        return [c for o in self.operands for c in get_concept_arguments(o)]

    @property
    def row_arguments(self) -> list[BuildConcept]:
        return [c for o in self.operands for c in get_concept_row_arguments(o)]

    @property
    def existence_arguments(self) -> list[tuple[BuildConcept, ...]]:
        return [
            e
            for o in self.operands
            if isinstance(o, BuildConceptArgs)
            for e in o.existence_arguments
        ]


@dataclass(slots=True)
class BuildParenthetical(DataTyped, ConstantInlineable, BuildConceptArgs):
    content: BuildExpr

    def __add__(self, other) -> BuildParenthetical | BuildConditional:
        if other is None or str(other) == str(self):
            return self
        elif isinstance(
            other,
            BoolExpr,
        ):
            return BuildConditional(
                left=self, right=other, operator=BooleanOperator.AND
            )
        raise ValueError(f"Cannot add {self.__class__} and {type(other)}")

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"({self.content!s})"

    def inline_constant(self, BuildConcept: BuildConcept):
        return BuildParenthetical(
            content=(
                self.content.inline_constant(BuildConcept)
                if isinstance(self.content, ConstantInlineable)
                else self.content
            )
        )

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        return get_concept_arguments(self.content)

    @property
    def rendered_concept_arguments(self) -> Sequence[BuildConcept]:
        return get_rendered_concept_arguments(self.content)

    @property
    def row_arguments(self) -> Sequence[BuildConcept]:
        # a BuildConcept content is itself a row argument, not its expanded
        # lineage (mirrors concept_arguments)
        return get_concept_row_arguments(self.content)

    @property
    def existence_arguments(self) -> Sequence[tuple[BuildConcept, ...]]:
        if isinstance(self.content, BuildConceptArgs):
            return self.content.existence_arguments
        return []

    @property
    def output_datatype(self):
        return arg_to_datatype(self.content)


@dataclass(slots=True)
class BuildConditional(DataTyped, BuildOperandArgs, ConstantInlineable):
    left: (
        int
        | str
        | float
        | list
        | bool
        | MagicConstants
        | BuildConcept
        | BuildComparison
        | BuildConditional
        | BuildParenthetical
        | BuildSubselectComparison
        | BuildBetween
        | BuildFunction
        | BuildFilterItem
    )
    right: (
        int
        | str
        | float
        | list
        | bool
        | MagicConstants
        | BuildConcept
        | BuildComparison
        | BuildConditional
        | BuildParenthetical
        | BuildSubselectComparison
        | BuildBetween
        | BuildFunction
        | BuildFilterItem
    )
    operator: BooleanOperator

    def __add__(self, other) -> BuildConditional:
        if other is None or str(other) == str(self):
            return self
        elif isinstance(
            other,
            BoolExpr,
        ):
            return BuildConditional(
                left=self, right=other, operator=BooleanOperator.AND
            )
        raise ValueError(f"Cannot add {self.__class__} and {type(other)}")

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"{self.left!s} {self.operator.value} {self.right!s}"

    def __eq__(self, other):
        if not isinstance(other, BuildConditional):
            return False
        return (
            self.left == other.left
            and self.right == other.right
            and self.operator == other.operator
        )

    def inline_constant(self, constant: BuildConcept) -> BuildConditional:
        assert isinstance(constant.lineage, BuildFunction)
        new_val = constant.lineage.arguments[0]
        if isinstance(self.left, ConstantInlineable):
            new_left = self.left.inline_constant(constant)
        elif (
            isinstance(self.left, BuildConcept)
            and self.left.address == constant.address
        ):
            new_left = new_val
        else:
            new_left = self.left

        if isinstance(self.right, ConstantInlineable):
            new_right = self.right.inline_constant(constant)
        elif (
            isinstance(self.right, BuildConcept)
            and self.right.address == constant.address
        ):
            new_right = new_val
        else:
            new_right = self.right

        if self.right == constant:
            new_right = new_val

        return BuildConditional(
            left=new_left,
            right=new_right,
            operator=self.operator,
        )

    @property
    def operands(self) -> tuple:
        return (self.left, self.right)

    def decompose(self):
        chunks = []
        if self.operator == BooleanOperator.AND:
            for val in [self.left, self.right]:
                if isinstance(val, BuildConditional):
                    chunks.extend(val.decompose())
                else:
                    chunks.append(val)
        else:
            chunks.append(self)
        return chunks

    @property
    def output_datatype(self):
        return DataType.BOOL


def and_atoms(condition: object) -> list:
    """Every AND-ed atom, a bare boolean concept included, which
    ``decompose_condition`` keeps bundled with its siblings."""
    if isinstance(condition, BuildConditional):
        return condition.decompose()
    return [condition]


@dataclass(slots=True)
class BuildWhereClause(BuildConceptArgs):
    conditional: (
        BuildSubselectComparison
        | BuildComparison
        | BuildConditional
        | BuildParenthetical
        | BuildBetween
    )

    def __eq__(self, other):
        if not isinstance(other, (BuildWhereClause, WhereClause)):
            return False
        return self.conditional == other.conditional

    def __repr__(self):
        return str(self.conditional)

    def __str__(self):
        return self.__repr__()

    def conjoined(self, other: BuildWhereClause) -> BuildWhereClause:
        """Both clauses, ANDed."""
        return BuildWhereClause(
            conditional=BuildConditional(
                left=self.conditional,
                right=other.conditional,
                operator=BooleanOperator.AND,
            )
        )

    @property
    def concept_arguments(self) -> list[BuildConcept]:
        return self.conditional.concept_arguments

    @property
    def row_arguments(self) -> Sequence[BuildConcept]:
        return self.conditional.row_arguments

    @property
    def existence_arguments(self) -> Sequence[tuple[BuildConcept, ...]]:
        return self.conditional.existence_arguments


class BuildHavingClause(BuildWhereClause):
    pass


@dataclass(slots=True)
class BuildComparison(DataTyped, BuildOperandArgs, ConstantInlineable):

    left: (
        int
        | str
        | float
        | bool
        | datetime
        | date
        | BuildFunction
        | BuildConcept
        | BuildConditional
        | DataType
        | BuildComparison
        | BuildParenthetical
        | MagicConstants
        | BuildWindowItem
        | BuildAggregateWrapper
        | ListWrapper
        | TupleWrapper
    )
    right: (
        int
        | str
        | float
        | bool
        | date
        | datetime
        | BuildConcept
        | BuildFunction
        | BuildConditional
        | DataType
        | BuildComparison
        | BuildParenthetical
        | MagicConstants
        | BuildWindowItem
        | BuildAggregateWrapper
        | TupleWrapper
        | ListWrapper
    )
    operator: ComparisonOperator

    def __add__(self, other):
        if other is None:
            return self
        if not isinstance(
            other,
            BoolExpr,
        ):
            # ValueError asserted by tests/core/test_between.py.
            raise ValueError(f"Cannot add {type(other)} to {__class__}")  # noqa: TRY004
        if other == self:
            return self
        return BuildConditional(left=self, right=other, operator=BooleanOperator.AND)

    def __repr__(self):
        if isinstance(self.left, BuildConcept):
            left = self.left.address
        else:
            left = str(self.left)
        if isinstance(self.right, BuildConcept):
            right = self.right.address
        else:
            right = str(self.right)
        return f"{left} {self.operator.value} {right}"

    def __str__(self):
        return self.__repr__()

    def __eq__(self, other):
        if not isinstance(other, BuildComparison):
            return False
        return (
            self.left == other.left
            and self.right == other.right
            and self.operator == other.operator
        )

    def inline_constant(self, constant: BuildConcept):
        assert isinstance(constant.lineage, BuildFunction)
        new_val = constant.lineage.arguments[0]
        if isinstance(self.left, ConstantInlineable):
            new_left = self.left.inline_constant(constant)
        elif (
            isinstance(self.left, BuildConcept)
            and self.left.address == constant.address
        ):
            new_left = new_val
        else:
            new_left = self.left
        if isinstance(self.right, ConstantInlineable):
            new_right = self.right.inline_constant(constant)
        elif (
            isinstance(self.right, BuildConcept)
            and self.right.address == constant.address
        ):
            new_right = new_val
        else:
            new_right = self.right

        # dc_replace so any subclass fields survive the copy
        return dc_replace(
            self,
            left=new_left,
            right=new_right,
        )

    @property
    def operands(self) -> tuple:
        return (self.left, self.right)

    @property
    def output_datatype(self):
        return DataType.BOOL


@dataclass(slots=True)
class BuildSubselectComparison(BuildComparison):
    # every member of the right-hand set is non-null (`Factory._null_free_set`)
    null_free_members: bool = False

    def __eq__(self, other):
        if not isinstance(other, BuildSubselectComparison):
            return False

        comp = (
            self.left == other.left
            and self.right == other.right
            and self.operator == other.operator
        )
        return comp

    @property
    def row_arguments(self) -> list[BuildConcept]:
        return get_concept_row_arguments(self.left)

    @property
    def existence_arguments(self) -> list[tuple[BuildConcept, ...]]:
        return [tuple(get_concept_arguments(self.right))]


@dataclass(slots=True)
class BuildBetween(DataTyped, BuildOperandArgs, ConstantInlineable):
    left: (
        int
        | str
        | float
        | bool
        | datetime
        | date
        | BuildFunction
        | BuildConcept
        | DataType
        | BuildParenthetical
        | MagicConstants
        | BuildWindowItem
        | BuildAggregateWrapper
    )
    low: (
        int
        | str
        | float
        | bool
        | date
        | datetime
        | BuildConcept
        | BuildFunction
        | DataType
        | BuildParenthetical
        | MagicConstants
        | BuildWindowItem
        | BuildAggregateWrapper
    )
    high: (
        int
        | str
        | float
        | bool
        | date
        | datetime
        | BuildConcept
        | BuildFunction
        | DataType
        | BuildParenthetical
        | MagicConstants
        | BuildWindowItem
        | BuildAggregateWrapper
    )

    def __add__(self, other):
        if other is None:
            return self
        if not isinstance(
            other,
            BoolExpr,
        ):
            # ValueError asserted by tests/core/test_between.py.
            raise ValueError(f"Cannot add {type(other)} to {__class__}")  # noqa: TRY004
        if other == self:
            return self
        return BuildConditional(left=self, right=other, operator=BooleanOperator.AND)

    def __repr__(self):
        return f"{self.left} between {self.low} and {self.high}"

    def __str__(self):
        return self.__repr__()

    def __eq__(self, other):
        if not isinstance(other, BuildBetween):
            return False
        return (
            self.left == other.left
            and self.low == other.low
            and self.high == other.high
        )

    def __hash__(self):
        return hash(repr(self))

    def inline_constant(self, constant: BuildConcept) -> BuildBetween:
        assert isinstance(constant.lineage, BuildFunction)
        new_val = constant.lineage.arguments[0]

        def _replace(child):
            if isinstance(child, ConstantInlineable):
                return child.inline_constant(constant)
            if isinstance(child, BuildConcept) and child.address == constant.address:
                return new_val
            return child

        return BuildBetween(
            left=_replace(self.left),
            low=_replace(self.low),
            high=_replace(self.high),
        )

    @property
    def operands(self) -> tuple:
        return (self.left, self.low, self.high)

    @property
    def output_datatype(self):
        return DataType.BOOL


def aggregate_filter(
    argument: object,
) -> tuple[BuildConcept, BuildWhereClause] | None:
    """`(x, c)` for an aggregate argument that is `x` where `c` holds and NULL
    elsewhere: `x ? c`, or `case when c then x [else null] end`, inline or
    through a concept. Both spellings are one value per row
    (`Cover.filtered`), so discovery reads either as the pair."""
    if isinstance(argument, BuildConcept):
        lineage = argument.lineage
        if isinstance(lineage, BuildFilterItem) and isinstance(
            lineage.content, BuildConcept
        ):
            return lineage.content, lineage.where
        argument = lineage
    if not (
        isinstance(argument, BuildFunction) and argument.operator == FunctionType.CASE
    ):
        return None
    branches = list(argument.arguments)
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
                f"{_canonical_str_for_hash(where)}>"
            )
            return operator, (argument,)
        return (
            operator,
            tuple(
                sorted(
                    (
                        arg.canonical_address
                        if isinstance(arg, BuildConcept)
                        else _canonical_str_for_hash(arg)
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


# Anything that can sit in a WHERE / HAVING / join condition. Subclasses of
# BuildComparison (e.g. BuildSubselectComparison) are covered structurally.
BoolExpr = BuildComparison | BuildConditional | BuildParenthetical | BuildBetween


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


def _canonical_str_for_hash(arg: Any) -> str:
    """Canonical string repr used for canonical_name hashing.

    Substitutes BuildConcept references with `canonical_address_grain` so that
    two concepts sharing the same canonical lineage (e.g. `year(x_date)` and
    `x_date.year`) hash to the same name, and any virtual concept derived from
    them (e.g. `count(id) by x_date.year` vs `count(id) by year_via_func`)
    inherits that equivalence.
    """
    if isinstance(arg, BuildConcept):
        return arg.canonical_address_grain
    if isinstance(arg, BuildAggregateWrapper):
        if arg.by:
            grain_str = (
                "["
                + ", ".join(sorted(_canonical_str_for_hash(c) for c in arg.by))
                + "]"
            )
        else:
            grain_str = "abstract"
        return f"{_canonical_str_for_hash(arg.function)}<{grain_str}>"
    if isinstance(arg, BuildFunction):
        rendered = ",".join(_canonical_str_for_hash(a) for a in arg.arguments)
        return f"{arg.operator.value}({rendered})"
    if isinstance(arg, BuildNumberingWindowItem):
        order_str = ",".join(_canonical_str_for_hash(o) for o in arg.order_by)
        over_str = ",".join(_canonical_str_for_hash(o) for o in arg.over)
        args_str = ",".join(_canonical_str_for_hash(a) for a in arg.arguments)
        return f"{arg.type}([{args_str}], [{over_str}], [{order_str}])"
    if isinstance(arg, BuildNavigationWindowItem):
        order_str = ",".join(_canonical_str_for_hash(o) for o in arg.order_by)
        over_str = ",".join(_canonical_str_for_hash(o) for o in arg.over)
        return (
            f"{arg.type}({_canonical_str_for_hash(arg.content)} {arg.offset},"
            f" [{over_str}], [{order_str}])"
        )
    if isinstance(arg, BuildOrderItem):
        return f"{_canonical_str_for_hash(arg.expr)} {arg.order}"
    if isinstance(arg, BuildFilterItem):
        return (
            f"<Filter: {_canonical_str_for_hash(arg.content)} where "
            f"{_canonical_str_for_hash(arg.where)}>"
        )
    if isinstance(arg, BuildWhereClause):
        return _canonical_str_for_hash(arg.conditional)
    if isinstance(arg, BuildParenthetical):
        return f"({_canonical_str_for_hash(arg.content)})"
    if isinstance(arg, BuildSubselectComparison):
        return (
            f"{_canonical_str_for_hash(arg.left)} {arg.operator.value}"
            f" {_canonical_str_for_hash(arg.right)}"
        )
    if isinstance(arg, BuildComparison):
        return (
            f"{_canonical_str_for_hash(arg.left)} {arg.operator.value}"
            f" {_canonical_str_for_hash(arg.right)}"
        )
    if isinstance(arg, BuildConditional):
        return (
            f"{_canonical_str_for_hash(arg.left)} {arg.operator.value}"
            f" {_canonical_str_for_hash(arg.right)}"
        )
    if isinstance(arg, BuildCaseWhen):
        return (
            f"WHEN {_canonical_str_for_hash(arg.comparison)} THEN"
            f" {_canonical_str_for_hash(arg.expr)}"
        )
    if isinstance(arg, BuildCaseSimpleWhen):
        return (
            f"WHEN {_canonical_str_for_hash(arg.value_expr)} THEN"
            f" {_canonical_str_for_hash(arg.expr)}"
        )
    if isinstance(arg, BuildCaseElse):
        return f"ELSE {_canonical_str_for_hash(arg.expr)}"
    return str(arg)


# Initialize the concept name generators after classes are defined
_CONCEPT_NAME_GENERATORS.update(
    {
        BuildAggregateWrapper: _gen_agg_name,
        BuildNumberingWindowItem: _gen_window_name,
        BuildNavigationWindowItem: _gen_window_name,
        BuildFilterItem: _gen_filter_name,
        BuildFunction: _gen_function_name,
        BuildParenthetical: _gen_paren_name,
        BuildComparison: _gen_comp_name,
    }
)
