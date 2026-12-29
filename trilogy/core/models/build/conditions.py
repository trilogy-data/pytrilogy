"""Built conditions: comparisons, BETWEEN, AND/OR, parentheses, and the
WHERE and HAVING clauses that hold them."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace as dc_replace
from datetime import date, datetime
from functools import cached_property
from typing import TYPE_CHECKING

from trilogy.constants import MagicConstants
from trilogy.core.enums import BooleanOperator, ComparisonOperator
from trilogy.core.models.author.conditions import WhereClause
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildConceptArgs,
    canonical_str_for_hash,
    get_concept_arguments,
    get_concept_row_arguments,
    get_rendered_concept_arguments,
)
from trilogy.core.models.core import (
    DataType,
    DataTyped,
    ListWrapper,
    TupleWrapper,
    arg_to_datatype,
)

if TYPE_CHECKING:
    from trilogy.core.models.build.functions import (
        BuildAggregateWrapper,
        BuildExpr,
        BuildFilterItem,
        BuildFunction,
        BuildWindowItem,
    )


class BuildOperandArgs(BuildConceptArgs):
    """A predicate whose arguments are its operands', in operand order."""

    @property
    def operands(self) -> tuple:
        raise NotImplementedError

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        return [c for o in self.operands for c in get_concept_arguments(o)]

    @cached_property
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


class ConstantInlineable:

    def inline_constant(self, concept: BuildConcept):
        raise NotImplementedError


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

    @cached_property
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

    def canonical_str(self) -> str:
        return f"({canonical_str_for_hash(self.content)})"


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
        new_val = constant.constant_value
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

    def canonical_str(self) -> str:
        return (
            f"{canonical_str_for_hash(self.left)} {self.operator.value}"
            f" {canonical_str_for_hash(self.right)}"
        )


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

    def canonical_str(self) -> str:
        return canonical_str_for_hash(self.conditional)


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
        new_val = constant.constant_value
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

    def canonical_str(self) -> str:
        return (
            f"{canonical_str_for_hash(self.left)} {self.operator.value}"
            f" {canonical_str_for_hash(self.right)}"
        )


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

    @cached_property
    def row_arguments(self) -> list[BuildConcept]:
        row = get_concept_row_arguments(self.left)
        # a written list's columns are of the row tested, not of a set
        return row + get_concept_row_arguments(self.right) if self._listed else row

    @property
    def _listed(self) -> bool:
        return isinstance(self.right, (tuple, list))

    @property
    def existence_arguments(self) -> list[tuple[BuildConcept, ...]]:
        if self._listed:
            return []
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
        new_val = constant.constant_value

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


# Anything that can sit in a WHERE / HAVING / join condition. Subclasses of
# BuildComparison (e.g. BuildSubselectComparison) are covered structurally.
BoolExpr = BuildComparison | BuildConditional | BuildParenthetical | BuildBetween
