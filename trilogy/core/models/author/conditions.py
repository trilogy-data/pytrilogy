"""Author conditions: comparisons, BETWEEN, AND/OR, parentheses, the WHERE and
HAVING clauses that hold them, and a concept filtered by one."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field as dc_field
from dataclasses import replace as dc_replace
from datetime import date, datetime
from typing import TYPE_CHECKING, Any, Self

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    FunctionType,
    Purpose,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptArgs,
    ConceptRef,
    Grain,
    Namespaced,
    ReferenceReplaceable,
    get_concept_arguments,
    get_concept_row_arguments,
)
from trilogy.core.models.author.functions import FilterItem, Function
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    DataTyped,
    ListWrapper,
    TupleWrapper,
    arg_to_datatype,
    constant_domain_violation,
    is_compatible_datatype,
)
from trilogy.utility import string_to_hash

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment
if TYPE_CHECKING:
    from trilogy.core.models.author.expressions import Expr, ReferenceReplacements
    from trilogy.core.models.author.functions import (
        AggregateWrapper,
        FunctionCallWrapper,
        WindowItem,
    )


@dataclass
class Parenthetical(
    DataTyped,
    ConceptArgs,
    ReferenceReplaceable,
    Namespaced,
):
    content: Expr

    def __post_init__(self):
        if isinstance(self.content, Concept):
            self.content = self.content.reference

    def __add__(self, other) -> Parenthetical | Conditional:
        if other is None:
            return self
        elif isinstance(other, (Comparison, Conditional, Parenthetical, Between)):
            return Conditional(left=self, right=other, operator=BooleanOperator.AND)
        raise ValueError(f"Cannot add {self.__class__} and {type(other)}")

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"({self.content!s})"

    def with_namespace(self, namespace: str) -> Parenthetical:
        return Parenthetical(
            content=(
                self.content.with_namespace(namespace)
                if isinstance(self.content, Namespaced)
                else self.content
            )
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return Parenthetical(
            content=(
                self.content.with_reference_replacement(replacements)
                if isinstance(self.content, ReferenceReplaceable)
                else self.content
            )
        )

    @property
    def concept_arguments(self) -> Sequence[ConceptRef]:
        base: list[ConceptRef] = []
        x = self.content
        if isinstance(x, ConceptRef):
            base += [x]
        elif isinstance(x, ConceptArgs):
            base += x.concept_arguments
        return base

    @property
    def row_arguments(self) -> Sequence[ConceptRef]:
        if isinstance(self.content, ConceptArgs):
            return self.content.row_arguments
        return self.concept_arguments

    @property
    def existence_arguments(self) -> Sequence[tuple[ConceptRef, ...]]:
        if isinstance(self.content, ConceptArgs):
            return self.content.existence_arguments
        return []

    @property
    def output_datatype(self):
        return arg_to_datatype(self.content)


@dataclass
class Conditional(ReferenceReplaceable, ConceptArgs, Namespaced, DataTyped):
    left: Expr
    right: Expr
    operator: BooleanOperator

    def __post_init__(self):
        if isinstance(self.left, Concept):
            self.left = self.left.reference
        if isinstance(self.right, Concept):
            self.right = self.right.reference
        if not isinstance(self.operator, BooleanOperator):
            self.operator = BooleanOperator(str(self.operator))

    def __add__(self, other) -> Conditional:
        if other is None or str(other) == str(self):
            return self
        elif isinstance(other, (Comparison, Conditional, Parenthetical, Between)):
            return Conditional(left=self, right=other, operator=BooleanOperator.AND)
        raise ValueError(f"Cannot add {self.__class__} and {type(other)}")

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"{self.left!s} {self.operator.value} {self.right!s}"

    def __eq__(self, other):
        if not isinstance(other, Conditional):
            return False
        return (
            self.left == other.left
            and self.right == other.right
            and self.operator == other.operator
        )

    def __hash__(self):
        return hash(repr(self))

    def with_namespace(self, namespace: str) -> Conditional:
        return Conditional(
            left=(
                self.left.with_namespace(namespace)
                if isinstance(self.left, Namespaced)
                else self.left
            ),
            right=(
                self.right.with_namespace(namespace)
                if isinstance(self.right, Namespaced)
                else self.right
            ),
            operator=self.operator,
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return self.__class__(
            left=(
                self.left.with_reference_replacement(replacements)
                if isinstance(self.left, ReferenceReplaceable)
                else self.left
            ),
            right=(
                self.right.with_reference_replacement(replacements)
                if isinstance(self.right, ReferenceReplaceable)
                else self.right
            ),
            operator=self.operator,
        )

    @property
    def concept_arguments(self) -> Sequence[ConceptRef]:
        output = []
        output += get_concept_arguments(self.left)
        output += get_concept_arguments(self.right)
        return output

    @property
    def row_arguments(self) -> Sequence[ConceptRef]:
        output = []
        output += get_concept_row_arguments(self.left)
        output += get_concept_row_arguments(self.right)
        return output

    @property
    def existence_arguments(self) -> Sequence[tuple[ConceptRef, ...]]:
        output: list[tuple[ConceptRef, ...]] = []
        if isinstance(self.left, ConceptArgs):
            output += self.left.existence_arguments
        if isinstance(self.right, ConceptArgs):
            output += self.right.existence_arguments
        return output

    @property
    def output_datatype(self):
        # a conditional is always a boolean
        return DataType.BOOL

    def decompose(self):
        chunks = []
        if self.operator == BooleanOperator.AND:
            for val in [self.left, self.right]:
                if isinstance(val, Conditional):
                    chunks.extend(val.decompose())
                else:
                    chunks.append(val)
        else:
            chunks.append(self)
        return chunks


@dataclass
class WhereClause(ReferenceReplaceable, ConceptArgs, Namespaced):
    conditional: (
        SubselectComparison | Comparison | Conditional | Parenthetical | Between
    )

    def __repr__(self):
        return str(self.conditional)

    def __str__(self):
        return self.__repr__()

    @property
    def concept_arguments(self) -> Sequence[ConceptRef]:
        return self.conditional.concept_arguments

    @property
    def row_arguments(self) -> Sequence[ConceptRef]:
        return self.conditional.row_arguments

    @property
    def existence_arguments(self) -> Sequence[tuple[ConceptRef, ...]]:
        return self.conditional.existence_arguments

    def with_namespace(self, namespace: str) -> Self:
        return self.__class__(conditional=self.conditional.with_namespace(namespace))

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return self.__class__(
            conditional=self.conditional.with_reference_replacement(replacements)
        )

    def conjoined(self, other: WhereClause) -> WhereClause:
        """A WHERE holding both clauses, ANDed."""
        return WhereClause(
            conditional=Conditional(
                left=self.conditional,
                right=other.conditional,
                operator=BooleanOperator.AND,
            )
        )


def combine_staged_wheres(stages: Sequence[WhereClause]) -> WhereClause | None:
    """AND-fold a `then where` stage chain into the single combined row gate.

    Deliberately not `combine_where_clauses`, the build-side fold: that one
    dedups atoms, which would silently drop a stage that repeats an earlier
    condition and leave the gate no longer reconstructible from the stages.
    """
    if not stages:
        return None
    if len(stages) == 1:
        # A flat where IS its own fold; returning it keeps object identity,
        # which downstream equality-by-identity checks on conditions rely on.
        return stages[0]
    condition = stages[0].conditional
    for stage in stages[1:]:
        condition = Conditional(
            left=condition, right=stage.conditional, operator=BooleanOperator.AND
        )
    return WhereClause(conditional=condition)


def prepend_where_stage(
    stages: Sequence[WhereClause], clause: WhereClause
) -> list[WhereClause]:
    """AND `clause` into the FIRST stage of a chain.

    A new condition that gates the whole statement belongs in stage 1: every
    later stage's computation already sees only rows passing the stages before
    it, so narrowing stage 1 narrows them all. Prepending a separate leading
    stage would say the same thing about the row gate but would additionally
    push the new condition into stage 1's own cross-row computations.
    """
    if not stages:
        return [clause]
    return [clause.conjoined(stages[0]), *stages[1:]]


@dataclass
class HavingClause(WhereClause):
    pass


def _is_row_tuple(x: Any) -> bool:
    """True for a ROW_TUPLE function — an ordered tuple operand of composite
    (row-wise) membership."""
    return isinstance(x, Function) and x.operator == FunctionType.ROW_TUPLE


def _mirror_operator(operator: ComparisonOperator) -> ComparisonOperator:
    """`250 > x` constrains x as `x < 250` — swap direction for the right operand."""
    if operator == ComparisonOperator.GT:
        return ComparisonOperator.LT
    if operator == ComparisonOperator.LT:
        return ComparisonOperator.GT
    if operator == ComparisonOperator.GTE:
        return ComparisonOperator.LTE
    if operator == ComparisonOperator.LTE:
        return ComparisonOperator.GTE
    return operator


@dataclass
class Comparison(ConceptArgs, ReferenceReplaceable, DataTyped, Namespaced):
    left: (
        int
        | str
        | float
        | bool
        | datetime
        | date
        | Function
        | ConceptRef
        | Conditional
        | DataType
        | Comparison
        | FunctionCallWrapper
        | Parenthetical
        | MagicConstants
        | WindowItem
        | AggregateWrapper
        | FilterItem
    )
    right: (
        int
        | str
        | float
        | bool
        | date
        | datetime
        | ConceptRef
        | Function
        | Conditional
        | DataType
        | Comparison
        | FunctionCallWrapper
        | Parenthetical
        | MagicConstants
        | WindowItem
        | AggregateWrapper
        | ListWrapper
        | TupleWrapper
        | FilterItem
    )
    operator: ComparisonOperator

    def __post_init__(self):
        if isinstance(self.left, Concept):
            self.left = self.left.reference
        if isinstance(self.right, Concept):
            self.right = self.right.reference
        self._validate_types()

    def _validate_types(self):
        left_type = arg_to_datatype(self.left)
        right_type = arg_to_datatype(self.right)
        left_name = (
            left_type.name if isinstance(left_type, DataType) else str(left_type)
        )
        right_name = (
            right_type.name if isinstance(right_type, DataType) else str(right_type)
        )
        if self.operator in (ComparisonOperator.IS, ComparisonOperator.IS_NOT):
            if self.right != MagicConstants.NULL and DataType.BOOL != right_type:
                raise SyntaxError(
                    f"Cannot use {self.operator.value} with non-null or boolean value {self.right}"
                )
        elif self.operator in (ComparisonOperator.IN, ComparisonOperator.NOT_IN):
            if _is_row_tuple(self.left) and _is_row_tuple(self.right):
                left_elems = self.left.arguments
                right_elems = self.right.arguments
                if len(left_elems) != len(right_elems):
                    raise SyntaxError(
                        f"Composite membership requires matching arity, got "
                        f"{len(left_elems)} and {len(right_elems)} in {self!s}"
                    )
                for le, re in zip(left_elems, right_elems):
                    lt, rt = arg_to_datatype(le), arg_to_datatype(re)
                    if not is_compatible_datatype(lt, rt):
                        raise SyntaxError(
                            f"Cannot compare composite-membership elements {le} ({lt}) "
                            f"and {re} ({rt}) of different types in {self!s}"
                        )
            elif isinstance(self.right, TupleWrapper):
                # value-list membership: each element must be comparable to the
                # left scalar (elements need not be comparable to each other)
                for elem in self.right.val:
                    et = arg_to_datatype(elem)
                    if not is_compatible_datatype(left_type, et):
                        raise SyntaxError(
                            f"Cannot compare {left_name} and value-list element "
                            f"{elem} ({et}) with operator {self.operator} in {self!s}"
                        )
                    if self.operator == ComparisonOperator.IN:
                        violation = constant_domain_violation(
                            left_type, ComparisonOperator.EQ, elem
                        )
                        if violation:
                            raise SyntaxError(
                                f"Impossible comparison in {self!s}: {violation}"
                            )
            elif isinstance(right_type, ArrayType) and not is_compatible_datatype(
                left_type, right_type.value_data_type
            ):
                raise SyntaxError(
                    f"Cannot compare {left_type} and {right_type} with operator {self.operator} in {self!s}"
                )
            elif isinstance(self.right, Concept) and not is_compatible_datatype(
                left_type, right_type
            ):
                raise SyntaxError(
                    f"Cannot compare {left_name} and {right_name} with operator {self.operator} in {self!s}"
                )
        else:
            if not is_compatible_datatype(left_type, right_type):
                raise SyntaxError(
                    f"Cannot compare {left_name} ({self.left}) and {right_name} ({self.right}) of different types with operator {self.operator.value} in {self!s}"
                )
            violation = constant_domain_violation(left_type, self.operator, self.right)
            if violation is None:
                violation = constant_domain_violation(
                    right_type, _mirror_operator(self.operator), self.left
                )
            if violation:
                raise SyntaxError(f"Impossible comparison in {self!s}: {violation}")

    def __add__(self, other):
        if other is None:
            return self
        if not isinstance(other, (Comparison, Conditional, Parenthetical, Between)):
            # ValueError asserted by tests/core/test_between.py.
            raise ValueError("Cannot add Comparison to non-Comparison")  # noqa: TRY004
        if other == self:
            return self
        return Conditional(left=self, right=other, operator=BooleanOperator.AND)

    def __repr__(self):
        if isinstance(self.left, Concept):
            left = self.left.address
        else:
            left = str(self.left)
        if isinstance(self.right, Concept):
            right = self.right.address
        else:
            right = str(self.right)
        return f"{left} {self.operator.value} {right}"

    def __str__(self):
        return self.__repr__()

    def __eq__(self, other):
        if not isinstance(other, Comparison):
            return False
        return (
            self.left == other.left
            and self.right == other.right
            and self.operator == other.operator
        )

    def __hash__(self):
        return hash(repr(self))

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        # dc_replace so any subclass fields survive the copy
        return dc_replace(
            self,
            left=(
                self.left.with_reference_replacement(replacements)
                if isinstance(self.left, ReferenceReplaceable)
                else self.left
            ),
            right=(
                self.right.with_reference_replacement(replacements)
                if isinstance(self.right, ReferenceReplaceable)
                else self.right
            ),
        )

    def with_namespace(self, namespace: str):
        return dc_replace(
            self,
            left=(
                self.left.with_namespace(namespace)
                if isinstance(self.left, Namespaced)
                else self.left
            ),
            right=(
                self.right.with_namespace(namespace)
                if isinstance(self.right, Namespaced)
                else self.right
            ),
        )

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        """Return concepts directly referenced in where clause"""
        output = []
        output += get_concept_arguments(self.left)
        output += get_concept_arguments(self.right)
        return output

    @property
    def row_arguments(self) -> list[ConceptRef]:
        output = []
        output += get_concept_row_arguments(self.left)
        output += get_concept_row_arguments(self.right)
        return output

    @property
    def existence_arguments(self) -> list[tuple[ConceptRef, ...]]:
        """Return concepts directly referenced in where clause"""
        output: list[tuple[ConceptRef, ...]] = []
        if isinstance(self.left, ConceptArgs):
            output += self.left.existence_arguments
        if isinstance(self.right, ConceptArgs):
            output += self.right.existence_arguments
        return output

    @property
    def output_datatype(self):
        # a conditional is always a boolean
        return DataType.BOOL


@dataclass
class BareCondition(Comparison):
    """A bare value in a condition position (`where active`, `when passes
    then`), spelled against its type: `= true` for a boolean, `bool(x) = true`
    for an integer, `is not null` for anything else. A `def` body meets its
    parameters untyped, so the spelling is re-derived once the call binds
    them (`FunctionFactory.retype_expression`)."""


@dataclass(repr=False, eq=False)
class NegatedCondition(Comparison):
    """`not operand`, held as `coalesce(operand, false) = false` so an UNKNOWN
    operand negates to TRUE. The renderer writes it back as `not operand`."""

    @property
    def operand(self) -> Any:
        assert isinstance(self.left, Function)
        return self.left.arguments[0]


@dataclass(repr=False, eq=False)
class NegatedConditional(Conditional):
    """`not (a and b)`, held pushed down by De Morgan. `written` is the
    negated operand as written, which the renderer writes back."""

    written: Any = dc_field(default=None, compare=False, repr=False)

    def with_namespace(self, namespace: str) -> NegatedConditional:
        base = super().with_namespace(namespace)
        written = self.written
        if isinstance(written, Namespaced):
            written = written.with_namespace(namespace)
        return NegatedConditional(
            left=base.left, right=base.right, operator=base.operator, written=written
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        base = super().with_reference_replacement(replacements)
        written = self.written
        if isinstance(written, ReferenceReplaceable):
            written = written.with_reference_replacement(replacements)
        base.written = written
        return base


@dataclass
class Between(ConceptArgs, ReferenceReplaceable, DataTyped, Namespaced):
    left: (
        int
        | str
        | float
        | bool
        | datetime
        | date
        | Function
        | ConceptRef
        | DataType
        | FunctionCallWrapper
        | Parenthetical
        | MagicConstants
        | WindowItem
        | AggregateWrapper
        | FilterItem
    )
    low: (
        int
        | str
        | float
        | bool
        | date
        | datetime
        | ConceptRef
        | Function
        | DataType
        | FunctionCallWrapper
        | Parenthetical
        | MagicConstants
        | WindowItem
        | AggregateWrapper
        | FilterItem
    )
    high: (
        int
        | str
        | float
        | bool
        | date
        | datetime
        | ConceptRef
        | Function
        | DataType
        | FunctionCallWrapper
        | Parenthetical
        | MagicConstants
        | WindowItem
        | AggregateWrapper
        | FilterItem
    )

    def __post_init__(self):
        if isinstance(self.left, Concept):
            self.left = self.left.reference
        if isinstance(self.low, Concept):
            self.low = self.low.reference
        if isinstance(self.high, Concept):
            self.high = self.high.reference
        self._validate_types()

    def _validate_types(self):
        left_type = arg_to_datatype(self.left)
        for bound, label in ((self.low, "low"), (self.high, "high")):
            bound_type = arg_to_datatype(bound)
            if not is_compatible_datatype(left_type, bound_type):
                left_name = (
                    left_type.name
                    if isinstance(left_type, DataType)
                    else str(left_type)
                )
                bound_name = (
                    bound_type.name
                    if isinstance(bound_type, DataType)
                    else str(bound_type)
                )
                raise SyntaxError(
                    f"Cannot use BETWEEN with incompatible types {left_name} and {bound_name} ({label})"
                )
        # x between low and high == x >= low and x <= high; either arm being
        # provably outside the declared domain makes the whole predicate false
        for bound, op in (
            (self.low, ComparisonOperator.GTE),
            (self.high, ComparisonOperator.LTE),
        ):
            violation = constant_domain_violation(left_type, op, bound)
            if violation:
                raise SyntaxError(f"Impossible comparison in {self!s}: {violation}")

    def __add__(self, other) -> Conditional | Between:
        if other is None:
            return self
        if not isinstance(other, (Comparison, Conditional, Parenthetical, Between)):
            # ValueError asserted by tests/core/test_between.py.
            raise ValueError(f"Cannot add Between to {type(other)}")  # noqa: TRY004
        if other == self:
            return self
        return Conditional(left=self, right=other, operator=BooleanOperator.AND)

    def __repr__(self):
        return f"{self.left} between {self.low} and {self.high}"

    def __str__(self):
        return self.__repr__()

    def __eq__(self, other):
        if not isinstance(other, Between):
            return False
        return (
            self.left == other.left
            and self.low == other.low
            and self.high == other.high
        )

    def __hash__(self):
        return hash(repr(self))

    def with_namespace(self, namespace: str) -> Between:
        return self.__class__(
            left=(
                self.left.with_namespace(namespace)
                if isinstance(self.left, Namespaced)
                else self.left
            ),
            low=(
                self.low.with_namespace(namespace)
                if isinstance(self.low, Namespaced)
                else self.low
            ),
            high=(
                self.high.with_namespace(namespace)
                if isinstance(self.high, Namespaced)
                else self.high
            ),
        )

    def with_reference_replacement(
        self, replacements: ReferenceReplacements
    ) -> Between:
        return self.__class__(
            left=(
                self.left.with_reference_replacement(replacements)
                if isinstance(self.left, ReferenceReplaceable)
                else self.left
            ),
            low=(
                self.low.with_reference_replacement(replacements)
                if isinstance(self.low, ReferenceReplaceable)
                else self.low
            ),
            high=(
                self.high.with_reference_replacement(replacements)
                if isinstance(self.high, ReferenceReplaceable)
                else self.high
            ),
        )

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        return (
            get_concept_arguments(self.left)
            + get_concept_arguments(self.low)
            + get_concept_arguments(self.high)
        )

    @property
    def row_arguments(self) -> list[ConceptRef]:
        return (
            get_concept_row_arguments(self.left)
            + get_concept_row_arguments(self.low)
            + get_concept_row_arguments(self.high)
        )

    @property
    def existence_arguments(self) -> list[tuple[ConceptRef, ...]]:
        output: list[tuple[ConceptRef, ...]] = []
        for child in (self.left, self.low, self.high):
            if isinstance(child, ConceptArgs):
                output += child.existence_arguments
        return output

    @property
    def output_datatype(self):
        return DataType.BOOL


@dataclass(eq=False)
class SubselectComparison(Comparison):
    def __eq__(self, other):
        if not isinstance(other, SubselectComparison):
            return False

        comp = (
            self.left == other.left
            and self.right == other.right
            and self.operator == other.operator
        )
        return comp

    def __hash__(self):
        return hash(repr(self))

    @property
    def row_arguments(self) -> list[ConceptRef]:
        return get_concept_row_arguments(self.left)

    @property
    def existence_arguments(self) -> list[tuple[ConceptRef, ...]]:
        return [tuple(get_concept_arguments(self.right))]


def filtered_concept(
    concept: Concept,
    condition: Conditional | Comparison | Parenthetical | Between,
    environment: Environment | None = None,
) -> Concept:
    """The concept's values where `condition` holds, as a filter concept."""
    if (
        concept.lineage
        and isinstance(concept.lineage, FilterItem)
        and concept.lineage.where.conditional == condition
    ):
        return concept
    hash = string_to_hash(concept.name + str(condition))
    new_lineage = FilterItem(
        content=concept.reference, where=WhereClause(conditional=condition)
    )
    new = Concept(
        name=f"{concept.name}_filter_{hash}",
        datatype=concept.datatype,
        purpose=concept.purpose,
        derivation=Derivation.FILTER,
        granularity=concept.granularity,
        metadata=concept.metadata,
        lineage=new_lineage,
        keys=(concept.keys if concept.purpose == Purpose.PROPERTY else None),
        grain=concept.grain if concept.grain else Grain(components=set()),
        namespace=concept.namespace,
        modifiers=concept.modifiers,
        pseudonyms=concept.pseudonyms,
    )
    if environment:
        environment.add_concept(new)
    return new


from trilogy.core.models.copying import install_dataclass_deepcopy

install_dataclass_deepcopy(globals())
