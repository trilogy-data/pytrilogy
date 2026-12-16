from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from dataclasses import replace as dc_replace
from datetime import date, datetime
from functools import cached_property
from typing import TYPE_CHECKING, Any, Self

from trilogy.constants import DEFAULT_NAMESPACE, VIRTUAL_CONCEPT_PREFIX, MagicConstants
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    NAVIGATION_WINDOW_TYPES,
    NUMBERING_WINDOW_TYPES,
    ZERO_ON_EMPTY_AGGREGATES,
    AggregateGroupingMode,
    BooleanOperator,
    ComparisonOperator,
    DatePart,
    Derivation,
    FunctionType,
    Granularity,
    Modifier,
    Ordering,
    Purpose,
    SetOperator,
    WindowType,
)
from trilogy.core.exceptions import UnionOutputResolutionError
from trilogy.core.models.author import (
    Metadata,
    MultiSelectLineage,
    SelectLineage,
    WhereClause,
)
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    Addressable,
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

if TYPE_CHECKING:
    from trilogy.core.models.build_environment import BuildEnvironment
    from trilogy.core.models.execute import CTE, UnionCTE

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


def canonical_address_for(namespace: str | None, canonical_name: str) -> str:
    """Identity key for canonical-space matching.

    A `_virt_*` canonical name is a hash of the concept's lineage in which every
    concept argument is spelled as a fully-qualified `canonical_address_grain`,
    so the hash is already globally unique. Prefixing it with the *authoring*
    namespace makes one expression written in two namespaces — a query's inline
    `sum(ss.price)` (namespace `local`) and a summary table's bound
    `ss.total_price` (namespace `ss`) — look like two different concepts, which
    hides every datasource-materialized aggregate from canonical-keyed matching.
    Named/root concepts keep the namespace: there `canonical_name` is just the
    concept name and is only unique within its namespace.
    """
    if canonical_name.startswith(VIRTUAL_CONCEPT_PREFIX):
        return f"{DEFAULT_NAMESPACE}.{canonical_name}"
    return f"{namespace}.{canonical_name}"


class BuildConceptArgs:
    @property
    def concept_arguments(self) -> Sequence[BuildConcept]:
        raise NotImplementedError

    @property
    def rendered_concept_arguments(self) -> Sequence[BuildConcept]:
        return self.concept_arguments

    @property
    def existence_arguments(self) -> Sequence[tuple[BuildConcept, ...]]:
        return []

    @property
    def row_arguments(self) -> Sequence[BuildConcept]:
        return self.concept_arguments


GROUPING_IDENTITY_FUNCTIONS = frozenset(
    {FunctionType.GROUPING, FunctionType.GROUPING_ID}
)


def is_grouping_identity(concept: BuildConcept) -> bool:
    """A ``grouping()``/``grouping_id()`` indicator under a ROLLUP/CUBE/GROUPING
    SETS. It renders as an aggregate (computed inside the grouped CTE) but is
    semantically a *key*: the grouping-set bitmask is part of a rollup row's
    identity, distinguishing a subtotal/grand-total (rolled-up dim -> NULL) from a
    leaf carrying a data NULL. It can only be produced inside the grouped CTE, so
    it must be threaded through as a pass-through rather than recovered by a
    join-back on the (nullable) dims — which would collide those rows."""
    lineage = concept.lineage
    return (
        isinstance(lineage, BuildAggregateWrapper)
        and lineage.function.operator in GROUPING_IDENTITY_FUNCTIONS
    )


def is_grain_pinned(value: object) -> bool:
    """A value evaluated on the select's rows (`grain_pin`): its anchors say
    where, and a row padded on one still evaluates it, so it proves none of
    them and no padded row lacks it."""
    if isinstance(value, BuildConcept):
        value = value.lineage
    return isinstance(value, BuildFunction) and value.operator == FunctionType.GRAIN_PIN


def concept_is_relevant(
    concept: BuildConcept,
    others: list[BuildConcept],
) -> bool:
    return _concept_is_relevant(
        concept, concept_collection_equivalent_addresses(others)
    )


def _concept_is_relevant(
    concept: BuildConcept,
    other_addresses: set[str],
) -> bool:
    # A grouping-set identity under ROLLUP/CUBE/GROUPING SETS is part of the
    # pass's row identity: NULL-padding makes the visible dims non-unique, and
    # only the flags disambiguate subtotal/total rows from genuine NULL-key
    # rows. Unlike ordinary aggregates it is never determined by its by-keys.
    if (
        isinstance(concept.lineage, BuildAggregateWrapper)
        and concept.lineage.function.operator in GROUPING_IDENTITY_FUNCTIONS
    ):
        return True
    if concept.is_aggregate and not (
        isinstance(concept.lineage, BuildAggregateWrapper) and concept.lineage.by
    ):

        return False
    if (
        concept.derivation == Derivation.MULTISELECT
        and concept.keys
        and any(c in other_addresses for c in concept.keys)
    ):
        return False
    if (
        concept.purpose in (Purpose.PROPERTY, Purpose.METRIC)
        and concept.keys
        and all(c in other_addresses for c in concept.keys)
    ):
        return False
    # a key is not determined by its own spellings (`o <- order_number`)
    if (
        concept.purpose == Purpose.KEY
        and concept.keys
        and all(
            c in other_addresses and c not in concept.equivalent_addresses
            for c in concept.keys
        )
    ):
        return False
    if concept.purpose in (Purpose.METRIC,):
        if all(c in other_addresses for c in concept.grain.components):
            return False
        if (
            isinstance(concept.lineage, BuildAggregateWrapper)
            and concept.lineage.by
            and all(
                c.address in other_addresses
                or not _concept_is_relevant(c, other_addresses)
                for c in concept.lineage.by
            )
        ):
            return False
    if concept.derivation in (Derivation.UNNEST,):
        return True
    if concept.derivation in (Derivation.BASIC,):
        return any(
            _concept_is_relevant(c, other_addresses) for c in concept.concept_arguments
        )
    if concept.derivation == Derivation.WINDOW:
        if all(c in other_addresses for c in concept.grain.components):
            return False
        return any(
            _concept_is_relevant(c, other_addresses) for c in concept.concept_arguments
        )
    return concept.granularity != Granularity.SINGLE_ROW


def concept_collection_equivalent_addresses(
    concepts: Iterable[BuildConcept],
) -> set[str]:
    addresses: set[str] = set()
    for concept in concepts:
        addresses.update(concept.equivalent_addresses)
    return addresses


def concepts_to_build_grain_concepts(
    concepts: Iterable[BuildConcept | str],
    environment: BuildEnvironment | None,
    padded: frozenset[str] = frozenset(),
) -> set[str]:
    """The minimal components identifying rows over `concepts`. A `padded`
    (NULL-extended) address determines nothing: its NULL rows are many."""
    pconcepts: list[BuildConcept] = []
    for c in concepts:
        if isinstance(c, BuildConcept):
            pconcepts.append(c)
        elif environment:
            pconcepts.append(environment.concepts[c])

        else:
            raise ValueError(
                f"Unable to resolve input {c} without environment provided to concepts_to_grain call"
            )

    # The sort key is load-bearing, not cosmetic. Pseudonym links are
    # one-way: an alias's equivalent_addresses contains the canonical, but
    # the canonical's does not contain its aliases. The dedup below only
    # rejects a concept if `final` already shares an equivalent address
    # with it, so if an alias is processed before its canonical, the
    # canonical's equivalent_addresses (just itself) won't intersect
    # `final` and both end up retained. Callers feed components from a
    # `set`, so without a deterministic order this silently produces
    # different grains run-to-run and breaks downstream
    # `grain_satisfied_by_pregrain` checks (a stray alias makes pregrain
    # look like a superset of the target and force_group=True flips on).
    # Sorting by `len(equivalent_addresses)` puts canonicals first.
    determinants = concept_collection_equivalent_addresses(
        c for c in pconcepts if c.address not in padded
    )
    final: set[str] = set()
    for sub in sorted(
        pconcepts, key=lambda c: (len(c.equivalent_addresses), c.address)
    ):
        if not _concept_is_relevant(sub, determinants):
            continue
        if final & sub.equivalent_addresses:
            continue
        final.add(sub.address)

    # Drop a component the others determine: a key chain (nation.id ->
    # customer.id -> order.id), or a key a table binds beside its grain.
    if environment is not None:
        from trilogy.core.processing.functional_dependency import joined_fd_closure

        reduced = set(final)
        for addr in sorted(final):
            if addr in joined_fd_closure(environment, reduced - {addr} - padded):
                reduced.discard(addr)
        final = reduced

    return final


@dataclass(slots=True)
class _BuildConceptSet:
    concepts: Sequence[BuildConcept]
    addresses: set[str] = field(init=False)
    sorted_addresses: list[str] = field(init=False)

    @staticmethod
    def _key(concept: BuildConcept) -> str:
        return concept.address

    def __post_init__(self):
        self.addresses = {self._key(s) for s in self.concepts}
        self.sorted_addresses = sorted(self.addresses)

    def __str__(self) -> str:
        return f"lcl{self.sorted_addresses!s}"

    def __iter__(self):
        return iter(self.concepts)

    def __eq__(self, other):
        if not isinstance(other, type(self)):
            return False
        return self.addresses == other.addresses

    def issubset(self, other):
        if not isinstance(other, type(self)):
            return False
        return self.addresses.issubset(other.addresses)

    def __contains__(self, other):
        if isinstance(other, str):
            return other in self.addresses
        if not isinstance(other, BuildConcept):
            return False
        return self._key(other) in self.addresses

    def difference(self, other):
        if not isinstance(other, type(self)):
            return False
        return self.addresses.difference(other.addresses)

    def isdisjoint(self, other):
        if not isinstance(other, type(self)):
            return False
        return self.addresses.isdisjoint(other.addresses)


class LooseBuildConceptList(_BuildConceptSet):
    __slots__ = ()


class CanonicalBuildConceptList(_BuildConceptSet):
    __slots__ = ()

    @staticmethod
    def _key(concept: BuildConcept) -> str:
        return concept.canonical_address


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


class ConstantInlineable:

    def inline_constant(self, concept: BuildConcept):
        raise NotImplementedError


def get_concept_row_arguments(expr) -> list[BuildConcept]:
    output = []
    if isinstance(expr, BuildConcept):
        output += [expr]

    elif isinstance(expr, BuildConceptArgs):
        output += expr.row_arguments
    return output


def get_concept_arguments(expr) -> list[BuildConcept]:
    output = []
    if isinstance(expr, BuildConcept):
        output += [expr]

    elif isinstance(
        expr,
        BuildConceptArgs,
    ):
        output += expr.concept_arguments
    return output


def get_rendered_concept_arguments(expr) -> list[BuildConcept]:
    output = []
    if isinstance(expr, BuildConcept):
        output += [expr]

    elif isinstance(
        expr,
        BuildConceptArgs,
    ):
        output += expr.rendered_concept_arguments
    return output


@dataclass(slots=True)
class BuildParamaterizedConceptReference(DataTyped):
    concept: BuildConcept

    def __str__(self):
        return f":{self.concept.address.replace('.', '_')}"

    @property
    def safe_address(self) -> str:
        return self.concept.safe_address

    @property
    def output_datatype(self):
        return self.concept.output_datatype

    @property
    def value(self):
        return self.concept.lineage.arguments[0]


@dataclass(slots=True)
class BuildGrain:
    components: set[str] = field(default_factory=set)
    where_clause: BuildWhereClause | None = None
    _str: str | None = field(default=None, repr=False)
    _str_no_condition: str = field(init=False)
    abstract: bool = field(init=False)

    def __post_init__(self):
        self.abstract = not self.components or all(
            c == ALL_ROWS_ADDRESS for c in self.components
        )
        self._str_no_condition = self._calculate_string_no_condition()

    def without_condition(self):
        if not self.where_clause:
            return self
        return BuildGrain(components=self.components)

    @classmethod
    def from_concepts(
        cls,
        concepts: Iterable[BuildConcept | str],
        environment: BuildEnvironment | None = None,
        where_clause: BuildWhereClause | None = None,
        padded: frozenset[str] = frozenset(),
    ) -> BuildGrain:

        return BuildGrain(
            components=concepts_to_build_grain_concepts(
                concepts, environment=environment, padded=padded
            ),
            where_clause=where_clause,
        )

    def __add__(self, other: BuildGrain) -> BuildGrain:
        if not other:
            return self
        where = self.where_clause
        if other.where_clause:
            if not self.where_clause:
                where = other.where_clause
            elif other.where_clause != self.where_clause:
                where = BuildWhereClause(
                    conditional=BuildConditional(
                        left=self.where_clause.conditional,
                        right=other.where_clause.conditional,
                        operator=BooleanOperator.AND,
                    )
                )
                # raise NotImplementedError(
                #     f"Cannot merge grains with where clauses, self {self.where_clause} other {other.where_clause}"
                # )
        return BuildGrain(
            components=self.components.union(other.components), where_clause=where
        )

    def __sub__(self, other: BuildGrain) -> BuildGrain:
        return BuildGrain(
            components=self.components.difference(other.components),
            where_clause=self.where_clause,
        )

    def __eq__(self, other):
        if other is None:
            return False
        if self.components == other.components:
            return True
        return bool(self.abstract is True and other.abstract is True)

    def issubset(self, other: BuildGrain):
        return self.components.issubset(other.components)

    def union(self, other: BuildGrain):
        addresses = self.components.union(other.components)
        return BuildGrain(components=addresses, where_clause=self.where_clause)

    def isdisjoint(self, other: BuildGrain):
        return self.components.isdisjoint(other.components)

    def intersection(self, other: BuildGrain) -> BuildGrain:
        intersection = self.components.intersection(other.components)
        return BuildGrain(components=intersection)

    def _calculate_string(self):
        if self.abstract:
            base = "Grain<Abstract>"
        else:
            base = "Grain<" + ",".join(sorted(self.components)) + ">"
        if self.where_clause:
            base += f"|{self.where_clause!s}"
        return base

    def _calculate_string_no_condition(self):
        if self.abstract:
            base = "Grain<Abstract>"
        else:
            base = "Grain<" + ",".join(sorted(self.components)) + ">"
        return base

    @property
    def str_no_condition(self):
        return self._str_no_condition

    def __str__(self):
        if self._str:
            return self._str
        self._str = self._calculate_string()
        return self._str

    def __radd__(self, other) -> BuildGrain:
        if other == 0:
            return self
        else:
            return self.__add__(other)


DEFAULT_GRAIN = BuildGrain(components=set())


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
class BuildConcept(Addressable, BuildConceptArgs, DataTyped):
    name: str
    canonical_name: str
    datatype: CONCRETE_TYPES
    purpose: Purpose
    build_is_aggregate: bool
    derivation: Derivation = Derivation.ROOT
    granularity: Granularity = Granularity.MULTI_ROW
    namespace: str | None = field(default=DEFAULT_NAMESPACE)
    metadata: Metadata = field(
        default_factory=lambda: Metadata(description=None, line_number=None),
    )
    lineage: (
        BuildFunction
        | BuildWindowItem
        | BuildFilterItem
        | BuildAggregateWrapper
        | BuildRowsetItem
        | BuildSubselectItem
        | BuildMultiSelectLineage
        | None
    ) = None
    keys: set[str] | None = None
    grain: BuildGrain = field(default=None)  # type: ignore
    modifiers: list[Modifier] = field(default_factory=list)  # type: ignore
    pseudonyms: set[str] = field(default_factory=set)
    address: str = field(init=False)
    canonical_address: str = field(init=False)

    def __post_init__(self):
        self.address = f"{self.namespace}.{self.name}"
        self.canonical_address = canonical_address_for(
            self.namespace, self.canonical_name
        )
        if (
            isinstance(self.lineage, BuildFunction)
            and self.lineage.operator == FunctionType.ALIAS
        ):
            self.pseudonyms.update(
                arg.address for arg in self.lineage.concept_arguments
            )

    @property
    def is_aggregate(self) -> bool:
        return self.build_is_aggregate

    @property
    def zero_on_empty(self) -> bool:
        """An aggregate whose value over no rows is 0, not NULL. A sum of such
        partials is too: a group it has no partial for is a group of no rows."""
        if not isinstance(self.lineage, BuildAggregateWrapper):
            return False
        function = self.lineage.function
        if function.operator in ZERO_ON_EMPTY_AGGREGATES:
            return True
        return function.operator == FunctionType.SUM and any(
            isinstance(arg, BuildConcept) and arg.zero_on_empty
            for arg in function.arguments
        )

    @property
    def is_nullable(self) -> bool:
        """Intrinsic nullability — a column ``?`` or a nullable derivation."""
        return Modifier.NULLABLE in self.modifiers

    @cached_property
    def hash(self) -> int:
        return hash(
            f"{self.name}+{self.datatype}+ {self.purpose} + {self.lineage!s} + {self.namespace} + {self.grain!s} + {self.keys!s}"
        )

    def __hash__(self):
        return self.hash

    def __repr__(self):
        base = f"{self.address}@{self.grain}"
        return base

    @property
    def output_datatype(self):
        return self.datatype

    def __eq__(self, other: object):
        otype = type(other)
        if otype is str and self.address == other:
            return True
        if otype is not BuildConcept:
            return False

        return (
            self.name == other.name  # type: ignore
            and self.datatype == other.datatype  # type: ignore
            and self.purpose == other.purpose  # type: ignore
            and self.namespace == other.namespace  # type: ignore
            and self.grain == other.grain  # type: ignore
            # and self.keys == other.keys
        )

    @cached_property
    def canonical_address_grain(self) -> str:
        return f"{self.canonical_address}@{self.grain!s}"

    @cached_property
    def rollup_signature(
        self,
    ) -> tuple[FunctionType, tuple[str, ...]] | None:
        """`(operator, sorted canonical arg addresses)` for a rollable aggregate.

        Deliberately grain-free: it is the identity a precomputed aggregate shares
        with every coarser aggregate it can roll up to. `canonical_address`
        cannot serve here because it bakes in the by-grain, so a summary table's
        column and the query aggregate it answers never match on it. Each
        argument is identified whole: `sum(x * 2)` is not `sum(x)`. ``None`` for
        anything that is not a rollable aggregate."""
        if not isinstance(self.lineage, BuildAggregateWrapper):
            return None
        operator = rollup_operator(self.lineage.function)
        if operator is None:
            return None
        arguments = self.lineage.function.arguments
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
                    for arg in self.lineage.function.arguments
                )
            ),
        )

    @cached_property
    def filtered_rollup(
        self,
    ) -> tuple[tuple[FunctionType, tuple[str, ...]], BuildWhereClause] | None:
        """For `agg(x ? c)`, spelled so or as `agg(case when c then x end)`,
        the signature of the `agg(x)` a summary stores and `c`:
        `reagg(case when c then agg(x) end)` over its partials is the filtered
        aggregate wherever `c` is a function of the partial's grain
        (`Cover.filtered_sum_exact`). Matched only where the partials are
        re-aggregated, never as the column itself."""
        lineage = self.lineage
        if not (
            isinstance(lineage, BuildAggregateWrapper)
            and len(lineage.function.arguments) == 1
        ):
            return None
        operator = rollup_operator(lineage.function)
        filtered = aggregate_filter(lineage.function.arguments[0])
        if operator is None or filtered is None:
            return None
        content, where = filtered
        return (operator, (content.canonical_address,)), where

    def __str__(self):
        grain = str(self.grain) if self.grain else "Grain<>"
        return f"{self.namespace}.{self.name}@{grain}"

    @property
    def safe_address(self) -> str:
        if self.namespace == DEFAULT_NAMESPACE:
            return self.name.replace(".", "_")
        elif self.namespace:
            return f"{self.namespace.replace('.','_')}_{self.name.replace('.','_')}"
        return self.name.replace(".", "_")

    @property
    def equivalent_addresses(self) -> set[str]:
        return {self.address, *self.pseudonyms}

    @property
    def spellings(self) -> set[str]:
        """The authored and the canonical address: one column, two names."""
        return {self.address, self.canonical_address}

    @property
    def all_spellings(self) -> set[str]:
        """`spellings` widened to the pseudonym class: any name of the value."""
        return {self.address, self.canonical_address, *self.pseudonyms}

    def with_grain(self, grain: BuildGrain | None = None) -> Self:
        grain = grain if grain else DEFAULT_GRAIN
        if grain == self.grain:
            return self
        return self.__class__(
            name=self.name,
            canonical_name=self.canonical_name,
            datatype=self.datatype,
            purpose=self.purpose,
            metadata=self.metadata,
            lineage=self.lineage,
            grain=grain if grain else DEFAULT_GRAIN,
            namespace=self.namespace,
            keys=self.keys,
            modifiers=self.modifiers,
            pseudonyms=self.pseudonyms,
            ## bound
            derivation=self.derivation,
            granularity=self.granularity,
            build_is_aggregate=self.build_is_aggregate,
        )

    def equals_at_grain_of(self, other: BuildConcept) -> bool:
        # `self.with_grain(other.grain) == other` without building the copy.
        return (
            other.grain is not None
            and type(other) is BuildConcept
            and self.name == other.name
            and self.datatype == other.datatype
            and self.purpose == other.purpose
            and self.namespace == other.namespace
        )

    def _default_grain_components(self) -> set[str] | None:
        """Components of the default grain, or None when it is the concept's
        own (or the metric default)."""
        if self.purpose == Purpose.KEY:
            return {self.address}
        if self.purpose == Purpose.PROPERTY:
            components = set(self.keys or ())
            if self.lineage:
                for item in self.lineage.concept_arguments:
                    components.update(x.address for x in item.sources)
            return components
        if self.purpose == Purpose.CONSTANT and self.derivation != Derivation.CONSTANT:
            return {self.address}
        return None

    @property
    def _with_default_grain(self) -> Self:
        # Built grains are compared by components, abstract grains all equal:
        # decide on the components so the common no-op builds no BuildGrain.
        if self.purpose == Purpose.METRIC:
            grain = DEFAULT_GRAIN
            if grain == self.grain:
                return self
        else:
            components = self._default_grain_components()
            if components is None:
                return self
            if self.grain is not None and (
                components == self.grain.components
                or (
                    self.grain.abstract
                    and all(c == ALL_ROWS_ADDRESS for c in components)
                )
            ):
                return self
            grain = BuildGrain(components=components)
        return self.__class__(
            name=self.name,
            canonical_name=self.canonical_name,
            datatype=self.datatype,
            purpose=self.purpose,
            metadata=self.metadata,
            lineage=self.lineage,
            grain=grain,
            keys=self.keys,
            namespace=self.namespace,
            modifiers=self.modifiers,
            pseudonyms=self.pseudonyms,
            ## bound
            derivation=self.derivation,
            granularity=self.granularity,
            build_is_aggregate=self.build_is_aggregate,
        )

    def with_default_grain(self) -> BuildConcept:
        return self._with_default_grain

    @property
    def sources(self) -> list[BuildConcept]:
        """Every concept in this one's lineage, each once, in depth-first order.

        Walked with a visited set: a lineage that reuses a parent along
        several paths (`b <- a + a`, a regression's shared moments) is a DAG,
        and expanding it as a tree costs 2**depth.
        """
        if not self.lineage or isinstance(self.lineage, BuildMultiSelectLineage):
            return []
        output: list[BuildConcept] = []
        seen: set[str] = set()
        stack = list(reversed(self.lineage.concept_arguments))
        while stack:
            item = stack.pop()
            if not isinstance(item, BuildConcept):
                continue
            if item.address == self.address:
                raise SyntaxError(f"BuildConcept {self.address} references itself")
            if item.address in seen:
                continue
            seen.add(item.address)
            output.append(item)
            if item.lineage and not isinstance(item.lineage, BuildMultiSelectLineage):
                stack.extend(reversed(item.lineage.concept_arguments))
        return output

    @property
    def concept_arguments(self) -> list[BuildConcept]:
        return self.lineage.concept_arguments if self.lineage else []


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
    def rendered_concept_arguments(self) -> list[BuildConcept]:
        if self.operator in (FunctionType.GROUP, FunctionType.GRAIN_PIN):
            base = self.arguments[0]
            return get_rendered_concept_arguments(base)
        base = []
        for arg in self.arguments:
            base += get_rendered_concept_arguments(arg)
        return base


@dataclass(slots=True)
class BuildGroupingSets:
    """The ROLLUP/CUBE/GROUPING SETS a GroupNode groups by in place of its
    plain GROUP BY: owned by the node (and its datasource and CTE), never by
    the aggregates it computes, which stay standard to the planner."""

    mode: AggregateGroupingMode
    by: list[BuildConcept]
    sets: list[list[BuildConcept]] = field(default_factory=list)

    @property
    def keys(self) -> set[str]:
        return {c.address for c in self.by} | {c.address for s in self.sets for c in s}

    def computes(self, concept: BuildConcept) -> bool:
        """An aggregate at the pass's keys: one of its outputs."""
        lineage = concept.lineage
        return isinstance(lineage, BuildAggregateWrapper) and {
            c.address for c in lineage.by
        } == {c.address for c in self.by}

    @property
    def has_empty_set(self) -> bool:
        if self.mode in (AggregateGroupingMode.ROLLUP, AggregateGroupingMode.CUBE):
            return True
        return any(not s for s in self.sets)

    def __str__(self) -> str:
        sets = ";".join(",".join(c.address for c in s) for s in self.sets)
        return f"{self.mode.value}({','.join(c.address for c in self.by)}|{sets})"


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


@dataclass(slots=True)
class BuildRowsetLineage(BuildConceptArgs):
    name: str
    derived_concepts: list[str]
    select: SelectLineage | MultiSelectLineage
    scalar: bool = False


@dataclass(slots=True)
class BuildRowsetItem(DataTyped, BuildConceptArgs):
    content: BuildConcept
    rowset: BuildRowsetLineage

    def __repr__(self):
        return f"<Rowset<{self.rowset.name}>: {self.content!s}>"

    def __str__(self):
        return self.__repr__()

    @property
    def output_datatype(self):
        return self.content.datatype

    @property
    def output_purpose(self):
        return self.content.purpose

    @property
    def concept_arguments(self):
        return [self.content]


def get_grouped_aggregate_wrapper(
    concept: BuildConcept,
) -> BuildAggregateWrapper | None:
    lineage = concept.lineage
    if isinstance(lineage, BuildAggregateWrapper):
        return lineage
    if isinstance(lineage, BuildRowsetItem) and isinstance(
        lineage.content.lineage, BuildAggregateWrapper
    ):
        return lineage.content.lineage
    return None


@dataclass(slots=True)
class BuildSubselectItem(DataTyped, BuildConceptArgs):
    content: BuildConcept
    where: BuildWhereClause | None = None
    order_by: list[BuildOrderItem] = field(default_factory=list)
    limit: int | None = None
    outer_arguments: list[BuildConcept] = field(default_factory=list)

    def __repr__(self):
        return f"<Subselect: {self.content!s}>"

    def __str__(self):
        return self.__repr__()

    @property
    def output_datatype(self):
        return ArrayType(type=self.content.datatype)

    @property
    def output_purpose(self):
        return Purpose.PROPERTY

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        # When outer_arguments exist, only expose those to the main query.
        # Inner concepts are resolved separately in gen_subselect_node.
        if self.outer_arguments:
            return list(self.outer_arguments)
        args: list[BuildConcept] = [self.content]
        if self.where:
            args += self.where.concept_arguments
        for item in self.order_by:
            args += item.concept_arguments
        return args

    @cached_property
    def inner_concept_arguments(self) -> list[BuildConcept]:
        """Inner concepts for separate resolution in subselect node."""
        args: list[BuildConcept] = [self.content]
        if self.where:
            args += self.where.concept_arguments
        for item in self.order_by:
            args += item.concept_arguments
        if self.outer_arguments:
            outer_addrs = {a.address for a in self.outer_arguments}
            args = [a for a in args if a.address not in outer_addrs]
        return args


@dataclass(slots=True)
class BuildOrderBy:
    items: list[BuildOrderItem]

    @property
    def concept_arguments(self):
        return [x.expr for x in self.items]


@dataclass(slots=True)
class BuildAlignClause:
    items: list[BuildAlignItem]


@dataclass(slots=True)
class BuildDeriveClause:
    items: list[BuildDeriveItem]


@dataclass(slots=True)
class BuildDeriveItem:
    expr: BuildExpr
    name: str
    namespace: str = field(default=DEFAULT_NAMESPACE)

    @property
    def address(self) -> str:
        return f"{self.namespace}.{self.name}"


@dataclass(slots=True)
class BuildSelectLineage:
    selection: list[BuildConcept]
    hidden_components: set[str]
    local_concepts: dict[str, BuildConcept]
    order_by: BuildOrderBy | None = None
    limit: int | None = None
    meta: Metadata = field(default_factory=lambda: Metadata())
    grain: BuildGrain = field(default_factory=BuildGrain)
    where_clause: BuildWhereClause | None = field(default=None)
    # Ordered `then where` stages, built with the same WHERE factory as the
    # combined `where_clause` so every address aligns with it. This is THE
    # place that decides what counts as staged: populated only for a chain that
    # actually stages something (2+), because a flat where is a one-stage chain
    # that says nothing `where_clause` does not. Downstream code can therefore
    # test it for truth rather than re-deriving the length rule. Discovery uses
    # these to deliver earlier-stage atoms as input filters on later stages'
    # cross-row computations; `where_clause` stays the canonical full row gate.
    where_clauses: list[BuildWhereClause] = field(default_factory=list)
    having_clause: BuildHavingClause | None = field(default=None)
    # Author-side WHERE retained for diagnostics only (never planning). Scoped-
    # join key canonicalization rewrites `where_clause` endpoints to their group
    # representative, so reporting authored row filters needs the original.
    authored_where_clause: WhereClause | None = field(default=None)

    @property
    def output_components(self) -> list[BuildConcept]:
        return self.selection


@dataclass(slots=True)
class BuildMultiSelectLineage(BuildConceptArgs):
    selects: list[SelectLineage]
    grain: BuildGrain
    align: BuildAlignClause
    namespace: str
    local_concepts: dict[str, BuildConcept]
    build_concept_arguments: list[BuildConcept]
    build_output_components: list[BuildConcept]
    hidden_components: set[str]
    order_by: BuildOrderBy | None = None
    limit: int | None = None
    where_clause: BuildWhereClause | None = field(default=None)
    having_clause: BuildHavingClause | None = field(default=None)
    derive: BuildDeriveClause | None = None

    @property
    def derived_concepts(self) -> set[str]:
        output = set()
        for item in self.align.items:
            output.add(item.aligned_concept)
        if self.derive:
            for ditem in self.derive.items:
                output.add(ditem.address)
        return output

    @property
    def output_components(self) -> list[BuildConcept]:
        return self.build_output_components

    @property
    def calculated_derivations(self) -> set[str]:
        output: set[str] = set()
        if not self.derive:
            return output
        for item in self.derive.items:
            output.add(item.address)
        return output

    @property
    def concept_arguments(self) -> list[BuildConcept]:
        return self.build_concept_arguments

    # these are needed to help disambiguate between parents
    def get_merge_concept(self, check: BuildConcept) -> str | None:
        for item in self.align.items:
            if check in item.concepts_lcl:
                return f"{item.namespace}.{item.alias}"
        return None

    def get_merge_concept_resolved(self, check: BuildConcept) -> str | None:
        """`get_merge_concept`, but tolerant of a scoped-join partner or
        pseudonym standing in for the authored align member. A subset/union
        join inside an arm canonicalizes the authored key onto its partner's
        address (`wr.order_number` emitted as `ws.order_number`), so the arm
        node exposes the partner column; the pairing is the same merged key by
        declaration. Mirrors `find_source`'s partner recovery on the planning
        side, so the arm re-exposes its i-th column under the union output."""
        direct = self.get_merge_concept(check)
        if direct is not None:
            return direct
        joined: set[frozenset[str]] = {
            frozenset((s, t))
            for select in self.selects
            for s, t, _ in select.scoped_joins
        }
        for item in self.align.items:
            for c in item.concepts:
                if (
                    frozenset((c.address, check.address)) in joined
                    or check.address in c.pseudonyms
                    or c.address in check.pseudonyms
                ):
                    return f"{item.namespace}.{item.alias}"
        return None

    def find_source(self, concept: BuildConcept, cte: CTE | UnionCTE) -> BuildConcept:
        for x in self.align.items:
            if concept.name == x.alias:
                # the CTE's own column: its lineage is what this CTE renders
                # (a pass rewrites its aggregates' arguments in place)
                for c in x.concepts:
                    if c.address in cte.output_lcl:
                        return next(
                            (o for o in cte.output_columns if o.address == c.address),
                            c,
                        )
                # A scoped join inside an arm can canonicalize an authored
                # member onto its join partner's address (`wr.order_number`
                # emitted as `ws.order_number`), so the arm CTE carries only
                # the partner column. The pairing is the same merged key by
                # declaration — accept a scoped-join partner (or pseudonym
                # twin) among the CTE outputs.
                joined: set[frozenset[str]] = {
                    frozenset((s, t))
                    for select in self.selects
                    for s, t, _ in select.scoped_joins
                }
                for c in x.concepts:
                    for out in cte.output_columns:
                        if (
                            frozenset((c.address, out.address)) in joined
                            or out.address in c.pseudonyms
                            or c.address in out.pseudonyms
                        ):
                            return out

                # a consumer folded into this CTE reads the arm column off the
                # parent it came from, where the CTE itself no longer projects it
                for c in x.concepts:
                    if cte.source_map.get(c.address):
                        return c
                # ... under its join partner's address there too
                for c in x.concepts:
                    for parent in cte.parent_ctes:
                        for out in parent.output_columns:
                            if cte.source_map.get(out.address) and (
                                frozenset((c.address, out.address)) in joined
                                or out.address in c.pseudonyms
                                or c.address in out.pseudonyms
                            ):
                                return out

        # Reaching here means this CTE can't source the column directly
        # (typically an outer aggregate grouped it away before a projection
        # re-referenced it, or a collapsed join kept it only as a pseudonym).
        # The dedicated ValueError subclass lets the renderer's candidate
        # probing recover via a pseudonym twin; unrecovered, it surfaces as an
        # internal planner error, not a "Syntax error" blaming the query.
        raise UnionOutputResolutionError(
            f"Internal planner error: could not resolve union/multiselect output "
            f"'{concept.address}' against CTE '{cte.name}' (it is not in that CTE's "
            f"outputs {sorted(cte.output_lcl.addresses)}). If this came from an "
            f"ORDER BY on a union column, order by the projected output column "
            f"instead."
        )


@dataclass(slots=True)
class BuildUnionSelectLineage(BuildMultiSelectLineage):
    """Build form of a relational `union(...)`/`except(...)`/`intersect(...)`
    TVF: a positional column-stack (SQL set operation) of arm selects. Same
    arm/align machinery as the multiselect build lineage; the distinct type
    routes the planner to the union combiner (`UnionNode`) instead of the
    FULL-JOIN merge. `build_output_components` holds only the bound columns.
    For EXCEPT the arm order is semantic (left-fold)."""

    operator: SetOperator = SetOperator.UNION_ALL


@dataclass(slots=True)
class BuildRollupSelectLineage(BuildUnionSelectLineage):
    """Build form of a relational `rollup`/`cube`/`grouping sets` TVF: one arm
    select, its columns re-exposed as this relation's own outputs."""


@dataclass(slots=True)
class BuildAlignItem:
    alias: str
    concepts: list[BuildConcept]
    namespace: str = field(default=DEFAULT_NAMESPACE)
    hidden: bool = False
    concepts_lcl: LooseBuildConceptList = field(init=False)

    def __post_init__(self):
        self.concepts_lcl = LooseBuildConceptList(concepts=self.concepts)

    @property
    def aligned_concept(self) -> str:
        return f"{self.namespace}.{self.alias}"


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
