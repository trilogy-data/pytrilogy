from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from dataclasses import replace as dc_replace
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from functools import cached_property, reduce, singledispatchmethod
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Self,
    TypeGuard,
)

from trilogy.constants import (
    DEFAULT_NAMESPACE,
    PRESENCE_PROBE_PREFIX,
    VIRTUAL_CONCEPT_PREFIX,
    MagicConstants,
)
from trilogy.core.casts import cast_introduces_null
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.domain_graph import DomainGraph, EdgeScope, assemble_full_graph
from trilogy.core.enums import (
    NAVIGATION_WINDOW_TYPES,
    NULL_INTRODUCING_FUNCTIONS,
    NULL_STRICT_FUNCTIONS,
    NUMBERING_WINDOW_TYPES,
    SYMMETRIC_JOIN_TYPES,
    ZERO_ON_EMPTY_AGGREGATES,
    AggregateGroupingMode,
    BooleanOperator,
    ComparisonOperator,
    DatasourceState,
    DatePart,
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    JoinType,
    Modifier,
    Ordering,
    Purpose,
    SetOperator,
    WindowType,
)
from trilogy.core.exceptions import (
    InvalidSyntaxException,
    UnionOutputResolutionError,
)
from trilogy.core.grain_pin import (
    absorbs_null,
    by_anchors,
    grain_pin,
    inline_basic,
    is_null_absorbing,
    pin_keys,
    reads_nested_value,
    statement_graph,
)
from trilogy.core.models.author import (
    AggregateGrouping,
    AggregateWrapper,
    AlignClause,
    AlignItem,
    ArgBinding,
    Between,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    Comparison,
    Concept,
    ConceptRef,
    Conditional,
    DeriveClause,
    DeriveItem,
    FilterItem,
    FuncArgs,
    Function,
    FunctionCallWrapper,
    Grain,
    HavingClause,
    Metadata,
    MultiSelectLineage,
    NavigationWindowItem,
    NumberingWindowItem,
    OrderBy,
    OrderItem,
    Parenthetical,
    RollupSelectLineage,
    RowsetItem,
    RowsetLineage,
    SelectLineage,
    SubqueryItem,
    SubselectComparison,
    SubselectItem,
    UndefinedConcept,
    UnionSelectLineage,
    WhereClause,
    WindowItem,
    raw_select_grain,
)
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    Addressable,
    ArrayType,
    DataType,
    DataTyped,
    EnumType,
    ListWrapper,
    MapType,
    MapWrapper,
    NumericType,
    StructType,
    TraitDataType,
    TupleWrapper,
    ValidatedType,
    arg_to_datatype,
)
from trilogy.core.models.datasource import (
    Address,
    ColumnAssignment,
    Datasource,
    DatasourceMetadata,
    RawColumnExpr,
)
from trilogy.core.models.environment import Environment
from trilogy.utility import string_to_hash

# TODO: refactor to avoid these
if TYPE_CHECKING:
    from trilogy.core.models.build_environment import BuildEnvironment
    from trilogy.core.models.execute import CTE, UnionCTE


LOGGER_PREFIX = "[MODELS_BUILD]"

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


def _constant_bool_comparison(value: bool) -> BuildComparison:
    # WHERE/HAVING that constant-folds to a bool needs to round-trip through
    # the BoolExpr pipeline. `1=1` / `1=0` renders portably and has no
    # row_arguments, so downstream optimizers see a no-op condition.
    return BuildComparison(
        left=1, right=1 if value else 0, operator=ComparisonOperator.EQ
    )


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


def _rowset_determines(
    graph: Any,
    concepts: Mapping[str, Concept],
    pseudonyms: Mapping[str, set[str]],
    determinants: set[str],
    target: str,
) -> bool:
    """The global FD closure, read within one rowset's rows at a time: it
    crosses rowsets only where a join pairs a column with its pseudonym:
    `t.tree_id` fixes `t.species`, the key `r` joins on, so `r.v0`; it fixes
    no `r.city`, though `tree_id` determines `city`."""
    known = set(determinants)
    while True:
        known |= {a for k in known for a in pseudonyms.get(k, ())}
        if target in known or graph.determines(
            _same_rowset(known, concepts, target), target
        ):
            return True
        new = {
            key
            for key in pseudonyms
            if key not in known
            and graph.determines(_same_rowset(known, concepts, key), key)
        }
        if not new:
            return False
        known |= new


def _fans_out_past(
    graph: Any,
    concepts: Mapping[str, Concept],
    pseudonyms: Mapping[str, set[str]],
    lineage: BuildAggregateWrapper,
    kept: set[str],
    address: str,
) -> bool:
    """`address` is another rowset's column than the one the aggregate reads,
    the `by` fixes no row of that rowset, and the rest of the `by` fixes the
    row of the aggregate's own: each group sharing the rest reads that one
    row, so grouped by `address` the value only repeats (`count(r.tree_id)` by
    `r.tree_id, t.w0`). Where the rest fixes no row of it, `address` splits
    its rows by their partners (`min(r.v0)` by `r.city, t.city`;
    `Rowsets.partner_column_splits_rows`)."""
    own = {rowset_of(c) for c in lineage.function.concept_arguments}
    other = rowset_of(concepts[address]) if address in concepts else None
    if other is None or len(own) != 1 or other in own or None in own:
        return False
    rest = kept - {address}
    return not all(
        _rowset_determines(graph, concepts, pseudonyms, kept, column)
        for column, concept in concepts.items()
        if rowset_of(concept) == other
    ) and all(
        _rowset_determines(graph, concepts, pseudonyms, rest, column)
        for column, concept in concepts.items()
        if rowset_of(concept) in own
    )


def _same_rowset(
    addresses: set[str], concepts: Mapping[str, Concept], target: str
) -> set[str]:
    name = rowset_of(concepts[target]) if target in concepts else None
    return {
        a
        for a in addresses
        if (rowset_of(concepts[a]) if a in concepts else None) == name
    }


def rowset_of(concept: Concept | BuildConcept | None) -> str | None:
    """The rowset `concept` is a handle of."""
    if concept is None:
        return None
    lineage = concept.lineage
    if isinstance(lineage, BuildRowsetItem):
        return lineage.rowset.name
    return lineage.rowset.name if isinstance(lineage, RowsetItem) else None


def handle_content(concept: BuildConcept | None) -> BuildConcept | None:
    """The body column `concept` is a handle of; None for a non-handle."""
    if concept is None or not isinstance(concept.lineage, BuildRowsetItem):
        return None
    return concept.lineage.content


def counted_key(concept: BuildConcept) -> BuildConcept | None:
    """The key a COUNT counts: `count(order_id)`, or the content of
    `count(order_id ? cond)`. Counting a key is counting at the key's grain."""
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return None
    function = concept.lineage.function
    if function.operator != FunctionType.COUNT or len(function.arguments) != 1:
        return None
    content = function.arguments[0]
    if not isinstance(content, BuildConcept):
        return None
    if content.derivation == Derivation.FILTER and isinstance(
        content.lineage, BuildFilterItem
    ):
        inner = content.lineage.content
        if not isinstance(inner, BuildConcept):
            return None
        content = inner
    return content if content.purpose == Purpose.KEY else None


def body_address(handle: BuildConcept) -> str | None:
    """The body column a handle re-exposes, through its select alias
    (`s_cust as cust` re-exposes `s_cust`); None for a non-handle."""
    content = handle_content(handle)
    if content is None:
        return None
    lineage = content.lineage
    if isinstance(lineage, BuildFunction) and lineage.operator == FunctionType.ALIAS:
        return lineage.concept_arguments[0].address
    return content.address


def body_column(concept: BuildConcept) -> BuildConcept:
    """The column a chain of handles reads in its innermost body."""
    while (content := handle_content(concept)) is not None:
        concept = content
    return concept


def rowsets_read_by(concepts: Iterable[BuildConcept]) -> set[str]:
    """Names of the rowsets whose handles these concepts are or derive from
    (`buyers_a.cust_id as a_cust` reads `buyers_a`); the walk stops at a
    handle, whose body is not the reader's to see."""
    names: set[str] = set()
    stack = list(concepts)
    seen: set[str] = set()
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        if (name := rowset_of(concept)) is not None:
            names.add(name)
            continue
        stack.extend(concept.concept_arguments)
    return names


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
        from trilogy.core.processing.functional_dependency import (
            joined_fd_closure,
        )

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


def _is_row_array_membership(left: Any, right: Any) -> bool:
    """`x in <list concept>` tests the list on x's own row, not every list's
    members: a row-level comparison, not an existence set."""
    return (
        isinstance(right, BuildConcept)
        and isinstance(right.datatype, ArrayType)
        and not isinstance(arg_to_datatype(left), ArrayType)
    )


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


@dataclass(slots=True)
class BuildColumnAssignment:
    alias: str | RawColumnExpr | BuildFunction | BuildAggregateWrapper
    concept: BuildConcept
    modifiers: set[Modifier] = field(default_factory=set)
    # The author-declared concept address this column bound BEFORE a scoped
    # join/merge substituted it onto the relation's canonical address — the
    # column's ORIGIN DOMAIN NODE (docs/domain_graph_design.md), threaded
    # FORWARD so plan-level rulings on a same-address join pair can resolve
    # which relation endpoint each side physically carries. None = no
    # substitution; the concept's own address is its origin.
    origin_address: str | None = None
    # The binding itself says `?`: some of this table's rows name no member.
    # A column nullable only because its concept declares NULL holds a member
    # on every row.
    optional: bool = False

    @property
    def is_complete(self) -> bool:
        return Modifier.PARTIAL not in self.modifiers

    @property
    def is_nullable(self) -> bool:
        return Modifier.NULLABLE in self.modifiers

    @property
    def origin_concept_address(self) -> str:
        """The authored concept address this column physically carries —
        `origin_address` when a scoped relation substituted the binding onto
        its canonical, else the concept's own address."""
        return (
            self.origin_address
            if self.origin_address is not None
            else self.concept.address
        )


@dataclass(slots=True)
class BuildDatasource:
    name: str
    columns: list[BuildColumnAssignment]
    address: Address | str
    grain: BuildGrain = field(
        default_factory=lambda: DEFAULT_GRAIN,
    )
    namespace: str | None = field(default=DEFAULT_NAMESPACE)
    metadata: DatasourceMetadata = field(
        default_factory=lambda: DatasourceMetadata(freshness_concept=None)
    )
    where: BuildWhereClause | None = None
    non_partial_for: BuildWhereClause | None = None
    # See ``Datasource.column_level_partial_addresses``.
    column_level_partial_addresses: set[str] = field(default_factory=set)
    # Bindings a `subset` merge or join marks partial: a covering union keeps
    # them partial, as it does a column-level ``~``.
    subset_merge_addresses: set[str] = field(default_factory=set)

    def __hash__(self):
        return self.identifier.__hash__()

    def __eq__(self, other):
        # Align with __hash__: identity is the (namespace, name) identifier.
        # The dataclass-generated default recurses through columns /
        # column_level_partial_addresses, which is needlessly expensive in
        # set/dict lookups (datasources land in QueryDatasource.source_map
        # sets alongside QueryDatasource).
        if type(other) is not BuildDatasource:
            return NotImplemented
        return self.identifier == other.identifier

    def __add__(self, other):
        if not other == self:
            raise ValueError(
                "Attempted to add two datasources that are not identical, this is not a valid operation"
            )
        return self

    @property
    def condition(self):
        return None

    @property
    def has_raw_columns(self) -> bool:
        """A raw() column renders its text verbatim, so it is only sound in
        this datasource's own scope: inlined into a consumer that joins
        another table, the text is unqualified (ambiguous when the other table
        shares the column name) and a literal reads as its value on the other
        table's rows too."""
        return any(isinstance(c.alias, RawColumnExpr) for c in self.columns)

    @property
    def can_be_inlined(self) -> bool:
        return not (
            isinstance(self.address, Address)
            and (
                self.address.is_query
                or self.address.is_file
                or self.address.is_table_function
            )
        )

    @property
    def identifier(self) -> str:
        if not self.namespace or self.namespace == DEFAULT_NAMESPACE:
            return self.name
        return f"{self.namespace}.{self.name}"

    @property
    def safe_identifier(self) -> str:
        return self.identifier.replace(".", "_")

    @property
    def concepts(self) -> list[BuildConcept]:
        return [c.concept for c in self.columns]

    @property
    def group_required(self):
        return False

    @property
    def output_concepts(self) -> list[BuildConcept]:
        return self.concepts

    @property
    def effective_grain(self) -> BuildGrain:
        key_outputs = {
            concept.address
            for concept in self.output_concepts
            if concept.purpose == Purpose.KEY
        }
        return self.grain + BuildGrain(components=key_outputs)

    @property
    def full_concepts(self) -> set[str]:
        return {
            c.concept.address
            for c in self.columns
            if Modifier.PARTIAL not in c.modifiers
        }

    @property
    def nullable_concepts(self) -> list[BuildConcept]:
        return [c.concept for c in self.columns if Modifier.NULLABLE in c.modifiers]

    @property
    def optional_concepts(self) -> list[BuildConcept]:
        return [c.concept for c in self.columns if c.optional]

    @property
    def hidden_concepts(self) -> list[BuildConcept]:
        return [c.concept for c in self.columns if Modifier.HIDDEN in c.modifiers]

    @property
    def partial_concepts(self) -> list[BuildConcept]:
        # Partiality is a fact about a BINDING, not the datasource: an address
        # also bound complete here (a second endpoint of a relation folded onto
        # it) is still fully providable — only addresses with NO complete
        # binding are partial for the source.
        full = self.full_concepts
        return [
            c.concept
            for c in self.columns
            if Modifier.PARTIAL in c.modifiers and c.concept.address not in full
        ]

    def aggregate_column_for(
        self, concept: BuildConcept
    ) -> BuildColumnAssignment | None:
        """The column binding the same rollable aggregate as `concept`, at
        whatever grain this table happens to hold it.

        This is the only tie between a summary table's `total_x` column and an
        agent-authored `sum(x) as whatever`: they share no address, and their
        canonical addresses differ because each bakes in its own by-grain (and
        differ again when the target grain is spelled as a property of the
        table's key — `carrier.name` over a `carrier.code` grain). Callers own
        the grain question; this is purely "same metric"."""
        signature = concept.rollup_signature
        if signature is None:
            return None
        for column in self.columns:
            if column.concept.rollup_signature == signature and self.holds_partial(
                column.concept
            ):
                return column
        return None

    def holds_partial(self, concept: BuildConcept) -> bool:
        """A column `by` keys the grain does not fall within holds that value
        once per row, repeated, not a partial a re-aggregation can sum
        (`SelectGrain.fixed_value_per_row_double_counts`)."""
        lineage = concept.lineage
        if not isinstance(lineage, BuildAggregateWrapper) or not lineage.by:
            return True
        by = {c.address for c in lineage.by} | {c.canonical_address for c in lineage.by}
        return self.grain.components <= by

    def filtered_column_for(
        self, concept: BuildConcept
    ) -> BuildColumnAssignment | None:
        """The column storing the unfiltered partial of `agg(x ? c)`."""
        filtered = concept.filtered_rollup
        if filtered is None:
            return None
        for column in self.columns:
            if column.concept.rollup_signature == filtered[0] and self.holds_partial(
                column.concept
            ):
                return column
        return None

    @property
    def bound_discriminators(self) -> frozenset[str]:
        """The columns its `complete where` reads that it binds."""
        if self.non_partial_for is None:
            return frozenset()
        bound = {c.concept.address for c in self.columns}
        return frozenset(
            c.address
            for c in self.non_partial_for.concept_arguments
            if c.address in bound
        )

    @property
    def row_determinants(self) -> frozenset[str]:
        """What each row's bindings are a function of, model-wide: the grain,
        plus a bound discriminator, since an arm is unique on its grain only
        among its own rows (`Stack.unbound_arm_repeats_grain`). A table with
        no grain identifies no row, so determines nothing."""
        grain = frozenset(self.grain.components)
        return grain | self.bound_discriminators if grain else grain

    def rollup_column_for(self, concept: BuildConcept) -> BuildColumnAssignment | None:
        """`aggregate_column_for`, restricted to tables this concept could be
        rolled up from — i.e. not ones strictly coarser than it, which hold
        no value that could be re-aggregated into the requested one.

        The comparison is against the aggregate's own `by` grain, not
        `concept.grain`: callers re-grain a concept onto the source they are
        asking about (`QueryDatasource.get_alias`), which would make every
        request look exact. Whether the render actually wraps the column in SUM
        is decided separately, by `CTE.rollup_concepts`. An arm that binds its
        discriminator outside its grain holds rows at both, constant in the
        discriminator: a partial at that grain, not a coarser value."""
        lineage = concept.lineage
        if not isinstance(lineage, BuildAggregateWrapper):
            return None
        by = {c.address for c in lineage.by}
        grain = set(self.grain.components)
        stacked = set(self.row_determinants)
        partial = self.aggregate_column_for(concept) or self.filtered_column_for(
            concept
        )
        if stacked != grain:
            return None if stacked < by else partial
        if grain.issubset(by):
            return None
        return partial

    @property
    def bound_spellings(self) -> set[str]:
        return {a for column in self.columns for a in column.concept.spellings}

    def partial_spellings(self, column: BuildColumnAssignment) -> frozenset[str]:
        """The addresses `column`'s column-level ``~`` was authored on, the
        only mark that licenses extension: a merge respells the column onto
        its target while the ``~`` stays recorded under the authored one."""
        return frozenset(
            {column.concept.address, column.origin_concept_address}
            & self.column_level_partial_addresses
        )

    @property
    def column_level_partial_concepts(self) -> list[BuildConcept]:
        """Columns with intrinsic (pre-stamp) PARTIAL — survive a covering UNION."""
        if not self.column_level_partial_addresses:
            return []
        return [
            c.concept
            for c in self.columns
            if c.concept.address in self.column_level_partial_addresses
        ]

    @property
    def pinned_partial_addresses(self) -> set[str]:
        """Column-level ``~`` that a satisfied ``complete where`` does NOT
        complete. A pin selects one arm of the partition a covering union
        would assemble, so the healing rule is the union's
        (``union_unhealed_partial_addresses``): ``~order_id`` partitioned on
        its own property ``order_date`` is complete under the pin; ``~order_id``
        on a returns arm partitioned on ``channel`` stays an extension license."""
        return union_unhealed_partial_addresses([self])

    def get_alias(
        self,
        concept: BuildConcept,
        use_raw_name: bool = True,
        force_alias: bool = False,
    ) -> str | RawColumnExpr | None | BuildFunction | BuildAggregateWrapper:
        # 2022-01-22
        # this logic needs to be refined.
        # if concept.lineage:
        # #     return None
        # Several columns can bind one address when a relation folded a second
        # endpoint onto it; the concept AS ITSELF renders from its native
        # (unsubstituted, non-partial) binding, never a folded endpoint's
        # column. Tiers: first native exact match > first exact/pseudonym
        # match > canonical-address match.
        native_match = None
        exact_match = None
        canonical_match = None
        for x in self.columns:
            is_exact = x.concept == concept or x.concept.equals_at_grain_of(concept)
            if is_exact or (
                concept.address in x.concept.pseudonyms
                or x.concept.address in concept.pseudonyms
            ):
                if exact_match is None:
                    exact_match = x
                if (
                    is_exact
                    and x.origin_address is None
                    and Modifier.PARTIAL not in x.modifiers
                ):
                    native_match = x
                    break
                continue
            if x.concept.canonical_address == concept.canonical_address:
                canonical_match = x
        match = native_match or exact_match or canonical_match
        if match is None:
            # Last tier: a finer-grain aggregate this scan will roll up, or the
            # unfiltered partial an `agg(x ? c)` at this grain reads per row.
            match = self.rollup_column_for(concept) or self.filtered_column_for(concept)
        if match is not None:
            if use_raw_name:
                return match.alias
            return concept.safe_address
        existing = [str(c.concept) for c in self.columns]
        raise ValueError(
            f"{LOGGER_PREFIX} Concept {concept} not found on {self.identifier}; have"
            f" {existing}."
        )

    @property
    def safe_location(self) -> str:
        if isinstance(self.address, Address):
            return self.address.location
        return self.address

    @property
    def output_lcl(self) -> LooseBuildConceptList:
        return LooseBuildConceptList(concepts=self.output_concepts)

    @property
    def is_union(self) -> bool:
        return False


def union_unhealed_partial_addresses(
    children: Iterable[BuildDatasource],
) -> set[str]:
    """Children's intrinsic (``~``) column-level partials that a covering union
    does NOT heal.

    A complete union across partial datasources promotes their table-level
    partiality to full — that is what the union is for. Explicit column-level
    ``~`` partials are subset-covering even within a child's own complete
    slice, so they carry over by default. Two cases DO get healed:

      1. The intrinsic concept itself is the union's discriminator. The
         siblings' ``complete where`` clauses partition that concept; the
         union covers its universe directly (e.g. enum union over
         ``~category`` with each branch ``complete where category = 'X'``).

      2. The discriminator is a property/key whose owner is the intrinsic
         concept — every value of the intrinsic concept has a determined
         discriminator value, so covering every discriminator value covers
         every intrinsic value (e.g. ``~order_id`` with branches partitioned
         on ``complete where order_date <= X`` / ``> X``).

    Intrinsic partials failing both checks survive — e.g. ``~order_id`` on
    returns tables: ``complete where channel = 'X'`` covers all channels but
    not all orders, so order_id stays partial through the union.
    """
    intrinsic: set[str] = set()
    discriminators: dict[str, BuildConcept] = {}
    for child in children:
        intrinsic |= child.column_level_partial_addresses
        intrinsic |= child.subset_merge_addresses
        if child.non_partial_for is not None:
            for c in child.non_partial_for.concept_arguments:
                discriminators[c.address] = c
    if not intrinsic or not discriminators:
        return intrinsic
    intrinsic -= set(discriminators)
    return {
        addr
        for addr in intrinsic
        if not any(d.keys and addr in d.keys for d in discriminators.values())
    }


def _complete_where_pins(datasource: BuildDatasource) -> dict[str, frozenset]:
    """The literals each column a datasource's `complete where` pins with a
    top-level `x = a` / `x in (...)` atom."""
    from trilogy.core.processing.condition_atoms import decompose_condition
    from trilogy.core.processing.condition_implication import _pinned_values

    if datasource.non_partial_for is None:
        return {}
    pins: dict[str, frozenset] = {}
    for atom in decompose_condition(datasource.non_partial_for.conditional):
        if (pinned := _pinned_values(atom)) is not None:
            pins[pinned[0]] = pinned[1]
    return pins


@dataclass(slots=True)
class BuildUnionDatasource:
    children: list[BuildDatasource]
    non_partial_for: BuildWhereClause | None = None

    def is_union(self) -> bool:
        return True

    @property
    def columns(self) -> list[BuildColumnAssignment]:
        # Only columns whose concept appears in every child can be safely
        # projected through the union — anything else would produce a NULL
        # branch and break the "common output" contract enum unions rely on.
        if not self.children:
            return []
        common = {c.concept.address for c in self.children[0].columns}
        for child in self.children[1:]:
            common &= {c.concept.address for c in child.columns}
        return [c for c in self.children[0].columns if c.concept.address in common]

    @property
    def grain(self) -> BuildGrain:
        """The arms' grain plus each arm's bound discriminator: an arm is
        unique on its grain only among its own rows, so a grain value can
        repeat across arms (`Stack.stacked_summary_sum_exact`)."""
        grain = reduce(lambda x, y: x.union(y.grain), self.children, BuildGrain())
        return grain.union(BuildGrain(components=set(self.bound_discriminators)))

    @property
    def bound_discriminators(self) -> frozenset[str]:
        """The columns the arms' `complete where` clauses read that every arm
        binds. Each base row has one value of each, so the arms partition the
        rows on them. One several arms all pin to the same value (`city = 'A'`
        on each source of one city) separates none of them, so it is no
        discriminator of the union; a stack of one arm keeps its own."""
        bound = {c.concept.address for c in self.columns}
        pins = [_complete_where_pins(child) for child in self.children]
        return frozenset(
            address
            for child in self.children
            for address in child.bound_discriminators
            if address in bound
            and (len(pins) == 1 or len({p.get(address) for p in pins}) > 1)
        )

    @property
    def column_level_partial_addresses(self) -> set[str]:
        return union_unhealed_partial_addresses(self.children)

    @property
    def column_level_partial_concepts(self) -> list[BuildConcept]:
        addrs = self.column_level_partial_addresses
        if not addrs:
            return []
        return [c.concept for c in self.columns if c.concept.address in addrs]

    @property
    def partial_concepts(self) -> list[BuildConcept]:
        return self.column_level_partial_concepts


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


def _rename_source(concept: Concept | None) -> str | None:
    lineage = concept.lineage if concept is not None else None
    if (
        isinstance(lineage, Function)
        and lineage.operator == FunctionType.ALIAS
        and len(lineage.concept_arguments) == 1
    ):
        return lineage.concept_arguments[0].address
    return None


def get_canonical_pseudonyms(environment: Environment) -> dict[str, set[str]]:
    roots: dict[str, set[str]] = defaultdict(set)
    for k, v in environment.concepts.items():
        roots[v.address].add(k)
        for x in v.pseudonyms:
            roots[v.address].add(x)
    for k, v in environment.alias_origin_lookup.items():
        lookup = environment.concepts[k].address
        roots[lookup].add(v.address)
        for x2 in v.pseudonyms:
            roots[lookup].add(x2)
    return roots


def requires_concept_nesting(
    expr,
) -> AggregateWrapper | WindowItem | FilterItem | Function | None:
    if isinstance(expr, (AggregateWrapper, WindowItem, FilterItem)):
        return expr
    if isinstance(expr, Function) and expr.operator in (
        FunctionType.GROUP,
        FunctionType.PARENTHETICAL,
    ):
        # group by requires nesting
        return expr
    return None


FOLDED_SCALARS = (str, int, float, Decimal, date, datetime, MagicConstants)


def _bare_constant(expr: Any) -> Any:
    """A folded CASE branch as its bare value: a typed literal (`'..'::date`)
    builds to a CONSTANT, which would bind as a parameter the author concept
    (still a CASE) cannot hydrate."""
    if (
        isinstance(expr, BuildFunction)
        and expr.operator == FunctionType.CONSTANT
        and len(expr.arguments) == 1
        and isinstance(expr.arguments[0], FOLDED_SCALARS)
        and not isinstance(expr.arguments[0], bool)
    ):
        return expr.arguments[0]
    return expr


_LITERAL_COMPARISONS: list[tuple[ComparisonOperator, Callable[[Any, Any], bool]]] = [
    (ComparisonOperator.EQ, lambda a, b: a == b),
    (ComparisonOperator.NE, lambda a, b: a != b),
    (ComparisonOperator.LT, lambda a, b: a < b),
    (ComparisonOperator.LTE, lambda a, b: a <= b),
    (ComparisonOperator.GT, lambda a, b: a > b),
    (ComparisonOperator.GTE, lambda a, b: a >= b),
]


def _fold_literal_comparison(
    left: Any, operator: ComparisonOperator, right: Any
) -> bool | None:
    """Two literals compared at build time, as the engine compares them: a
    NULL operand makes `=` and the orders UNKNOWN, which is left to the engine
    (formal/Trilogy/Casts.lean, `fold_null_unknown`); None when not folded."""
    if operator == ComparisonOperator.IS:
        return left is right
    if operator == ComparisonOperator.IS_NOT:
        return left is not right
    compare = next((f for op, f in _LITERAL_COMPARISONS if op == operator), None)
    if compare is None or left is None or right is None:
        return None
    try:
        return compare(left, right)
    except TypeError:
        return None


def is_constant(x):
    return isinstance(
        x, (str, int, float, bool, MagicConstants, BuildParamaterizedConceptReference)
    )


def materialize_constant(x):
    if isinstance(x, BuildParamaterizedConceptReference):
        return x.value
    elif x == MagicConstants.NULL:
        return None
    return x


def scope_tagged_joins(
    joins: list[tuple[str, str, JoinType]],
    environment: Environment,
) -> list[tuple[tuple[str, str, JoinType], EdgeScope]]:
    """Tag each build-scoped join tuple with its declaration scope: a tuple
    persisted on the environment is a global `merge`, anything else arrived
    from a statement. The tuple alone decides what it declares; the scope
    says where (a global edge lives in every statement)."""
    global_merges = set(environment.merges)
    return [
        (
            join,
            EdgeScope.GLOBAL if join in global_merges else EdgeScope.STATEMENT,
        )
        for join in joins
    ]


def _is_cross_row_instantiation(arg: Any) -> bool:
    """True when the virtual concept minted for ``arg`` computes across the
    visible row set (aggregate/window/group-to), so its value differs by scope
    and must not share an address across the WHERE/select factories. Scalar
    functions and filter items are row-invariant — shared addresses are fine."""
    if isinstance(arg, FunctionCallWrapper):
        return _is_cross_row_instantiation(arg.content)
    if isinstance(arg, (AggregateWrapper, NumberingWindowItem, NavigationWindowItem)):
        return True
    return isinstance(arg, Function) and arg.operator == FunctionType.GROUP


@dataclass
class EnvUnit:
    """One top-level step of `Factory._build_environment`, with the
    `local_concepts` names its build READ (footprint) and WROTE. The footprint
    is the exact overlay-sensitivity set: under a fixed (environment,
    scoped-join set), a unit's result can differ between materializations only
    through a `local_concepts` lookup — address lookups in `__build_concept`,
    minted-name lookups in `instantiate_concept` — so a unit whose footprint
    misses every changed name reproduces the baseline result."""

    section: str
    key: str
    author_ref: Any
    canonical_addr: str | None
    footprint: frozenset[str]
    written: tuple[str, ...]


@dataclass
class EnvBaseline:
    """A context-free (no select overlay) environment materialization plus the
    per-unit footprints needed to replay only what an overlay changes. Scoped
    to one resolution's `BuildCaches` under one scoped-join set — never reused
    across environments or join sets."""

    environment: Any
    end_locals: dict[str, BuildConcept]
    units: list[EnvUnit]
    # (section, key) of every unit built, so `build_environment_extend` can
    # append the units an author environment gained since.
    unit_keys: set[tuple[str, str]] = field(default_factory=set)
    # `len(base.concepts.data)` when last recorded/extended: the cheap
    # "anything new?" test for `Environment.ensure_baseline`.
    concept_count: int = 0


def rebase_locals(donor: EnvBaseline, dirty: set[str]) -> dict[str, BuildConcept]:
    """The donor's builds a rebase onto `dirty` keeps: everything but the
    dirty names and what only dirty units wrote. A minted name is spelled
    from the addresses it reads, so one written under a rebound concept
    keeps its name and loses its meaning; a unit that is kept and reads it
    reads none of the dirty names, so its copy is still right."""
    kept: set[str] = set()
    written: set[str] = set()
    for unit in donor.units:
        if unit.key in dirty:
            written.update(unit.written)
        else:
            kept.update(unit.footprint)
            kept.add(unit.key)
    purged = dirty | (written - kept)
    return {
        name: built for name, built in donor.end_locals.items() if name not in purged
    }


class JoinScope:
    """Everything a Factory derives from its scoped-join set: the declared
    domain graph, the substitution / identity registries and the pseudonym map
    augmented with the join groups' mutual links. A pure function of
    (environment, scoped_joins, pseudonym_map), so a materialization builds it
    once and every sub-factory under the same join set (one per datasource,
    hundreds of them) adopts it instead of re-deriving it. The endpoint
    identity validation runs here, once per scope."""

    def __init__(
        self,
        environment: Environment,
        scoped_joins: list[tuple[str, str, JoinType]] | None,
        pseudonym_map: dict[str, set[str]] | None,
    ):
        self.scoped_joins: list[tuple[str, str, JoinType]] = scoped_joins or []
        # The declared-edge domain graph for this build: every scoped join is
        # a domain DECLARATION (subset / equal / incomparable) and the legacy
        # registries below are graph queries (docs/domain_graph_design.md).
        self.domain_graph = DomainGraph.from_scoped_joins(
            scope_tagged_joins(self.scoped_joins, environment)
        )
        self.scoped_merge_map = dict(self.domain_graph.canonical_map())
        # what a build's grain normalization reads; keys caches shared across
        # join sets
        self.merge_token = frozenset(self.scoped_merge_map.items())
        self.scoped_partial_sources = self.domain_graph.subset_sources()
        # A global `merge` IS a scoped join persisted on the environment (EQUAL
        # / FULL union / LEFT subset). It resolves identically to the equivalent
        # query-scoped join; the only difference is scope (merges are re-injected
        # at sub-build boundaries, query joins are not).
        full_join_sources = {
            source
            for source, target, join_type in self.scoped_joins
            if join_type in SYMMETRIC_JOIN_TYPES
        }
        self.scoped_merge_sources_by_target: dict[str, set[str]] = defaultdict(set)
        for source, target in self.scoped_merge_map.items():
            self.scoped_merge_sources_by_target[target].add(source)
        # FULL-join canonical keys (graph EQUAL/∦ endpoints) and LEFT anchor keys
        # (declared-subset anchors) are no longer materialized here — join
        # resolution queries them from BuildEnvironment.domain_graph directly
        # (outer_relation_keys / left_anchor_keys).
        self._validate_scoped_join_endpoint_identity(environment)

        def _is_binding_keyed(addr: str) -> bool:
            c = environment.concepts.get(addr)
            return c is None or c.derivation in (Derivation.ROOT, Derivation.ROWSET)

        def _is_rowset_keyed(addr: str) -> bool:
            c = environment.concepts.get(addr)
            return c is not None and c.derivation == Derivation.ROWSET

        def _is_derived_keyed(addr: str) -> bool:
            c = environment.concepts.get(addr)
            return c is not None and c.derivation == Derivation.BASIC

        # A FULL relation is symmetric, so the rowset-outer identity handling
        # must engage whichever side the rowset key was authored on — keying on
        # the source alone let `full join <derived expr> = <rowset key>` fall
        # through to the substitution path, which destroys the derived key's
        # column (the rowset key becomes the group canonical and the derived
        # side has no binding for it). LEFT stays source-keyed: its operand
        # order is directional by definition. A COALESCING (∦ — query
        # `full`/`union` join) pair whose endpoints are BOTH derived
        # expressions (`cast(a.k) = cast(b.k)`, q97) has the same problem with
        # no rowset key to catch it: substituting one virt key onto the other
        # destroys its side's compute expression, and with only one distinct
        # group member left the exposure machinery disengages — sourcing the
        # surviving key then re-enters its own rowset (infinite recursion).
        # Both endpoints keep identity; each side materializes its own key
        # column and the merge coalesces them. Gated to ∦ declarations: an
        # EQUAL (global `merge`) pair of derived concepts declares identical
        # domains, where substitution is the correct single-column plan.
        coalescing_endpoints = self.domain_graph.coalescing_relation_members()

        def _rowset_outer_pair(s: str, t: str, jt: JoinType) -> bool:
            if jt is JoinType.LEFT_OUTER:
                # Either side: a rowset ANCHOR (source) cannot be substituted
                # onto, and a rowset SUBSET side (target) must not be
                # substituted AWAY — collapsing it onto a ROOT anchor makes
                # every authored reference (a projection, a null-test) read
                # the anchor's full population and lets the rowset body (and
                # its WHERE) prune out of the plan entirely (TPC-DS q35
                # `subset join <rowset> = <root key>`). A DERIVED anchor
                # (`nb.w = ta.w + 52`) keeps the substitution path: the
                # derived-key machinery materializes the expression on its own
                # side and needs the rowset member collapsed onto the anonymous
                # canonical to pair the composite legs.
                return _is_rowset_keyed(s) or (
                    _is_rowset_keyed(t) and not _is_derived_keyed(s)
                )
            if jt in SYMMETRIC_JOIN_TYPES:
                return (
                    _is_rowset_keyed(s)
                    or _is_rowset_keyed(t)
                    or (
                        s in coalescing_endpoints
                        and t in coalescing_endpoints
                        and _is_derived_keyed(s)
                        and _is_derived_keyed(t)
                    )
                )
            return False

        self.scoped_rowset_outer_sources: set[str] = {
            s for s, t, jt in self.scoped_joins if _rowset_outer_pair(s, t, jt)
        }
        self.scoped_rowset_outer_targets: set[str] = {
            t for s, t, jt in self.scoped_joins if _rowset_outer_pair(s, t, jt)
        }
        self.scoped_key_merge_map = {
            source: target
            for source, target in self.scoped_merge_map.items()
            if source not in full_join_sources
            and source not in self.scoped_rowset_outer_targets
        }
        self.scoped_merge_sources: set[str] = set()
        # OUTER-join keys with a datasource/rowset binding (ROOT/ROWSET) keep
        # their own identity + a pseudonym back to the canonical key so both
        # joined subgraphs stay sourceable; the merge node coalesces the physical
        # key columns. Their partiality is carried by that binding / the rowset
        # machinery, NOT scoped_partial_derived, so they are tracked here and
        # subtracted from it below. (A *derived* key has no binding to carry
        # partiality, so it stays in scoped_partial_derived and out of this set.)
        self.scoped_outer_identity_sources: set[str] = set()
        scoped_pseudonym_sources: set[str] = set()
        # EVERY collapsed-away endpoint of a FULL/LEFT relation (any endpoint the
        # union-find mapped to a canonical other than itself — a LEFT's target, a
        # FULL's source, or either endpoint displaced by a chained relation) keeps
        # its own identity plus a mutual pseudonym to its canonical, so the
        # relation stays sourceable from both sides even when one side has no
        # independent source (e.g. `merge derived_metric into unbound_property`,
        # where the canonical is only reachable through the source's derivation).
        for s, t, jt in self.scoped_joins:
            if jt != JoinType.LEFT_OUTER and jt not in SYMMETRIC_JOIN_TYPES:
                continue
            for addr in (s, t):
                if addr not in self.scoped_merge_map:
                    continue
                self.scoped_merge_sources.add(addr)
                scoped_pseudonym_sources.add(addr)
                if _is_binding_keyed(addr):
                    self.scoped_outer_identity_sources.add(addr)
        self.pseudonym_map = pseudonym_map or get_canonical_pseudonyms(environment)
        if self.scoped_merge_map:
            # A scoped join collapses source->target like a global `merge`, but
            # unlike `merge_concept` it never linked the source back onto the
            # target as a pseudonym. Without that link discovery only knows the
            # target's own lineage, so a *derived* join key (rowset output, basic
            # transform, union, ...) becomes unsourceable from the source side and
            # the query dead-ends. Mirror `merge_concept`: make source and target
            # mutual pseudonyms so the merged concept can be sourced via either
            # side's derivation, exactly as the global-merge path resolves it.
            # Sub-factories inherit the already-augmented map, so skip the copy
            # when the links are present.
            # The links are the EQUIVALENCE CLASS of the group, not a star
            # around the canonical: a chained relation (`a = b = c`) puts two
            # non-canonical members one hop apart only THROUGH the canonical,
            # and resolution walks pseudonym edges within the scope of a single
            # side — where the canonical (a different side's column) is absent,
            # so the members are unreachable from each other. Close the group.
            # A group whose every declared relation has the canonical as an
            # endpoint is a pure star (N `merge x_i into k` declarations onto
            # one key): no member relates to another except through the
            # canonical, so the star IS its closure and the N^2 pairs a closed
            # class would mint (and every graph edge / equivalence scan over
            # them) are pure waste that grows quadratically with N.
            groups: dict[str, set[str]] = defaultdict(set)
            for source in scoped_pseudonym_sources:
                canonical_addr = self.scoped_merge_map[source]
                groups[canonical_addr].update((source, canonical_addr))
                # a bare rename (`auto a <- b`) merged into a key names what
                # it renames: a scan storing `b` stores the key
                renamed = _rename_source(environment.concepts.get(source))
                if renamed is not None:
                    groups[canonical_addr].add(renamed)
            chained: set[str] = set()
            for s, t, _ in self.scoped_joins:
                root = self.scoped_merge_map.get(s, self.scoped_merge_map.get(t))
                if root is not None and root not in (s, t):
                    chained.add(root)
            pending: list[tuple[str, str]] = []
            for canonical_addr, members in groups.items():
                if canonical_addr in chained:
                    pairs = [
                        (a, b)
                        for a in sorted(members)
                        for b in sorted(members)
                        if a != b
                    ]
                else:
                    pairs = [
                        pair
                        for a in sorted(members)
                        if a != canonical_addr
                        for pair in ((a, canonical_addr), (canonical_addr, a))
                    ]
                pending.extend(
                    (a, b) for a, b in pairs if b not in self.pseudonym_map.get(a, ())
                )
            if pending:
                augmented = {k: set(v) for k, v in self.pseudonym_map.items()}
                for source_addr, target_addr in pending:
                    augmented.setdefault(target_addr, set()).add(source_addr)
                    augmented.setdefault(source_addr, set()).add(target_addr)
                self.pseudonym_map = augmented

    @classmethod
    def matching(
        cls,
        existing: JoinScope | None,
        environment: Environment,
        scoped_joins: list[tuple[str, str, JoinType]] | None,
        pseudonym_map: dict[str, set[str]] | None,
    ) -> JoinScope:
        """`existing` when it was derived from this exact join set, else a
        fresh scope. A sub-factory almost always passes its parent's list
        object straight through, so the identity test carries the hot case."""
        if existing is not None and (
            existing.scoped_joins is scoped_joins
            or existing.scoped_joins == (scoped_joins or [])
        ):
            return existing
        return cls(environment, scoped_joins, pseudonym_map)

    def _validate_scoped_join_endpoint_identity(self, environment: Environment) -> None:
        """Reject a FULL/UNION relation between two ROOT keys bound only in the
        same table(s): the unified key is a coalesce ACROSS the two endpoints'
        populations, which a single scan cannot represent — the plan silently
        renders one endpoint's own column as the unified axis instead (wrong
        whenever either domain has values the other lacks). No two-instance
        plan exists yet (docs/domain_graph_design.md, endpoint-identity seam);
        fail clean and point at the working idiom. LEFT/SUBSET relations
        resolve fine one-table: the anchor column IS the unified axis. Endpoints
        with a binding OUTSIDE the shared tables can still resolve and pass."""
        pairs = [(s, t) for s, t, jt in self.scoped_joins if jt in SYMMETRIC_JOIN_TYPES]
        if not pairs:
            return
        binding_map: dict[str, set[str]] | None = None
        for source, target in pairs:
            source_concept = environment.concepts.get(source)
            target_concept = environment.concepts.get(target)
            if source_concept is None or target_concept is None:
                continue
            if not (
                source_concept.derivation is Derivation.ROOT
                and target_concept.derivation is Derivation.ROOT
            ):
                continue
            if binding_map is None:
                binding_map = defaultdict(set)
                for datasource in environment.datasources.values():
                    if datasource.status != DatasourceState.PUBLISHED:
                        continue
                    for column in datasource.columns:
                        binding_map[column.concept.address].add(datasource.identifier)
            source_bindings = binding_map.get(source, set())
            target_bindings = binding_map.get(target, set())
            if source_bindings and source_bindings == target_bindings:
                shared = ", ".join(sorted(source_bindings))
                raise InvalidSyntaxException(
                    f"Cannot union '{source}' with '{target}': both keys are bound "
                    f"only in the same datasource(s) ({shared}), and the unified "
                    "key must coalesce across two separate reads of it. Import the "
                    "model twice under different namespaces and relate the two "
                    "imports' keys instead (e.g. `import emp as e1; import emp as "
                    "e2; ... join e1.key = e2.other_key`)."
                )


def _constant_value(value: Any) -> Any:
    """The literal a `const` concept is bound to, else `value` itself."""
    if isinstance(value, BuildParamaterizedConceptReference):
        value = value.concept
    while (
        isinstance(value, BuildConcept)
        and value.derivation == Derivation.CONSTANT
        and isinstance(value.lineage, BuildFunction)
        and value.lineage.operator == FunctionType.CONSTANT
        and len(value.lineage.arguments) == 1
    ):
        value = value.lineage.arguments[0]
    return value


MultiSelectBuildCache = dict[
    tuple[type, tuple[str, ...], tuple[tuple[str, str, JoinType], ...]],
    tuple[MultiSelectLineage, BuildMultiSelectLineage],
]


class Factory:

    def __init__(
        self,
        environment: Environment,
        local_concepts: dict[str, BuildConcept] | None = None,
        grain: Grain | None = None,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: (
            dict[int, tuple[WhereClause, BuildWhereClause]] | None
        ) = None,
        canonical_build_cache: dict[tuple[str, frozenset], BuildConcept] | None = None,
        datasource_build_cache: dict[str, BuildDatasource] | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        aggregate_grain: Grain | None = None,
        select_grouping: AggregateGrouping | None = None,
        virtual_scope_salt: str | None = None,
        join_scope: JoinScope | None = None,
        select_anchors: dict[str, frozenset[str]] | None = None,
        select_where: WhereClause | None = None,
        multi_select_build_cache: MultiSelectBuildCache | None = None,
    ):
        self.grain = grain or Grain()
        # Each output of the select this factory builds -> its row keys. A
        # NULL-absorbing expression resolves against them as a bare aggregate
        # resolves against the select grain (`grain_pin`). None outside a
        # select's projection and WHERE (a datasource's columns, a ROLLUP).
        self.select_anchors = select_anchors
        # the select's WHERE: a `complete where` it implies holds the whole
        # domain the pins are reasoned over (`statement_graph`)
        self.select_where = select_where
        self._pin_graph: tuple[DomainGraph, DomainGraph] | None = None
        # building a pin's own expression: it is evaluated on the select's row
        # already, so nothing inline in it is pinned again
        self._in_grain_pin = False
        self._pin_memo: dict[str, frozenset[str]] = {}
        # building an aggregate's input under its own `by` (see
        # `_build_aggregate_input`): a named absorbing read is inlined so it
        # pins to that `by`, never picking up the select's pin of its address
        self._by_scoped = False
        # Suffix for virtual concepts minted for CROSS-ROW expressions
        # (aggregates/windows/group-to). The WHERE-clause factory sets this so
        # an anonymous aggregate nested in a WHERE expression gets a DIFFERENT
        # address than the identical expression nested in a select output —
        # the two roles have different scopes (population gate vs
        # WHERE-filtered projection) and one address can only carry one value.
        # Row-invariant virtuals (scalar functions, filter items) stay
        # unsalted: sharing them is correct and desirable.
        self.virtual_scope_salt = virtual_scope_salt
        # Grain at which a bare (no explicit `by`) aggregate resolves, when it
        # differs from `self.grain`. Used by the WHERE-clause factory: WHERE runs
        # at row grain (`self.grain = Grain()`) for plain predicates, but an
        # aggregate condition must co-grain to the SELECT grain (like HAVING)
        # rather than collapsing to a global scalar. None => use `self.grain`.
        self.aggregate_grain = aggregate_grain
        # SELECT-level `by rollup/cube/grouping sets` spec of the select whose
        # projection scope this factory builds. Applied to every un-pinned
        # aggregate at materialization — the select-scoped moment — so shared
        # authoring definitions never carry (or leak) the spec.
        self.select_grouping = select_grouping
        self.environment = environment
        # Build-scoped joins (query JOIN clauses plus environment MERGE
        # statements — the same relation declared at different scopes, resolved
        # identically) relate two key concepts. TWO mechanisms do this, split by
        # JOIN SEMANTICS (not by key kind — a root-keyed FULL still needs
        # coalesce):
        #
        #   * SUBSTITUTION (scoped_merge_map -> `_build_concept` swap): the
        #     source address is replaced by its canonical target everywhere
        #     (refs, grain components, datasource column bindings). Correct ONLY
        #     when the key equality holds on EVERY output row, so one logical key
        #     can render from one physical column: the FULL canonical-key
        #     registry and dependent-grain collapse.
        #
        #   * IDENTITY + pseudonym + coalesce (scoped_merge_sources +
        #     scoped_outer_identity_sources, coalesced at the merge node): the
        #     collapsed-away key keeps its OWN address and a pseudonym back to the
        #     canonical, and the merge node coalesces the distinct physical
        #     columns. Required when the correspondence MAY be ABSENT on some
        #     rows (LEFT / FULL across distinct columns), where the output key is
        #     a row-by-row `coalesce` of both columns and substitution — having
        #     destroyed one column — could not represent it.
        #
        # ROOT OUTER keys stay on the identity path end-to-end: a
        # binding-keyed OUTER source (scoped_outer_identity_sources, below)
        # keeps its own binding instead of substituting to the canonical, so
        # the FULL coalesce spans both members regardless of which side is
        # projected (pinned in tests/test_scoped_join_permutations.py).
        # scoped_partial_sources marks the LEFT-join side whose datasource
        # binding must be partial.
        # Read-only facade over the shared scope: the registries below are the
        # scope's, aliased here because every build path already spells them
        # `self.<name>`.
        join_scope = JoinScope.matching(
            join_scope, environment, scoped_joins, pseudonym_map
        )
        self.join_scope = join_scope
        self.scoped_joins = join_scope.scoped_joins
        self.domain_graph = join_scope.domain_graph
        self.scoped_merge_map = join_scope.scoped_merge_map
        self._merge_token = join_scope.merge_token
        self.scoped_partial_sources = join_scope.scoped_partial_sources
        self.scoped_merge_sources_by_target = join_scope.scoped_merge_sources_by_target
        self.scoped_rowset_outer_sources = join_scope.scoped_rowset_outer_sources
        self.scoped_rowset_outer_targets = join_scope.scoped_rowset_outer_targets
        self.scoped_key_merge_map = join_scope.scoped_key_merge_map
        self.scoped_merge_sources = join_scope.scoped_merge_sources
        self.scoped_outer_identity_sources = join_scope.scoped_outer_identity_sources
        self.pseudonym_map = join_scope.pseudonym_map
        self._source_identity_addresses: set[str] = set()
        self.local_concepts: dict[str, BuildConcept] = (
            {} if local_concepts is None else local_concepts
        )
        # the statement's own concepts, before any side-effect build joins them
        self._statement_locals = frozenset(self.local_concepts)
        self.local_non_build_concepts: dict[str, Concept] = {}
        # Environment-materialization footprint recording (see EnvBaseline):
        # while set, every `local_concepts` lookup name is added to
        # `_env_footprint` and every write name to `_env_writes`.
        self._env_footprint: set[str] | None = None
        self._env_writes: set[str] | None = None
        # Private: its key (address, canonical name, grain) omits the build
        # context (scoped joins, anchors, scope salt), so sharing it across
        # factories hands one context's concepts to another.
        self.build_cache: dict[str, BuildConcept] = {}
        # Cross-factory cache of built grain wheres keyed on id(where_clause),
        # valued (where_clause, BuildWhereClause); see `_build_grain`. Same
        # lifecycle as the other caches — propagated to sub-factories.
        self.grain_build_cache: dict[int, tuple[WhereClause, BuildWhereClause]] = (
            {} if grain_build_cache is None else grain_build_cache
        )
        # Cache of BuildConcepts for "grain-stable" base concepts (no lineage
        # + explicit grain). Their BuildConcept is determined entirely by the
        # source Concept + env state and so is identical across every factory
        # in the call tree, regardless of the factory's grain context. Keyed
        # by (base.address, merge token): the grain normalizes through the
        # scoped merges. Lifetime is one get_query_node call — created by
        # the caller and threaded through.
        self.canonical_build_cache: dict[tuple[str, frozenset], BuildConcept] = (
            {} if canonical_build_cache is None else canonical_build_cache
        )
        # Cache of fully-built BuildDatasources. A datasource builds with its
        # own fixed grain and an empty local-concept scope, so the result is a
        # pure function of (Datasource, environment) — safe to reuse across
        # every sub-select in a resolution.
        self.datasource_build_cache: dict[str, BuildDatasource] = (
            {} if datasource_build_cache is None else datasource_build_cache
        )
        # Cross-factory cache of built multi-select lineages; see
        # `_build_multi_select_lineage`. Same lifecycle as the caches above.
        self.multi_select_build_cache: MultiSelectBuildCache = (
            {} if multi_select_build_cache is None else multi_select_build_cache
        )
        # Per-grain column-build scopes shared by the datasources this factory
        # builds (see `_datasource_local_scope`).
        self._datasource_scopes: dict[tuple, dict[str, BuildConcept]] = {}
        # One scope factory per rowset whose columns this factory builds; the
        # entry holds the rowset alive, so its id cannot be reused.
        self._rowset_factories: dict[int, tuple[RowsetLineage, Factory]] = {}
        self.build_grain = self.build(self.grain) if self.grain else None
        # Addresses currently mid-build, in dependency order. Used to expand a
        # self-referential metric out of an abstract aggregate's resolution
        # grain (see `_abstract_resolution_grain`).
        self._building: list[str] = []
        self._stored_averages: set[tuple[str, ...]] | None = None

    def _stored_average_of_parts(self, base: Concept) -> Concept:
        """An `avg` some datasource stores the `sum` and `count` of, as their
        quotient, so the planner answers it from the stored parts."""
        lineage = base.lineage
        if not (
            isinstance(lineage, AggregateWrapper)
            and lineage.function.operator == FunctionType.AVG
        ):
            return base
        from trilogy.core.average_parts import (
            average_of_parts,
            is_stored_average,
            stored_average_arguments,
        )
        from trilogy.parsing.common import arbitrary_to_concept

        if self._stored_averages is None:
            self._stored_averages = stored_average_arguments(self.environment)
        if not is_stored_average(lineage, self._stored_averages):
            return base
        return arbitrary_to_concept(
            average_of_parts(lineage, self.environment),
            environment=self.environment,
            namespace=base.namespace,
            name=base.name,
            metadata=base.metadata,
        )

    def _build_keys(self, keys: set[str] | None) -> set[str] | None:
        if keys is None:
            return None
        if not self.scoped_key_merge_map:
            return keys
        return {self.scoped_key_merge_map.get(key, key) for key in keys}

    def instantiate_concept(
        self,
        arg: (
            AggregateWrapper
            | FunctionCallWrapper
            | WindowItem
            | FilterItem
            | Function
            | ListWrapper
            | MapWrapper
            | float
            | str
            | date
        ),
    ) -> tuple[Concept, BuildConcept]:
        from trilogy.parsing.common import arbitrary_to_concept, generate_concept_name

        name = generate_concept_name(arg)
        salted = bool(self.virtual_scope_salt) and _is_cross_row_instantiation(arg)
        if salted:
            name = f"{name}_{self.virtual_scope_salt}"
        if self._env_footprint is not None:
            self._env_footprint.add(name)
        if name in self.local_concepts and name in self.local_non_build_concepts:
            # if we already have this concept, return it
            return self.local_non_build_concepts[name], self.local_concepts[name]
        new = arbitrary_to_concept(
            arg,
            environment=self.environment,
            name=name if salted else None,
        )
        built = self._build_concept(new)
        self.local_concepts[name] = built
        if self._env_writes is not None:
            self._env_writes.add(name)
        self.local_non_build_concepts[name] = new
        return new, built

    # Resolved build implementations keyed by input type. singledispatchmethod
    # is too heavy for a method called hundreds of thousands of times per parse:
    # its __get__ rebuilds a wrapper (via update_wrapper) on every access, and
    # dispatch() does a weakref-cache lookup. We keep singledispatch only for
    # registration/MRO resolution and cache the result on first sight.
    _build_impl_cache: ClassVar[dict[type, Any]] = {}

    def build(self, base):
        impl = Factory._build_impl_cache.get(base.__class__)
        if impl is None:
            impl = Factory.__dict__["_build_dispatch"].dispatcher.dispatch(
                base.__class__
            )
            Factory._build_impl_cache[base.__class__] = impl
        return impl(self, base)

    @singledispatchmethod
    def _build_dispatch(self, base):
        raise NotImplementedError(f"Cannot build {type(base)}")

    @_build_dispatch.register
    def _(
        self,
        base: (
            # int is NOT redundant with float here: singledispatch reads this
            # union at runtime to register the int handler (bool via subclass).
            # Collapsing `int | float` to `float` is a type-checker-only
            # equivalence; it drops `int` from the registry and every
            # int/bool literal raises `Cannot build <class 'int'>`.
            int
            | str
            | float
            | Decimal
            | list
            | date
            | TupleWrapper
            | ListWrapper
            | MagicConstants
            | MapWrapper
            | DataType
            | DatePart
            | NumericType
        ),
    ) -> (
        int
        | str
        | float
        | Decimal
        | list
        | date
        | TupleWrapper
        | ListWrapper
        | MagicConstants
        | MapWrapper
        | DataType
        | DatePart
        | NumericType
    ):
        return self._build_primitive(base)

    def _build_primitive(self, base):
        if isinstance(base, MapWrapper):
            return MapWrapper(
                {k: self.build(v) for k, v in base.items()},
                key_type=base.key_type,
                value_type=base.value_type,
            )
        if isinstance(base, ListWrapper):
            return ListWrapper([self.build(v) for v in base], type=base.type)
        return base

    @_build_dispatch.register
    def _(self, base: None) -> None:
        return base

    @_build_dispatch.register
    def _(self, base: Function) -> Any:
        return self._build_function(base)

    def _build_function(self, base: Function) -> Any:
        raw_args: list[Concept | FuncArgs] = []
        for arg in base.arguments:
            if self._by_scoped and isinstance(arg, ConceptRef):
                inlined = inline_basic(arg, self.environment)
                if inlined is not arg and self._pins_inline_tree(inlined):
                    arg = inlined
            # to do proper discovery, we need to inject virtual intermediate concepts
            # we don't use requires_concept_nesting here by design; a nested
            # `group(x) by k` is a concept keyed on `k`, not a read of `x`
            if (
                isinstance(arg, (AggregateWrapper, FilterItem, WindowItem))
                or (isinstance(arg, Function) and arg.operator == FunctionType.GROUP)
                or (base.operator != FunctionType.GRAIN_PIN and self._pins_inline(arg))
            ):
                narg, _ = self.instantiate_concept(arg)
                raw_args.append(narg)
            else:
                raw_args.append(arg)
        if base.operator == FunctionType.GROUP:
            group_base = raw_args[0]
            final_args: list[Concept | ConceptRef] = []
            if (
                isinstance(group_base, ConceptRef)
                and group_base.address in self.environment.concepts
                and not isinstance(
                    self.environment.concepts[group_base.address], UndefinedConcept
                )
            ):
                group_base = self.environment.concepts[group_base.address]
            if (
                isinstance(group_base, Concept)
                and isinstance(group_base.lineage, AggregateWrapper)
                and not group_base.lineage.by
            ):
                arguments = raw_args[1:]
                for x in arguments:
                    if isinstance(x, (ConceptRef, Concept)):
                        final_args.append(x)
                    else:
                        # constants, etc, can be ignored for group
                        continue
                _, rval = self.instantiate_concept(
                    AggregateWrapper(
                        function=group_base.lineage.function,
                        by=final_args,
                    )
                )

                return BuildFunction(
                    operator=base.operator,
                    arguments=[
                        rval,
                        *[self.handle_constant(self.build(c)) for c in raw_args[1:]],
                    ],
                    output_data_type=base.output_datatype,
                    output_purpose=base.output_purpose,
                    valid_inputs=base.valid_inputs,
                    arg_count=base.arg_count,
                )

        if base.operator == FunctionType.GRAIN_PIN:
            saved, self._in_grain_pin = self._in_grain_pin, True
            try:
                pin_args = [self.handle_constant(self.build(c)) for c in raw_args]
            finally:
                self._in_grain_pin = saved
            return BuildFunction(
                operator=base.operator,
                arguments=pin_args,
                output_data_type=base.output_datatype,
                output_purpose=base.output_purpose,
                valid_inputs=base.valid_inputs,
                arg_count=base.arg_count,
            )
        farguments: list[Any] = [self.handle_constant(self.build(c)) for c in raw_args]
        if base.operator == FunctionType.CASE:
            case_args: list[Any] = []
            for arg in farguments:
                if isinstance(arg, BuildCaseWhen):
                    if arg.comparison is True:
                        return _bare_constant(arg.expr)
                    if arg.comparison is False:
                        continue
                case_args.append(arg)
            if len(case_args) == 1 and isinstance(case_args[0], BuildCaseElse):
                return _bare_constant(case_args[0].expr)
            if not case_args:
                # every WHEN folded false and there is no ELSE
                return MagicConstants.NULL
            farguments = case_args

        new = BuildFunction(
            operator=base.operator,
            arguments=farguments,
            output_data_type=base.output_datatype,
            output_purpose=base.output_purpose,
            valid_inputs=base.valid_inputs,
            arg_count=base.arg_count,
        )
        return new

    @_build_dispatch.register
    def _(self, base: ConceptRef) -> BuildConcept:
        return self._build_concept_ref(base)

    def _build_concept_ref(self, base: ConceptRef) -> BuildConcept:
        if base.address in self.local_concepts:
            full = self.local_concepts[base.address]
            if isinstance(full, BuildConcept):
                return full
        if base.address in self.environment.concepts:
            raw = self.environment.concepts[base.address]
            return self._build_concept(raw)
        if base.address in self.environment.concepts.data:
            return self._build_concept(self.environment.concepts[base.address])
        # this will error by design - TODO - more helpful message?
        return self._build_concept(self.environment.concepts[base.address])

    @_build_dispatch.register
    def _(self, base: CaseWhen) -> BuildCaseWhen:
        expr: Concept | FuncArgs = base.expr
        validation = requires_concept_nesting(expr)
        if validation:
            expr, _ = self.instantiate_concept(validation)
        return BuildCaseWhen(
            comparison=self.build(base.comparison),
            expr=self.build(expr),
        )

    @_build_dispatch.register
    def _(self, base: CaseSimpleWhen) -> BuildCaseSimpleWhen:
        expr: Concept | FuncArgs = base.expr
        validation = requires_concept_nesting(expr)
        if validation:
            expr, _ = self.instantiate_concept(validation)
        return BuildCaseSimpleWhen(
            value_expr=self.build(base.value_expr),
            expr=self.build(expr),
        )

    @_build_dispatch.register
    def _(self, base: CaseElse) -> BuildCaseElse:
        expr: Concept | FuncArgs = base.expr
        validation = requires_concept_nesting(expr)
        if validation:
            expr, _ = self.instantiate_concept(validation)
        return BuildCaseElse(expr=self.build(expr))

    @_build_dispatch.register
    def _(self, base: Concept) -> BuildConcept:
        return self._build_concept(base)

    def _pin_keys(self, expr: Any, owner: str | None) -> frozenset[str]:
        if not self.select_anchors:
            return frozenset()
        return pin_keys(
            expr,
            owner,
            self.select_anchors,
            self.environment,
            self._statement_graph(),
            self._named_pin_keys,
        )

    def _statement_graph(self) -> DomainGraph:
        full = assemble_full_graph(self.environment, self.domain_graph)
        if self._pin_graph is None or self._pin_graph[0] is not full:
            self._pin_graph = (
                full,
                statement_graph(full, self.select_where, self.environment),
            )
        return self._pin_graph[1]

    def _named_pin_keys(self, address: str) -> frozenset[str]:
        known = self._pin_memo.get(address)
        if known is None:
            self._pin_memo[address] = frozenset()  # a cycle pins nothing
            concept = self.environment.concepts[address]
            known = self._pin_memo[address] = self._pin_keys(concept.lineage, address)
        return known

    def _grain_pinned(self, base: Concept) -> Concept:
        """A row expression read by a select, pinned to the select's keys like
        a bare aggregate where it absorbs NULLs or reads a value that does
        (see `grain_pin`)."""
        if (
            base.derivation != Derivation.BASIC
            or base.lineage is None
            or PRESENCE_PROBE_PREFIX in base.name
            or (
                isinstance(base.lineage, Function)
                and base.lineage.operator == FunctionType.GRAIN_PIN
            )
        ):
            return base
        keys = self._pin_keys(base.lineage, base.address)
        if not keys:
            return base
        lineage = inline_basic(base.lineage, self.environment)
        return dc_replace(base, lineage=grain_pin(lineage, keys, self.environment))

    def _pins_inline_tree(self, expr: Any) -> bool:
        return absorbs_null(expr) and bool(self._pin_keys(expr, None))

    def _pins_inline(self, expr: Any) -> TypeGuard[Function]:
        """An inline NULL-absorbing expression the select pins: it builds as
        its own concept, as an inline aggregate does."""
        return (
            not self._in_grain_pin
            and is_null_absorbing(expr)
            and bool(self._pin_keys(expr, None))
        )

    def _nests(self, expr: Any) -> Any:
        """`expr` if it builds as its own concept: an aggregate, window or
        filter, or an inline NULL-absorbing expression the select pins. A
        compared row expression is read on the joined rows: only a value it
        nests is built off them (127570)."""
        nested = requires_concept_nesting(expr)
        if nested is None and reads_nested_value(expr) and self._pins_inline(expr):
            return expr
        return nested

    def _build_aggregate_input(self, base: AggregateWrapper) -> BuildFunction:
        """An aggregate with a `by` reads its own input rowset, keyed on that
        `by`: a NULL-absorbing input pins to it, not to the outer select (a
        bare aggregate's input stays on the select's grain)."""
        if not base.by or not self.select_anchors:
            return self._build_function(base.function)  # type: ignore
        saved, scoped = self.select_anchors, self._by_scoped
        self.select_anchors = by_anchors(
            [b for b in base.by if isinstance(b, ConceptRef)],
            self.environment,
            assemble_full_graph(self.environment, self.domain_graph),
        )
        self._by_scoped = True
        try:
            return self._build_function(base.function)  # type: ignore
        finally:
            self.select_anchors, self._by_scoped = saved, scoped

    def _fd_minimal_lineage(self, lineage: Any) -> Any:
        """An aggregate's `by` less every member the rest functionally
        determine, so `count(id) by order.id` and the same count pinned at
        `Grain<order.id, customer.region>` are one concept: one lineage, one
        grain, and one canonical name to every canonical-keyed lookup (a
        summary table's column, above all). The planner carries a determined
        column beside the aggregate where that is the cheaper read
        (`GroupBucket.grain_riders`)."""
        if not isinstance(lineage, BuildAggregateWrapper) or len(lineage.by) < 2:
            return lineage
        # A ROLLUP/CUBE key is a subtotal level, not only a grouping key.
        if self.select_grouping is not None:
            return lineage
        # Statement joins declare SUBSET/INCOMPARABLE, never EQUAL, so the
        # closure is the same for a datasource column and a query's concept.
        graph = assemble_full_graph(self.environment, self.domain_graph)
        paired = defaultdict(set)
        for source, target, _ in self.scoped_joins:
            paired[source].add(target)
            paired[target].add(source)
        for c in lineage.by:
            paired[c.address] |= c.pseudonyms
        concepts = self.environment.concepts
        kept = {c.address for c in lineage.by}
        # a padded join key is no function of its side's columns (`r.species`
        # is NULL where `r.tree_form` is `t`'s), so it stays in the `by`
        padded = self.domain_graph.coalescing_relation_members() | (
            self.domain_graph.subset_sources() & set(paired)
        )
        for address in sorted(kept - padded):
            rest = kept - {address}
            if graph.determines(rest, address) and (
                _rowset_determines(graph, concepts, paired, rest, address)
                or _fans_out_past(graph, concepts, paired, lineage, kept, address)
            ):
                kept.discard(address)
        if len(kept) == len(lineage.by):
            return lineage
        return dc_replace(lineage, by=[c for c in lineage.by if c.address in kept])

    def _abstract_resolution_grain(self) -> Grain:
        """Factory grain for resolving an abstract aggregate, with any metric
        that is currently mid-build (an ancestor on the build stack) replaced by
        its own grain keys.

        A selected aggregate is a grain component, so the factory grain can
        contain a metric. Resolving an abstract sub-aggregate of that metric
        against the raw grain would group it by — and rebuild — the metric,
        recursing. Expanding only on-stack metrics scopes the fix to true
        self-references: a metric used purely as a grouping dimension (e.g. the
        q13 ``count(x) by y`` distribution) is never an ancestor here, so its
        resolution is unchanged.
        """
        grain = self.aggregate_grain if self.aggregate_grain is not None else self.grain
        building = set(self._building)
        if not (building & grain.components):
            return grain
        out: list[str] = []
        seen: set[str] = set()
        for component in grain.component_order:
            self._expand_building_metric(component, building, out, seen)
        return Grain(components=set(out), component_order=out)

    def _expand_building_metric(
        self, addr: str, building: set[str], out: list[str], seen: set[str]
    ) -> None:
        if addr in seen:
            return
        seen.add(addr)
        concept = self.environment.concepts.get(addr)
        if (
            addr in building
            and concept is not None
            and concept.purpose == Purpose.METRIC
            and concept.grain.components
        ):
            for component in concept.grain.component_order:
                self._expand_building_metric(component, building, out, seen)
        elif addr not in out:
            out.append(addr)

    def _build_concept(self, base: Concept) -> BuildConcept:
        if self._env_footprint is not None:
            self._env_footprint.add(base.address)
        # Build-scoped merge collapse: build the canonical target instead of a
        # merged-away source. Every concept lookup (refs, grain components,
        # lineage args) funnels through here, so this collapses the source
        # everywhere.
        if (
            self.scoped_merge_map
            and base.address not in self._source_identity_addresses
            and base.address not in self.scoped_rowset_outer_sources
            and base.address not in self.scoped_rowset_outer_targets
        ):
            canonical = self.scoped_merge_map.get(base.address)
            if canonical is not None:
                base = self.environment.concepts[canonical]
                if self._env_footprint is not None:
                    self._env_footprint.add(base.address)
        self._building.append(base.address)
        try:
            return self.__build_concept(base)
        except RecursionError as e:
            raise RecursionError(
                f"Recursion error building concept {base.address} with grain {base.grain} and lineage {base.lineage}. This is likely due to a circular reference."
            ) from e
        finally:
            self._building.pop()

    def __build_concept(self, base: Concept) -> BuildConcept:
        # TODO: if we are using parameters, wrap it in a new model and use that in rendering
        # this doesn't work for persisted addresses.
        # we need to early exit if we have it in local concepts, because in that case,
        # it is built with appropriate grain only in that dictionary

        if base.address in self.local_concepts:
            return self.local_concepts[base.address]
        # Fast path for grain-stable concepts: a concept with no lineage and
        # an explicit grain produces a BuildConcept fully determined by the
        # source Concept + env state (the factory's own grain is irrelevant —
        # get_select_grain_and_keys would just return base.grain). Cache by
        # address so every factory in this get_query_node call reuses one
        # entry — there are typically O(thousands) of these across O(hundreds)
        # of datasource factories.
        if base.lineage is None and base.grain.components:
            canonical_key = (base.address, self._merge_token)
            cached = self.canonical_build_cache.get(canonical_key)
            if cached is not None:
                self.local_concepts[base.address] = cached
                return cached
            new_grain = self._build_grain(base.grain)
            derivation = Concept.calculate_derivation(None, base.purpose)
            granularity = Concept.calculate_granularity(derivation, base.grain, None)
            if (
                base.granularity == Granularity.SINGLE_ROW
                and base.purpose == Purpose.PROPERTY
                and self._build_keys(base.keys)
                == {
                    ALL_ROWS_ADDRESS,
                }
            ):
                granularity = Granularity.SINGLE_ROW
            if base.address in self.environment.alias_origin_lookup:
                lookup_address = self.environment.concepts[base.address].address
                base_pseudonyms = {lookup_address}
            else:
                base_pseudonyms = {
                    x
                    for x in self.pseudonym_map.get(base.address, set())
                    if x != base.address
                }
            rval = BuildConcept(
                name=base.name,
                canonical_name=base.name,
                datatype=base.datatype,
                purpose=base.purpose,
                metadata=base.metadata,
                lineage=None,
                grain=new_grain,
                namespace=base.namespace,
                keys=self._build_keys(base.keys),
                modifiers=base.modifiers,
                pseudonyms=base_pseudonyms,
                derivation=derivation,
                granularity=granularity,
                build_is_aggregate=False,
            )
            self.local_concepts[base.address] = rval
            if self._env_writes is not None:
                self._env_writes.add(base.address)
            self.canonical_build_cache[canonical_key] = rval
            return rval
        base = self._grain_pinned(self._stored_average_of_parts(base))
        resolution_grain = (
            self._abstract_resolution_grain() if base.is_aggregate else self.grain
        )
        new_lineage, final_grain, _ = base.get_select_grain_and_keys(
            resolution_grain, self.environment
        )
        stamped_lineage = self._apply_select_grouping_to_resolved(base, new_lineage)
        if stamped_lineage is not new_lineage:
            new_lineage = stamped_lineage
            # the concept's grain is the pass's key set, not the co-grained
            # resolution grain — e.g. a grouping() nested in a select dim would
            # otherwise keep that dim as its grain, a circular dependency
            final_grain = Grain(components={x.address for x in stamped_lineage.by})

        if new_lineage:
            full_lineage = self.build(new_lineage)
            build_lineage = self._fd_minimal_lineage(full_lineage)
            if build_lineage is not full_lineage:
                final_grain = Grain(components={x.address for x in build_lineage.by})
            if isinstance(build_lineage, BuildConcept):
                merge_concepts = self.scoped_merge_sources_by_target.get(base.address)
                if not merge_concepts:
                    return dc_replace(
                        build_lineage, name=base.name, namespace=base.namespace
                    )
                canonical_name = generate_concept_name(build_lineage, merge_concepts)
                return dc_replace(
                    build_lineage,
                    name=base.name,
                    namespace=base.namespace,
                    canonical_name=canonical_name,
                )
            elif isinstance(build_lineage, bool):
                build_lineage = BuildFunction(
                    operator=FunctionType.CONSTANT,
                    arguments=[build_lineage],
                    output_data_type=DataType.BOOL,
                    output_purpose=Purpose.CONSTANT,
                )
            elif isinstance(build_lineage, FOLDED_SCALARS):
                # A constant CASE folds to its winning branch's bare value,
                # rendered inline (see `_bare_constant`).
                folded_type = arg_to_datatype(build_lineage)
                folded_args: list[Any] = [build_lineage, folded_type]
                build_lineage = BuildFunction(
                    operator=FunctionType.TYPED_CONSTANT,
                    arguments=folded_args,
                    output_data_type=folded_type,
                    output_purpose=Purpose.CONSTANT,
                )

        else:
            build_lineage = None
        # A presence probe's whole point is per-SIDE identity: two probes over
        # the same key group get identical post-substitution lineages, so a
        # lineage-hash canonical name would fuse them (and canonical-space
        # planning would answer both from one side). Keep the probe's own name,
        # which embeds the probed member's hash.
        canonical_name = (
            base.name
            if PRESENCE_PROBE_PREFIX in base.name
            else (
                generate_concept_name(
                    build_lineage,
                    self.scoped_merge_sources_by_target.get(base.address),
                    output=base.address,
                )
                if build_lineage
                else base.name
            )
        )
        cache_address = (
            f"{base.namespace}.{base.address}.{canonical_name}.{final_grain!s}"
        )
        if cache_address in self.build_cache:
            return self.build_cache[cache_address]

        new_grain = self._build_grain(final_grain)

        derivation = Concept.calculate_derivation(build_lineage, base.purpose)

        granularity = Concept.calculate_granularity(
            derivation, final_grain, build_lineage
        )

        if (
            base.granularity == Granularity.SINGLE_ROW
            and base.purpose == Purpose.PROPERTY
            and base.keys
            == {
                ALL_ROWS_ADDRESS,
            }
        ):
            granularity = Granularity.SINGLE_ROW

        def calculate_is_aggregate(lineage):
            ltype = type(lineage)
            if (
                ltype is BuildFunction
                and lineage.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
            ):
                return True
            return bool(
                ltype is BuildAggregateWrapper
                and lineage.function.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
            )

        is_aggregate = calculate_is_aggregate(build_lineage) if build_lineage else False
        # if this is a pseudonym, we need to look up the base address
        if base.address in self.environment.alias_origin_lookup:
            lookup_address = self.environment.concepts[base.address].address
            # map only to the canonical concept, not to other merged concepts
            base_pseudonyms = {lookup_address}
        else:
            base_pseudonyms = {
                x
                for x in self.pseudonym_map.get(base.address, set())
                if x != base.address
            }

        rval = BuildConcept(
            name=base.name,
            canonical_name=canonical_name,
            datatype=base.datatype,
            purpose=base.purpose,
            metadata=base.metadata,
            lineage=build_lineage,
            grain=new_grain,
            namespace=base.namespace,
            keys=self._build_keys(base.keys),
            modifiers=base.modifiers,
            pseudonyms=base_pseudonyms,
            ## instantiated values
            derivation=derivation,
            granularity=granularity,
            build_is_aggregate=is_aggregate,
        )

        if base.address in self.local_concepts:
            return self.local_concepts[base.address]
        self.local_concepts[base.address] = rval
        if self._env_writes is not None:
            self._env_writes.add(base.address)
        # this is a global cache that can be reused across Factory instances
        self.build_cache[cache_address] = rval
        return rval

    def _apply_select_grouping_to_resolved(
        self, base: Concept, new_lineage: Any
    ) -> Any:
        """Stamp the select-level grouping spec onto a just-resolved bare
        aggregate. ``get_select_grain_and_keys`` fills an un-pinned aggregate's
        ``by`` from the resolution grain, so bare-ness is judged on the ORIGINAL
        lineage: a user-pinned ``sum(x) by a, b`` stays its own standard pass.
        Inferred-key specs (``by rollup ()``) keep the resolved grain as keys."""
        spec = self.select_grouping
        if spec is None or not isinstance(new_lineage, AggregateWrapper):
            return new_lineage
        if new_lineage.grouping != AggregateGroupingMode.STANDARD:
            return new_lineage
        original = (
            base.lineage.content
            if isinstance(base.lineage, FunctionCallWrapper)
            else base.lineage
        )
        if isinstance(original, AggregateWrapper) and original.by:
            return new_lineage
        return AggregateWrapper(
            function=new_lineage.function,
            by=list(spec.by) if spec.by else list(new_lineage.by),
            grouping=spec.mode,
            grouping_sets=[list(g) for g in spec.grouping_sets],
        )

    @_build_dispatch.register
    def _(self, base: AggregateWrapper) -> BuildAggregateWrapper:
        # A bare aggregate in a select with a grouping spec computes in its one
        # ROLLUP/CUBE/GROUPING SETS pass, keyed in the spec's order; the pass
        # is the select's (`BuildGroupingSets`), never the aggregate's.
        spec = self.select_grouping
        keys = list(base.by) or (list(spec.by) if spec is not None else [])
        if keys:
            by = self._build_over_items(keys)
            ordered = not base.by or base.grouping != AggregateGroupingMode.STANDARD
        else:
            agg_grain = (
                self.aggregate_grain if self.aggregate_grain is not None else self.grain
            )
            by = [
                self._build_concept(self.environment.concepts[c])
                for c in agg_grain.component_order
            ]
            ordered = spec is not None
        if not ordered:
            by = sorted(by, key=lambda x: x.address)

        parent: BuildFunction = self._build_aggregate_input(base)
        return BuildAggregateWrapper(
            function=parent,
            by=by,
            grain_inherited=base.grain_inherited or not base.by,
        )

    @_build_dispatch.register
    def _(self, base: ColumnAssignment) -> BuildColumnAssignment | None:
        return self._build_column_assignment(base)

    def _build_column_assignment(
        self, base: ColumnAssignment
    ) -> BuildColumnAssignment | None:
        address = base.concept.address
        concept: Concept | None
        if address in self.environment.alias_origin_lookup:
            concept = self.environment.alias_origin_lookup[address]
        else:
            concept = self.environment.concepts.get(address)
        # Skip columns referencing undefined concepts (e.g., at max import depth)
        if concept is None:
            return None
        fetched = self._build_concept(concept).with_grain(self.build_grain)

        # A concept declared nullable (`property x type?`) implicitly makes every
        # binding to it nullable too — column-level NULLABLE is only needed to
        # mark a non-nullable concept as having nulls in a specific source.
        modifiers = set(base.modifiers)
        if Modifier.NULLABLE in concept.modifiers:
            modifiers.add(Modifier.NULLABLE)
        # A LEFT in-query join merges this source key into its target only
        # partially — mark the binding partial so it drives a LEFT-OUTER join.
        if address in self.scoped_partial_sources:
            modifiers.add(Modifier.PARTIAL)

        return BuildColumnAssignment(
            alias=(
                self._build_function(base.alias)
                if isinstance(base.alias, Function)
                else base.alias
            ),
            concept=fetched,
            modifiers=modifiers,
            optional=Modifier.NULLABLE in base.modifiers,
            # a scoped join/merge substituted this binding onto the relation's
            # canonical address — thread the authored origin forward so
            # same-address join-pair rulings can tell the sides apart.
            origin_address=(
                address
                if address in self.scoped_merge_map and fetched.address != address
                else None
            ),
        )

    @_build_dispatch.register
    def _(self, base: OrderBy) -> BuildOrderBy:
        return BuildOrderBy(items=[self._build_order_item(x) for x in base.items])

    @_build_dispatch.register
    def _(self, base: FunctionCallWrapper) -> BuildExpr:
        return self._build_function_call_wrapper(base)

    def _build_function_call_wrapper(self, base: FunctionCallWrapper) -> BuildExpr:
        # function calls are kept around purely for the parse tree
        # so discard at the build point
        validation = requires_concept_nesting(base.content)
        if validation:
            _, built = self.instantiate_concept(validation)
            return built
        return self.build(base.content)

    @_build_dispatch.register
    def _(self, base: OrderItem) -> BuildOrderItem:
        return self._build_order_item(base)

    def _build_order_item(self, base: OrderItem) -> BuildOrderItem:
        bexpr: Any
        validation = requires_concept_nesting(base.expr)
        if validation:
            bexpr, _ = self.instantiate_concept(validation)
        else:
            bexpr = base.expr
        return BuildOrderItem(
            expr=(self.build(bexpr)),
            order=base.order,
        )

    @_build_dispatch.register
    def _(self, base: WhereClause) -> BuildWhereClause:
        return self._build_where_clause(base)

    def _build_where_clause(self, base: WhereClause) -> BuildWhereClause:
        from trilogy.core.processing.condition_utility import flatten_conditions

        conditional = self.build(base.conditional)
        if isinstance(conditional, bool):
            return BuildWhereClause(conditional=_constant_bool_comparison(conditional))
        if isinstance(
            conditional,
            BoolExpr,
        ):
            conditional = flatten_conditions(conditional)
        return BuildWhereClause(conditional=conditional)

    @_build_dispatch.register
    def _(self, base: HavingClause) -> BuildHavingClause:
        conditional = self.build(base.conditional)
        if isinstance(conditional, bool):
            return BuildHavingClause(conditional=_constant_bool_comparison(conditional))
        return BuildHavingClause(conditional=conditional)

    def _build_over_items(self, over: list) -> list[BuildConcept]:
        # `over` may contain arbitrary expressions from `partition by expr, …`;
        # materialize anything that isn't already a reference into a
        # factory-local concept so we can treat partitioning columns uniformly.
        out: list[BuildConcept] = []
        for x in over:
            if isinstance(x, ConceptRef):
                out.append(self._build_concept_ref(x))
            elif isinstance(x, Concept):
                out.append(self._build_concept(x))
            else:
                _, built = self.instantiate_concept(x)
                out.append(built)
        return out

    def _window_order_by_items(self, order_by: list) -> list:
        """A bare (no ``by``) aggregate in a window's ORDER BY is at the
        select's raw grain, like any other (`SelectGrain.bare_is_select_grain`),
        so it is left bare to resolve there, unless the select grain holds a
        key computed from such a window (`top_x_by_metric`): that key is read
        as the window's own keys, or the aggregate would be grouped by itself.
        Under the select's grouping spec it computes in that single
        ROLLUP/CUBE/GROUPING SETS pass (inferred-key specs stay bare and pick
        up the resolved select grain plus the mode in ``__build_concept``).
        Always copy — the OrderItem may belong to a shared authored
        definition, and an in-place ``by`` leaks across statements."""
        spec = self.select_grouping
        if spec is not None and not spec.by:
            return list(order_by)
        raw = self._raw_select_grain() if spec is None else None
        if spec is None and raw is None:
            return list(order_by)
        out = []
        for x in order_by:
            expr = x.expr
            if (
                isinstance(expr, AggregateWrapper)
                and not expr.by
                and expr.grouping == AggregateGroupingMode.STANDARD
            ):
                pinned = (
                    AggregateWrapper(
                        function=expr.function,
                        by=list(spec.by),
                        grouping=spec.mode,
                        grouping_sets=[list(g) for g in spec.grouping_sets],
                    )
                    if spec is not None
                    else AggregateWrapper(function=expr.function, by=list(raw or []))
                )
                x = OrderItem(expr=pinned, order=x.order)
            out.append(x)
        return out

    def _raw_select_grain(self) -> list[ConceptRef] | None:
        """`raw_select_grain`, when it differs from the select grain."""
        raw = raw_select_grain(self.grain, self.environment)
        if raw == list(self.grain.component_order):
            return None
        return [c.reference for a in raw if (c := self.environment.concepts.get(a))]

    @_build_dispatch.register
    def _(self, base: NumberingWindowItem) -> BuildNumberingWindowItem:
        final_by = self._window_order_by_items(base.order_by)
        return BuildNumberingWindowItem(
            type=base.type,
            arguments=[self._build_concept_ref(x) for x in base.arguments],
            order_by=[self.build(x) for x in final_by],
            over=self._build_over_items(list(base.over)),
        )

    @_build_dispatch.register
    def _(self, base: NavigationWindowItem) -> BuildNavigationWindowItem:
        content: Concept | FuncArgs = base.content
        validation = requires_concept_nesting(base.content)
        if validation:
            content, _ = self.instantiate_concept(validation)
        final_by = self._window_order_by_items(base.order_by)
        return BuildNavigationWindowItem(
            type=base.type,
            content=self.build(content),
            order_by=[self.build(x) for x in final_by],
            over=self._build_over_items(list(base.over)),
            offset=base.offset,
        )

    @_build_dispatch.register
    def _(self, base: Conditional) -> BuildConditional:
        return BuildConditional(
            left=self.handle_constant(self.build(base.left)),
            right=self.handle_constant(self.build(base.right)),
            operator=base.operator,
        )

    @_build_dispatch.register
    def _(self, base: SubselectComparison) -> BuildComparison:
        right: Any = base.right
        # this has specialized logic - include all Functions, EXCEPT a ROW_TUPLE
        # (composite-membership row constructor): it must stay a function so its
        # components are sourced individually, not collapsed into one array concept
        if isinstance(
            base.right, (AggregateWrapper, WindowItem, FilterItem, Function)
        ) and not (
            isinstance(base.right, Function)
            and base.right.operator == FunctionType.ROW_TUPLE
        ):
            right_c, _ = self.instantiate_concept(base.right)
            right = right_c
        # an aggregate member (`count(x) by k in (1, 2)`) is a concept at its
        # own grain, as either side of a plain comparison is; built inline it
        # loses its `by` and reads the select grain
        left: Any = base.left
        if validation := self._nests(base.left):
            left, _ = self.instantiate_concept(validation)
        left_built = self.handle_constant(self.build(left))
        right_built = self.handle_constant(self.build(right))
        # When both sides of `X in Y` resolve to the same concept the comparison
        # has collapsed to a self-comparison — usually because a `merge` made the
        # two keys one concept (or a literal `X in X`). It can't filter one model
        # by another, and compiling it emits a self-referential existence
        # subselect against a CTE not in scope (an opaque DB error downstream).
        # Raise a clear error instead of silently optimizing it away.
        if (
            isinstance(left_built, BuildConcept)
            and isinstance(right_built, BuildConcept)
            and left_built.address == right_built.address
        ):
            op = base.operator.value
            merged = sorted(left_built.pseudonyms)
            if merged:
                cause = (
                    f" — {left_built.address} and {', '.join(merged)} are merged"
                    " into one concept"
                )
            else:
                cause = ""
            raise InvalidSyntaxException(
                f"`{left_built.address} {op} {right_built.address}` compares a"
                f" concept to itself{cause}, so it cannot filter one model by"
                " another. To filter by values present in a related model, compare"
                " two distinct (unmerged) concepts (reference the other model's"
                " key directly, or drop the `merge`)."
            )
        if _is_row_array_membership(left_built, right_built):
            return BuildComparison(
                left=left_built, right=right_built, operator=base.operator
            )
        return BuildSubselectComparison(
            left=left_built,
            right=right_built,
            operator=base.operator,
            null_free_members=self._null_free_set(right_built),
        )

    def _null_free_set(self, member: Any) -> bool:
        """Whether a membership set holds no NULL member: values of a ROOT
        column no binding makes nullable, narrowed by filters, under functions
        NULL exactly when an argument is. A filter's padding NULL is no member
        (the set is the values where it holds), so a NULL there only marks a
        row the filter dropped. Membership matches by identity, so only over
        such a set does `x in S` reject a NULL `x`."""
        if isinstance(member, BuildParenthetical):
            return self._null_free_set(member.content)
        if isinstance(member, BuildFilterItem):
            return self._null_free_set(member.content)
        if isinstance(member, (ListWrapper, TupleWrapper)):
            return all(self._null_free_set(x) for x in member)
        if isinstance(member, (int, float, str, bool, date, datetime, Enum, DataType)):
            return True
        if isinstance(member, BuildConcept):
            if member.derivation in (
                Derivation.FILTER,
                Derivation.BASIC,
                Derivation.CONSTANT,
                Derivation.UNNEST,
            ):
                return self._null_free_set(member.lineage)
            if member.derivation != Derivation.ROOT or member.is_nullable:
                return False
            return not any(
                col.concept.address == member.address
                and Modifier.NULLABLE in col.modifiers
                for ds in self.environment.datasources.values()
                for col in ds.columns
            )
        if isinstance(member, BuildFunction):
            if member.operator == FunctionType.UNNEST:
                # an array column's elements may be NULL whatever the column
                # is; only a literal array's are known
                return all(
                    isinstance(
                        array := _constant_value(arg), (ListWrapper, TupleWrapper)
                    )
                    and self._null_free_set(array)
                    for arg in member.arguments
                )
            if member.operator == FunctionType.CAST and cast_introduces_null(
                list(member.arguments)
            ):
                return False
            return (
                member.operator == FunctionType.CONSTANT
                or member.operator in NULL_STRICT_FUNCTIONS
                and member.operator not in NULL_INTRODUCING_FUNCTIONS
            ) and all(self._null_free_set(arg) for arg in member.arguments)
        return False

    @_build_dispatch.register
    def _(self, base: Between) -> "BuildBetween | bool":
        return self._build_between(base)

    def _build_between(self, base: Between) -> BuildBetween | bool:
        def _prep(value):
            validation = requires_concept_nesting(value)
            if validation:
                vc, _ = self.instantiate_concept(validation)
                value = vc
            return self.handle_constant(self.build(value))

        left = _prep(base.left)
        low = _prep(base.low)
        high = _prep(base.high)
        if is_constant(left) and is_constant(low) and is_constant(high):
            lval = materialize_constant(left)
            loval = materialize_constant(low)
            hival = materialize_constant(high)
            return loval <= lval <= hival
        return BuildBetween(left=left, low=low, high=high)

    def _presence_probe_member(self, address: str, eligible: set[str]) -> str | None:
        """The join-key member a null-test operand names, or None.

        The operand is not always the member's own address: a SELECT that
        renames it (`this_year.sk as sk`) rewrites the clause onto the alias,
        which is a BASIC of its own and never a group member (TPC-DS q77).
        ALIAS is value identity, so the null test means the same thing on
        either spelling — walk the chain back to the member."""
        seen: set[str] = set()
        while address not in eligible:
            if address in seen:
                return None
            seen.add(address)
            concept = self.environment.concepts.get(address)
            lineage = concept.lineage if concept is not None else None
            if (
                not isinstance(lineage, Function)
                or lineage.operator != FunctionType.ALIAS
                or len(lineage.concept_arguments) != 1
            ):
                return None
            address = lineage.concept_arguments[0].address
        return address

    def _coalescing_presence_probe(self, ref: ConceptRef) -> Concept | None:
        """Per-side probe for a null test on a coalescing join key member.

        A `full`/`union` key group renders as the mandatory coalesce of every
        member; a `subset` join renders row-preserving with its subset SOURCE
        NULL-padded on anchor-only rows but the projected key coalesced. Either
        way `member is [not] null` would read the fused/coalesced column and
        never observe the member's own side being absent — full/union presence
        counts collapse to (0, 0, N) (TPC-DS q97), and a subset-side null test
        silently no-ops instead of expressing intersection (TPC-DS q59). The
        null test asks a per-ROW question ("did this side match?"), not a
        domain question, so rewrite its operand to a virt passthrough of the
        member, materialized on the member's own side BEFORE the merge — its
        rowset body for ROWSET members (gen_rowset), a scan pinned to its
        own datasource for ROOT members (`_datasource_renders_probe`); it rides
        through the join un-fused and is NULL exactly where the member's side
        is absent. Projecting the member is untouched: that remains the
        coalesced group axis. The superset/anchor side of a subset join is
        trusted (the declaration says every subset value matches it), so it is
        not eligible — a null test on it is a genuine no-op; a lying subset
        declaration is an author error (docs/subset_union_join_design.md)."""
        eligible = (
            self.domain_graph.coalescing_relation_members()
            | self.domain_graph.subset_sources()
        )
        address = self._presence_probe_member(ref.address, eligible)
        if address is None:
            return None
        member = self.environment.concepts.get(address)
        if member is None or member.derivation not in (
            Derivation.ROWSET,
            Derivation.ROOT,
        ):
            return None
        from trilogy.parsing.common import arbitrary_to_concept

        name = f"{PRESENCE_PROBE_PREFIX}{string_to_hash(address)}"
        if name in self.local_non_build_concepts:
            return self.local_non_build_concepts[name]
        # single-arg COALESCE: value-identity but structurally opaque — an
        # ALIAS would mint a structural ≡ edge and collapse the probe back
        # onto the member (defeating it)
        probe_fn = Function(
            operator=FunctionType.COALESCE,
            output_datatype=member.datatype,
            output_purpose=Purpose.PROPERTY,
            arguments=[member.reference],
        )
        new = arbitrary_to_concept(probe_fn, environment=self.environment, name=name)
        built = self._build_concept(new)
        # key by ADDRESS: local_concepts propagates through the statement's
        # build products (materialize_for_select, sub-select rebuilds), and
        # every consumer resolves by address — a bare-name key strands the
        # probe when a fresh factory rebuilds a lineage embedding its ref
        # (gcat multiselect env-cleanup shape)
        self.local_concepts[new.address] = built
        self.local_non_build_concepts[name] = new
        return new

    @_build_dispatch.register
    def _(self, base: Comparison) -> BuildComparison | bool:
        if base.operator in (ComparisonOperator.IS, ComparisonOperator.IS_NOT):
            probe: Concept | None = None
            if base.right == MagicConstants.NULL and isinstance(base.left, ConceptRef):
                probe = self._coalescing_presence_probe(base.left)
                if probe is not None:
                    base = dc_replace(base, left=probe.reference)
            elif base.left == MagicConstants.NULL and isinstance(
                base.right, ConceptRef
            ):
                probe = self._coalescing_presence_probe(base.right)
                if probe is not None:
                    base = dc_replace(base, right=probe.reference)
        left = base.left
        validation = self._nests(base.left)
        if validation:
            left_c, _ = self.instantiate_concept(validation)
            left = left_c  # type: ignore
        right = base.right
        validation = self._nests(base.right)
        if validation:
            right_c, _ = self.instantiate_concept(validation)
            right = right_c  # type: ignore
        left = self.handle_constant(self.build(left))
        right = self.handle_constant(self.build(right))
        if is_constant(left) and is_constant(right):
            lval = materialize_constant(left)
            rval = materialize_constant(right)
            folded = _fold_literal_comparison(lval, base.operator, rval)
            if folded is not None:
                return folded
        return BuildComparison(
            left=left,
            right=right,
            operator=base.operator,
        )

    @_build_dispatch.register
    def _(self, base: AlignItem) -> BuildAlignItem:
        return self._build_align_item(base)

    def _build_align_item(self, base: AlignItem) -> BuildAlignItem:
        return BuildAlignItem(
            alias=base.alias,
            concepts=[self._build_concept_ref(x) for x in base.concepts],
            namespace=base.namespace,
            hidden=base.hidden,
        )

    @_build_dispatch.register
    def _(self, base: AlignClause) -> BuildAlignClause:
        return BuildAlignClause(items=[self._build_align_item(x) for x in base.items])

    @_build_dispatch.register
    def _(self, base: DeriveItem) -> BuildDeriveItem:
        expr: Concept | FuncArgs = base.expr
        validation = requires_concept_nesting(expr)
        if validation:
            expr, _ = self.instantiate_concept(validation)
        return BuildDeriveItem(
            expr=self.build(expr),
            name=base.name,
            namespace=base.namespace,
        )

    @_build_dispatch.register
    def _(self, base: DeriveClause) -> BuildDeriveClause:
        return BuildDeriveClause(items=[self.build(x) for x in base.items])

    @_build_dispatch.register
    def _(self, base: RowsetItem) -> BuildRowsetItem:
        entry = self._rowset_factories.get(id(base.rowset))
        if entry is None:
            entry = self._rowset_factories[id(base.rowset)] = (
                base.rowset,
                self._rowset_factory(base.rowset),
            )
        factory = entry[1]
        return BuildRowsetItem(
            content=factory._build_concept_ref(base.content),
            rowset=factory._build_rowset_lineage(base.rowset),
        )

    def _rowset_factory(self, rowset: RowsetLineage) -> Factory:
        return Factory(
            environment=self.environment,
            local_concepts={},
            grain=rowset.select.grain,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
        )

    @_build_dispatch.register
    def _(self, base: SubqueryItem) -> BuildConcept | BuildFunction:
        # A scalar subquery IS its single rowset output; drop the authoring
        # `select` payload and build the bare concept (grain-less → cross-join).
        # A multi-output subquery (tuple `in` RHS) lowers to a ROW_TUPLE over all
        # outputs — the same build shape as authored `(a, b) in (rs.a, rs.b)` —
        # so composite membership sources every column against one existence CTE.
        if base.is_row:
            from trilogy.parsing.common import row_tuple_function

            return self.build(row_tuple_function(list(base.contents)))
        return self.build(base.content)

    @_build_dispatch.register
    def _(self, base: SubselectItem) -> BuildSubselectItem:
        return BuildSubselectItem(
            content=self.build(base.content),
            where=self.build(base.where) if base.where else None,
            order_by=[self.build(x) for x in base.order_by],
            limit=base.limit,
            outer_arguments=[self.build(x) for x in base.outer_arguments],
        )

    @_build_dispatch.register
    def _(self, base: RowsetLineage) -> BuildRowsetLineage:
        return self._build_rowset_lineage(base)

    def _build_rowset_lineage(self, base: RowsetLineage) -> BuildRowsetLineage:
        out = BuildRowsetLineage(
            name=base.name,
            derived_concepts=[x.address for x in base.derived_concepts],
            select=base.select,
            scalar=base.scalar,
        )
        return out

    @_build_dispatch.register
    def _(self, base: Grain) -> BuildGrain:
        return self._build_grain(base)

    def _build_grain(self, base: Grain) -> BuildGrain:
        # Only the built where is cached across factories sharing this cache
        # (a function of the where object and environment); components depend
        # on this factory's scoped merges, so they normalize per call. The
        # entry holds the source where alive, so its id cannot be reused.
        where = base.where_clause
        built_where = None
        if where:
            cached = self.grain_build_cache.get(id(where))
            if cached is None:
                cached = self.grain_build_cache[id(where)] = (
                    where,
                    self._build_grain_where(where),
                )
            built_where = cached[1]
        return BuildGrain(
            components=self._normalize_grain_components(base.components),
            where_clause=built_where,
        )

    def _build_grain_where(self, where: WhereClause) -> BuildWhereClause:
        return Factory(
            environment=self.environment,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
        )._build_where_clause(where)

    def _normalize_grain_components(self, components) -> set[str]:
        # Collapse any merged-away source grain key to its canonical target
        # (the build-time equivalent of a global merge rewriting the grain), so
        # dependents of a scoped-merge source group on the single canonical key.
        normalized: set[str] = set()
        env_concepts = self.environment.concepts
        for c in components:
            if c in self.scoped_merge_map:
                normalized.add(self.scoped_merge_map[c])
            elif c in env_concepts:
                normalized.add(env_concepts[c].address)
            else:
                normalized.add(c)
        return normalized

    @_build_dispatch.register
    def _(self, base: TupleWrapper) -> TupleWrapper:
        return TupleWrapper(val=[self.build(x) for x in base.val], type=base.type)

    @_build_dispatch.register
    def _(self, base: ListWrapper) -> ListWrapper:
        return ListWrapper([self.build(x) for x in base], type=base.type)

    @_build_dispatch.register
    def _(self, base: FilterItem) -> BuildFilterItem:
        if isinstance(
            base.content, (Function, AggregateWrapper, WindowItem, FilterItem)
        ):
            _, built = self.instantiate_concept(base.content)
        else:
            built = self.build(base.content)
        return BuildFilterItem(
            content=built, where=self._build_filter_where(base.where, built)
        )

    def _build_filter_where(
        self, where: WhereClause, content: BuildExpr
    ) -> BuildWhereClause:
        """Build a filter's `? <condition>` so a bare (no `by`) aggregate in it
        co-grains to the FILTERED CONTENT — the rows being filtered — rather than
        inheriting the outer consuming grain. Mirrors how a SELECT's WHERE
        co-grains its aggregates to the select grain (HAVING semantics): the
        content is the filter's implicit `SELECT`, so the aggregate groups by it.

        Without this, `auto f <- p ? (count(x) > 4)` consumed in another model
        groups the count by the consumer's key (e.g. a foreign `catalog.item.id`
        for a `store`-derived count), producing a disconnected/unresolvable query;
        consumed at its own grain it groups by `f` itself, recursing."""
        # A non-concept content (e.g. a literal) has no grain to co-grain to.
        if not isinstance(content, BuildConcept):
            return self.build(where)
        # Group by the content's OWN grain — i.e. the grain of `SELECT <content>`.
        # For a scalar that is the content itself (`{content.address}`): `select sp`
        # / `select name` dedupe to the value. NOT `content.grain`, which is the
        # finer definitional/FD grain a property or derived scalar descends to
        # (`sp`/`name` -> `s_item`) and would over-partition the count. An
        # already-grouped content (aggregate/window) is the exception: there the
        # declared grain IS its grouping identity, so keep it.
        if content.derivation in (Derivation.AGGREGATE, Derivation.WINDOW):
            content_grain = Grain(components=set(content.grain.components))
        else:
            content_grain = Grain(components={content.address})
        if self.aggregate_grain == content_grain:
            return self.build(where)
        saved = self.aggregate_grain
        self.aggregate_grain = content_grain
        try:
            return self.build(where)
        finally:
            self.aggregate_grain = saved

    @_build_dispatch.register
    def _(self, base: Parenthetical) -> BuildParenthetical:
        validate = requires_concept_nesting(base.content)
        if validate:
            content, _ = self.instantiate_concept(validate)
            return BuildParenthetical(content=self.build(content))
        else:
            return BuildParenthetical(content=self.build(base.content))

    @_build_dispatch.register
    def _(self, base: SelectLineage) -> BuildSelectLineage:
        return self._build_select_lineage(base)

    def _build_select_lineage(self, base: SelectLineage) -> BuildSelectLineage:
        from trilogy.core.grain_pin import select_anchors
        from trilogy.core.having_normalization import normalize_select_having
        from trilogy.core.where_scope_normalization import (
            WHERE_SCOPE_SALT,
            normalize_select_where_scope,
        )

        # Resolve non-output HAVING references (hidden aggregate promotion,
        # finer-dim grain-key semijoin) before building. Runs here — not at
        # parse — so the authored statement and environment stay untouched;
        # minted concepts ride the returned copy's local_concepts.
        base = normalize_select_having(base, self.environment)
        # Split dual-scope WHERE references (a cross-row select output also
        # used as a row gate) into a minted WHERE-scope twin.
        base = normalize_select_where_scope(base, self.environment)
        anchors = select_anchors(
            base,
            self.environment,
            statement_graph(
                assemble_full_graph(self.environment, self.domain_graph),
                base.where_clause,
                self.environment,
            ),
        )

        materialized: dict[str, BuildConcept] = {}
        factory = Factory(
            grain=base.grain,
            environment=self.environment,
            local_concepts=materialized,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=self.scoped_joins,
            join_scope=self.join_scope,
            select_grouping=base.grouping,
            select_anchors=anchors,
            select_where=base.where_clause,
        )
        # WHERE-scope twins (normalize_select_where_scope) are the local
        # concepts referenced by the WHERE but absent from the environment.
        # They build ONLY in the where factory (whose salt scope-splits their
        # nested cross-row virtuals); building them here too would put a
        # second, select-scoped variant of the same address into play.
        where_scope_twins: set[str] = set()
        if base.where_clause:
            where_refs = {r.address for r in base.where_clause.row_arguments} | {
                r.address
                for group in base.where_clause.existence_arguments
                for r in group
            }
            where_scope_twins = {
                k
                for k in base.local_concepts
                if k in where_refs and k not in self.environment.concepts
            }
        for k, v in base.local_concepts.items():
            if k in where_scope_twins:
                continue
            materialized[k] = factory.build(v)
        where_factory = Factory(
            grain=Grain(),
            # Bare aggregates in WHERE co-grain to the SELECT grain (like HAVING)
            # instead of resolving to a global scalar; plain row predicates still
            # build at row grain (`grain=Grain()`).
            aggregate_grain=base.grain,
            environment=self.environment,
            local_concepts={},
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=self.scoped_joins,
            join_scope=self.join_scope,
            # cross-row virtuals in the WHERE are population-scope gates and
            # must not share addresses with select-scope twins
            virtual_scope_salt=WHERE_SCOPE_SALT,
            select_anchors=anchors,
            select_where=base.where_clause,
        )
        # Build the WHERE-scope twins here so their refs resolve — in this
        # factory, like their inline equivalents, so bare aggregates co-grain
        # identically and nested cross-row virtuals get salted addresses.
        for k in where_scope_twins:
            where_factory.local_concepts[k] = where_factory.build(
                base.local_concepts[k]
            )
        where_clause = (
            where_factory.build(base.where_clause) if base.where_clause else None
        )
        # `then where` stages build AFTER the combined clause with the SAME
        # factory: the shared caches make every stage expression resolve to the
        # exact BuildConcept address it has in the combined clause, which the
        # staged discovery pass depends on to map atoms and hosts.
        staged_where_clauses = (
            [where_factory.build(wc) for wc in base.where_clauses]
            if len(base.where_clauses) > 1
            else []
        )
        # if the where clause derives new concepts
        # we need to ensure these are accessible from the general factory
        # post resolution
        for bk, bv in where_factory.local_concepts.items():
            # but do not override any local cahced grains
            if bk in materialized:
                continue
            materialized[bk] = bv
        final: list[BuildConcept] = []
        for original in base.selection:
            new = original
            # we don't know the grain of an aggregate at assignment time
            # so rebuild at this point in the tree
            # TODO: simplify
            if new.address in materialized:
                built = materialized[new.address]
            else:
                # Sometimes cached values here don't have the latest info
                # but we can't just use environment, as it might not have the right grain.
                built = factory.build(new)
                materialized[new.address] = built
            final.append(built)
        return BuildSelectLineage(
            selection=final,
            hidden_components=base.hidden_components,
            order_by=(factory.build(base.order_by) if base.order_by else None),
            limit=base.limit,
            meta=base.meta,
            local_concepts=materialized,
            grain=self.build(base.grain),
            having_clause=(
                factory.build(base.having_clause) if base.having_clause else None
            ),
            # this uses a different grain factory
            where_clause=where_clause,
            where_clauses=staged_where_clauses,
            authored_where_clause=base.where_clause,
        )

    @_build_dispatch.register
    def _(self, base: MultiSelectLineage) -> BuildMultiSelectLineage:
        return self._build_multi_select_lineage(base)

    @_build_dispatch.register
    def _(self, base: UnionSelectLineage) -> BuildMultiSelectLineage:
        return self._build_multi_select_lineage(
            base,
            build_cls=(
                BuildRollupSelectLineage
                if isinstance(base, RollupSelectLineage)
                else BuildUnionSelectLineage
            ),
            derivation=Derivation.TVF_UNION,
            outputs_only=True,
            extra_lineage_kwargs={"operator": base.operator},
        )

    def _build_multi_select_lineage(
        self,
        base: MultiSelectLineage,
        build_cls: type[BuildMultiSelectLineage] = BuildMultiSelectLineage,
        derivation: Derivation = Derivation.MULTISELECT,
        outputs_only: bool = False,
        extra_lineage_kwargs: dict[str, Any] | None = None,
    ) -> BuildMultiSelectLineage:
        """Every output of a multi-select carries its own copy of the whole
        statement as its lineage, so each output rebuilt every arm, and a
        nested union once per output per enclosing output. Past its grain,
        built here for the names it reads and writes in this factory, the
        build is a function of the statement, the environment and the join
        set alone: one serves every factory sharing the cache."""
        final_grain = self.build(base.grain)
        key = (
            base.__class__,
            tuple(sorted(base.derived_concepts)),
            tuple(self.scoped_joins),
        )
        held = self.multi_select_build_cache.get(key)
        if (
            held is not None
            and held[1].grain == final_grain
            and (held[0] is base or held[0] == base)
        ):
            return held[1]
        lineage = self._build_multi_select_lineage_once(
            base, final_grain, build_cls, derivation, outputs_only, extra_lineage_kwargs
        )
        self.multi_select_build_cache[key] = (base, lineage)
        return lineage

    def _build_multi_select_lineage_once(
        self,
        base: MultiSelectLineage,
        final_grain: BuildGrain,
        build_cls: type[BuildMultiSelectLineage],
        derivation: Derivation,
        outputs_only: bool,
        extra_lineage_kwargs: dict[str, Any] | None,
    ) -> BuildMultiSelectLineage:
        local_build_cache: dict[str, BuildConcept] = {}

        parents: list[BuildSelectLineage] = [self.build(x) for x in base.selects]
        base_local = parents[0].local_concepts

        for select in parents[1:]:
            for k, v in select.local_concepts.items():
                base_local[k] = v

        derived_base = []
        for k in base.derived_concepts:
            if k in local_build_cache:
                x = local_build_cache[k]
            else:
                base_concept = self.environment.concepts[k]
                x = BuildConcept(
                    name=base_concept.name,
                    canonical_name=base_concept.name,
                    datatype=base_concept.datatype,
                    purpose=base_concept.purpose,
                    build_is_aggregate=False,
                    derivation=derivation,
                    lineage=None,
                    grain=final_grain,
                    keys=self._build_keys(base_concept.keys),
                    namespace=base_concept.namespace,
                )
                local_build_cache[k] = x
            derived_base.append(x)
        all_input: list[BuildConcept] = []
        for parent in parents:
            all_input += parent.output_components
        all_output: list[BuildConcept] = derived_base + all_input
        # Inner-select hidden_components prune the output here. The align
        # identity stays in for the join resolver and is dropped at render
        # time via `hidden_components`.
        align_hidden: set[str] = {
            item.aligned_concept for item in base.align.items if item.hidden
        }
        select_hidden = base.hidden_components - align_hidden
        if outputs_only:
            # A union TVF exposes only its bound output columns; the arms'
            # internal (per-arm mangled) columns must not surface.
            final: list[BuildConcept] = list(derived_base)
        else:
            final = [x for x in all_output if x.address not in select_hidden]
        # Only global environment MERGEs (not the enclosing scope's query-level
        # JOIN clauses) apply when building the align/derive/order/having and
        # where clauses: a parent scope's JOIN is local to that select, but a
        # MERGE canonicalizes a key everywhere — including the arm selects, so
        # the align identities must collapse the same way for find_source.
        env_scoped_joins = [
            j for j in self.scoped_joins if j in self.environment.merges
        ]
        if build_cls is BuildRollupSelectLineage:
            # the arm's columns as its own pass built them: only that factory
            # carries the grouping spec its aggregates and flags resolve under
            for built in all_input:
                local_build_cache.setdefault(built.address, built)
        factory = Factory(
            grain=base.grain,
            environment=self.environment,
            local_concepts=local_build_cache,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=env_scoped_joins,
        )
        where_factory = Factory(
            environment=self.environment,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=env_scoped_joins,
        )
        lineage = build_cls(
            # we don't build selects here; they'll be built automatically in query discovery
            selects=base.selects,
            grain=final_grain,
            align=factory.build(base.align),
            derive=factory.build(base.derive) if base.derive else None,
            # self.align.with_select_context(
            #     local_build_cache, self.grain, environment
            # ),
            namespace=base.namespace,
            hidden_components=base.hidden_components,
            order_by=factory.build(base.order_by) if base.order_by else None,
            limit=base.limit,
            where_clause=(
                where_factory.build(base.where_clause) if base.where_clause else None
            ),
            having_clause=(
                factory.build(base.having_clause) if base.having_clause else None
            ),
            local_concepts=base_local,
            build_output_components=final,
            build_concept_arguments=all_input,
            **(extra_lineage_kwargs or {}),
        )
        for k in base.derived_concepts:
            local_build_cache[k].lineage = lineage
        return lineage

    @_build_dispatch.register
    def _(self, base: Environment):
        return self._build_environment(base)

    def _build_environment(self, base: Environment):
        new = self._env_shell(base)
        for section, key, author_ref, canonical_addr in self._env_units(base):
            self._env_run_unit(new, base, section, key, author_ref, canonical_addr)
        return self._env_finish(new)

    def _env_shell(self, base: Environment):
        from trilogy.core.models.build_environment import BuildEnvironment

        return BuildEnvironment(
            namespace=base.namespace,
            cte_name_map=base.cte_name_map,
            scoped_partial_derived=(
                (self.scoped_merge_sources & self.scoped_partial_sources)
                - self.scoped_outer_identity_sources
            ),
            domain_graph=assemble_full_graph(base, self.domain_graph),
        )

    def _env_units(self, base: Environment):
        """The top-level steps of an environment materialization, in build
        order. One definition serves the plain build, the recorded (baseline)
        build and the delta replay, so the three cannot drift."""
        for k, v in base.concepts.all_items():
            yield "concept", k, v, None
        for k, d in base.datasources.items():
            if d.status != DatasourceState.PUBLISHED:
                continue
            yield "datasource", k, d, None
        for k, a in base.alias_origin_lookup.items():
            yield "alias", k, a, None
        # Build-scoped joins collapse each source to its canonical target in
        # new.concepts. Populate alias_origin_lookup for joined sources so
        # references / output aliases to a merged-away source still resolve. The
        # entry is the source built as ITSELF (its own identity), pointed at the
        # canonical target as a pseudonym. Legacy direct merge_concept calls may
        # have rewritten concepts[source] = target, so prefer the original
        # source from alias_origin_lookup when present.
        for source_addr, canonical_addr in self.scoped_merge_map.items():
            src = base.alias_origin_lookup.get(source_addr) or base.concepts.data.get(
                source_addr
            )
            if src is None:
                continue
            yield "merge", source_addr, src, canonical_addr

    def _env_run_unit(self, new, base, section, key, author_ref, canonical_addr):
        if section == "concept":
            v_build = self._build_concept(author_ref)
            new.concepts[key] = v_build
            new.canonical_concepts[v_build.canonical_address] = v_build
        elif section == "datasource":
            new.datasources[key] = self._build_datasource(author_ref)
        elif section == "alias":
            a_build = self._build_concept(author_ref)
            new.alias_origin_lookup[key] = a_build
            new.canonical_concepts[a_build.canonical_address] = a_build
        else:
            if self._env_footprint is not None:
                self._env_footprint.add(key)
            # Build the collapsed-away source as its OWN identity (its lineage +
            # address), not the collapsed target, so the joined key stays
            # sourceable from the collapsed side. The main build loop already
            # cached source_addr -> the collapsed target in local_concepts and
            # __build_concept would early-exit on it; evict it across this build
            # and restore the collapse mapping after.
            if key in self.scoped_merge_sources:
                collapsed = self.local_concepts.pop(key, None)
                previous_identity_addresses = self._source_identity_addresses
                self._source_identity_addresses = (
                    previous_identity_addresses | self.scoped_merge_sources
                )
                try:
                    alias_build = self.__build_concept(author_ref)
                finally:
                    self._source_identity_addresses = previous_identity_addresses
                if collapsed is not None:
                    self.local_concepts[key] = collapsed
            else:
                alias_build = self.__build_concept(author_ref)
            if canonical_addr not in alias_build.pseudonyms:
                alias_build = dc_replace(
                    alias_build,
                    pseudonyms={canonical_addr, *alias_build.pseudonyms},
                )
            new.alias_origin_lookup[key] = alias_build
            new.canonical_concepts[alias_build.canonical_address] = alias_build

    def _env_finish(self, new):
        # add in anything that was built as a side-effect
        for bk, bv in self.local_concepts.items():
            if bk not in new.concepts:
                new.concepts[bk] = bv
                # a model's spelling of one expression never displaces the
                # statement's (a WHERE-scoped twin beside `auto x <- max(v)`)
                held = new.canonical_concepts.get(bv.canonical_address)
                if held is None or held.address not in self._statement_locals:
                    new.canonical_concepts[bv.canonical_address] = bv
        new.gen_concept_list_caches()
        return new

    def build_environment_recorded(self, base: Environment) -> EnvBaseline:
        """`_build_environment` with per-unit footprints captured: the baseline
        for `build_environment_delta`. Built with NO select overlay, so every
        unit's result is context-free for this (environment, scoped-join set)."""
        new = self._env_shell(base)
        units: list[EnvUnit] = []
        for section, key, author_ref, canonical_addr in self._env_units(base):
            units.append(
                self._env_run_recorded_unit(
                    new, base, section, key, author_ref, canonical_addr
                )
            )
        return EnvBaseline(
            environment=self._env_finish(new),
            end_locals=self.local_concepts,
            units=units,
            unit_keys={(u.section, u.key) for u in units},
            concept_count=len(base.concepts.data),
        )

    def _env_run_recorded_unit(
        self, new, base, section, key, author_ref, canonical_addr
    ) -> EnvUnit:
        footprint: set[str] = set()
        writes: set[str] = set()
        self._env_footprint = footprint
        self._env_writes = writes
        try:
            self._env_run_unit(new, base, section, key, author_ref, canonical_addr)
        finally:
            self._env_footprint = None
            self._env_writes = None
        return EnvUnit(
            section=section,
            key=key,
            author_ref=author_ref,
            canonical_addr=canonical_addr,
            footprint=frozenset(footprint),
            written=tuple(writes),
        )

    def _env_copy_unit(self, new, held, unit: EnvUnit) -> None:
        if unit.section == "concept":
            v_build = held.concepts[unit.key]
            new.concepts[unit.key] = v_build
            new.canonical_concepts[v_build.canonical_address] = v_build
        elif unit.section == "datasource":
            new.datasources[unit.key] = held.datasources[unit.key]
        else:  # alias / merge both land in alias_origin_lookup
            a_build = held.alias_origin_lookup[unit.key]
            new.alias_origin_lookup[unit.key] = a_build
            new.canonical_concepts[a_build.canonical_address] = a_build

    def build_environment_rebased(
        self, base: Environment, donor: EnvBaseline, dirty: set[str]
    ) -> EnvBaseline:
        """`build_environment_recorded` for `base`, a duplicate of the
        environment `donor` was recorded over: a unit whose author object is
        still the duplicate of the donor's, and reads none of the `dirty`
        names, takes the donor's result; every other unit is built here. This
        factory's `local_concepts` must be `rebase_locals(donor, dirty)`.

        Sound where `dirty` holds every name whose build can differ: the
        concepts rebound or removed since duplication plus everything the
        author model reads them through (`reference_index.dependents`). A
        unit outside that set is built from equal author objects reading
        equal author objects, and reads nothing else of the model that a
        concept added later would not also leave alone."""
        new = self._env_shell(base)
        new.class_baseline = donor.environment
        held = {(u.section, u.key): u for u in donor.units}
        units: list[EnvUnit] = []
        for section, key, author_ref, canonical_addr in self._env_units(base):
            found = held.get((section, key))
            if found is not None and key not in dirty:
                self._env_copy_unit(new, donor.environment, found)
                units.append(dc_replace(found, author_ref=author_ref))
            else:
                units.append(
                    self._env_run_recorded_unit(
                        new, base, section, key, author_ref, canonical_addr
                    )
                )
        return EnvBaseline(
            environment=self._env_finish(new),
            end_locals=self.local_concepts,
            units=units,
            unit_keys={(u.section, u.key) for u in units},
            concept_count=len(base.concepts.data),
        )

    def build_environment_extend(self, base: Environment, baseline: EnvBaseline):
        """Append to `baseline` the units `base` gained since it was recorded
        (a `select ... as alias` registers a concept; a bundle stamped on
        structure_version survives that). This factory's `local_concepts` must
        BE `baseline.end_locals`. Sound by the delta argument: a unit reads
        only end-state names, and every name already recorded resolves to the
        value the baseline built for it, so an appended unit builds exactly as
        it would have at the end of a full recording."""
        new = baseline.environment
        appended = False
        for section, key, author_ref, canonical_addr in self._env_units(base):
            if (section, key) in baseline.unit_keys:
                continue
            baseline.units.append(
                self._env_run_recorded_unit(
                    new, base, section, key, author_ref, canonical_addr
                )
            )
            baseline.unit_keys.add((section, key))
            appended = True
        if appended:
            # a rowset or filter the new units define adds subset edges
            new.domain_graph = assemble_full_graph(base, self.domain_graph)
            self._env_finish(new)
        baseline.concept_count = len(base.concepts.data)
        return baseline

    def build_environment_delta(self, base: Environment, baseline: EnvBaseline):
        """Materialize this factory's overlay (its `local_concepts`) as
        baseline + delta: replay only the units whose footprint touches a name
        the overlay actually CHANGES relative to the baseline's builds, copy
        the rest. Change propagates: a replayed unit's writes are re-diffed so
        a downstream unit reading them replays too.

        Sound because a unit's result can differ between two materializations
        of one (environment, scoped-join set) only through a `local_concepts`
        lookup — the footprint records exactly those — and because an
        end-state read is deterministic: any name a unit would have built on
        demand resolves to the same value the baseline recorded for it."""
        from trilogy.core.models.build_environment import BuildEnvironment

        overlay = dict(self.local_concepts)
        end = baseline.end_locals
        # Changed = IDENTITY mismatch, never `==`: BuildConcept equality is
        # deliberately weak (name/type/purpose/namespace/grain — it ignores
        # lineage and canonical_name), so two builds of one address can compare
        # equal while carrying different lineage hashes. Identity is exact
        # here: the shared build caches return the baseline's own object
        # whenever the build context truly matches, so a distinct object means
        # a (possibly) different build and the unit replays.
        changed: set[str] = set()
        for name, value in overlay.items():
            if end.get(name) is not value:
                changed.add(name)
        # Working locals: overlay first (its insertion order is what a full
        # build would start from), then the baseline's builds for everything
        # the overlay does not shadow.
        for name, value in end.items():
            self.local_concepts.setdefault(name, value)
        b_env = baseline.environment
        new = BuildEnvironment(
            namespace=b_env.namespace,
            cte_name_map=b_env.cte_name_map,
            scoped_partial_derived=b_env.scoped_partial_derived,
            domain_graph=b_env.domain_graph,
            class_baseline=b_env,
        )
        for unit in baseline.units:
            if changed and not unit.footprint.isdisjoint(changed):
                writes: set[str] = set()
                self._env_writes = writes
                try:
                    self._env_run_unit(
                        new,
                        base,
                        unit.section,
                        unit.key,
                        unit.author_ref,
                        unit.canonical_addr,
                    )
                finally:
                    self._env_writes = None
                for name in writes:
                    if end.get(name) is not self.local_concepts.get(name):
                        changed.add(name)
            else:
                self._env_copy_unit(new, b_env, unit)
        return self._env_finish(new)

    @_build_dispatch.register
    def _(
        self,
        base: (
            TraitDataType
            | EnumType
            | ValidatedType
            | ArrayType
            | StructType
            | MapType
            | ArgBinding
            | Ordering
        ),
    ):
        return base

    @_build_dispatch.register
    def _(self, base: Datasource):
        return self._build_datasource(base)

    def _datasource_local_scope(self, grain: Grain) -> dict[str, BuildConcept]:
        """The local-concept scope a datasource's columns build in. A column
        build is a function of (concept, datasource grain, environment, join
        scope) alone: no select overlay, grouping spec or scope salt reaches
        a datasource factory. So every datasource under this factory that
        declares the same grain shares one scope, exactly as the concept units
        of one materialization share the top factory's, and a derived concept
        that many same-grain sources bind (a shared dedup lineage bound by a
        published target per city) builds once instead of once per source."""
        key = (
            frozenset(grain.components),
            id(grain.where_clause) if grain.where_clause else None,
        )
        scope = self._datasource_scopes.get(key)
        if scope is None:
            scope = self._datasource_scopes[key] = {}
        return scope

    def _build_datasource(self, base: Datasource):
        from trilogy.constants import CONFIG

        use_cache = CONFIG.generation.datasource_build_cache
        ds_key = f"{base.namespace}.{base.name}"
        if use_cache:
            cached_ds = self.datasource_build_cache.get(ds_key)
            if cached_ds is not None:
                return cached_ds
        local_cache = self._datasource_local_scope(base.grain)
        factory = Factory(
            grain=base.grain,
            environment=self.environment,
            local_concepts=local_cache,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=(
                self.grain_build_cache
                if CONFIG.generation.datasource_build_cache
                else None
            ),
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            # collapse merged-away source keys (and mark partial bindings) when
            # building this datasource's columns/grain.
            scoped_joins=self.scoped_joins,
            join_scope=self.join_scope,
        )
        # Filter out columns with undefined concepts (e.g., at max import depth)
        columns = [
            col
            for c in base.columns
            if (col := factory._build_column_assignment(c)) is not None
        ]
        rval = BuildDatasource(
            name=base.name,
            columns=columns,
            address=base.address,
            grain=factory._build_grain(base.grain),
            namespace=base.namespace,
            metadata=base.metadata,
            where=(factory.build(base.where) if base.where else None),
            non_partial_for=(
                factory.build(base.non_partial_for) if base.non_partial_for else None
            ),
            column_level_partial_addresses=set(base.column_level_partial_addresses),
            subset_merge_addresses={
                c.concept.address
                for c in columns
                if c.origin_concept_address in factory.scoped_partial_sources
            },
        )
        if use_cache:
            self.datasource_build_cache[ds_key] = rval
        return rval

    def handle_constant(self, base):
        if (
            isinstance(base, BuildConcept)
            and isinstance(base.lineage, BuildFunction)
            and base.lineage.operator == FunctionType.CONSTANT
        ):
            if base.lineage.arguments[0] is bool:
                return base.lineage.arguments[0]
            return BuildParamaterizedConceptReference(concept=base)
        elif isinstance(base, ConceptRef):
            return self.handle_constant(self.build(base))
        return base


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
