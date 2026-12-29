"""A built concept (`BuildConcept`), its grain (`BuildGrain`), what every
built lineage answers (`BuildConceptArgs`), and the concept lists and
arguments read off them."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field, replace
from functools import cached_property
from typing import TYPE_CHECKING, Any, Self

from trilogy.constants import DEFAULT_NAMESPACE, VIRTUAL_CONCEPT_PREFIX
from trilogy.core.constants import ALL_ROWS_ADDRESS, CONCEPT_NODE_PREFIX
from trilogy.core.enums import (
    ZERO_ON_EMPTY_AGGREGATES,
    Derivation,
    FunctionType,
    Granularity,
    Modifier,
    Purpose,
)
from trilogy.core.models.author.concept import Metadata
from trilogy.core.models.core import CONCRETE_TYPES, Addressable, DataTyped

if TYPE_CHECKING:
    from trilogy.core.models.build.conditions import BuildWhereClause
    from trilogy.core.models.build.environment import BuildEnvironment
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
    )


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

    @property
    def alias_arguments(self) -> Sequence[BuildConcept]:
        """The concepts a concept with this lineage is another name for."""
        return []

    @property
    def as_aggregate(self) -> BuildAggregateWrapper | None:
        """This lineage as an aggregate, if it is one."""
        return None

    @property
    def reads_total(self) -> bool:
        """Whether a concept with this lineage is a `by *` aggregate, or a
        value over one: what its `grain.total` says."""
        return any(c.grain.total for c in self.concept_arguments)

    @property
    def concept_arguments_are_sources(self) -> bool:
        """Whether a concept with this lineage derives from its concept
        arguments (a multiselect's are its arms' outputs)."""
        return True

    @property
    def case_filter(self) -> tuple[BuildConcept, BuildWhereClause] | None:
        """`(x, c)` when this, inline, is `x` where `c` holds and NULL
        elsewhere: `case when c then x [else null] end`."""
        return None

    @property
    def concept_filter(self) -> tuple[BuildConcept, BuildWhereClause] | None:
        """`case_filter` of a concept with this lineage, which `x ? c` also
        answers."""
        return self.case_filter

    @property
    def constant_value(self) -> Any:
        """The value a constant concept with this lineage inlines as."""
        raise TypeError(f"{type(self).__name__} is not a constant")

    def canonical_str(self) -> str:
        """`canonical_str_for_hash` of this."""
        return str(self)


def canonical_str_for_hash(arg: Any) -> str:
    """Canonical string repr used for canonical_name hashing.

    Substitutes BuildConcept references with `canonical_address_grain` so that
    two concepts sharing the same canonical lineage (e.g. `year(x_date)` and
    `x_date.year`) hash to the same name, and any virtual concept derived from
    them (e.g. `count(id) by x_date.year` vs `count(id) by year_via_func`)
    inherits that equivalence.
    """
    if isinstance(arg, BuildConceptArgs):
        return arg.canonical_str()
    return str(arg)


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
    aggregate = concept.aggregate_lineage
    return (
        aggregate is not None
        and aggregate.function.operator in GROUPING_IDENTITY_FUNCTIONS
    )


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
    memo: dict[int, bool] | None = None,
) -> bool:
    """`_relevant_uncached`, each concept judged once per `memo`: the
    components of one grain share most of their lineage."""
    if memo is None:
        return _relevant_uncached(concept, other_addresses, {})
    known = memo.get(id(concept))
    if known is None:
        known = memo[id(concept)] = _relevant_uncached(concept, other_addresses, memo)
    return known


def _relevant_uncached(
    concept: BuildConcept,
    other_addresses: set[str],
    memo: dict[int, bool],
) -> bool:
    # A grouping-set identity under ROLLUP/CUBE/GROUPING SETS is part of the
    # pass's row identity: NULL-padding makes the visible dims non-unique, and
    # only the flags disambiguate subtotal/total rows from genuine NULL-key
    # rows. Unlike ordinary aggregates it is never determined by its by-keys.
    aggregate = concept.aggregate_lineage
    if aggregate and aggregate.function.operator in GROUPING_IDENTITY_FUNCTIONS:
        return True
    if concept.is_aggregate and not (aggregate and aggregate.by):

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
            aggregate
            and aggregate.by
            and all(
                c.address in other_addresses
                or not _concept_is_relevant(c, other_addresses, memo)
                for c in aggregate.by
            )
        ):
            return False
    if concept.derivation in (Derivation.UNNEST,):
        return True
    if concept.derivation in (Derivation.BASIC,):
        return any(
            _concept_is_relevant(c, other_addresses, memo)
            for c in concept.concept_arguments
        )
    if concept.derivation == Derivation.WINDOW:
        if all(c in other_addresses for c in concept.grain.components):
            return False
        return any(
            _concept_is_relevant(c, other_addresses, memo)
            for c in concept.concept_arguments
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
    relevance: dict[int, bool] = {}
    for sub in sorted(
        pconcepts, key=lambda c: (len(c.equivalent_addresses), c.address)
    ):
        if not _concept_is_relevant(sub, determinants, relevance):
            continue
        if final & sub.equivalent_addresses:
            continue
        final.add(sub.address)

    # Drop a component the others determine: a key chain (nation.id ->
    # customer.id -> order.id), or a key a table binds beside its grain.
    if environment is not None:
        from trilogy.core.models.build.functional_dependency import joined_fd_closure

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


def _stored_in(
    read: Callable[[object], list[BuildConcept]], items: Iterable[object]
) -> list[BuildConcept]:
    """The columns a written list names (`g in (fun, 9)`); its constants render
    as their values."""
    return [
        c
        for item in items
        for c in read(item)
        if c.derivation != Derivation.CONSTANT
    ]


def get_concept_row_arguments(expr) -> list[BuildConcept]:
    output = []
    if isinstance(expr, BuildConcept):
        output += [expr]

    elif isinstance(expr, BuildConceptArgs):
        output += expr.row_arguments
    elif isinstance(expr, (tuple, list)):
        output += _stored_in(get_concept_row_arguments, expr)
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
    elif isinstance(expr, (tuple, list)):
        output += _stored_in(get_concept_arguments, expr)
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
    # see `Grain.total`; a `BuildConcept` sets it off what its lineage reads
    total: bool = False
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
                where = self.where_clause.conjoined(other.where_clause)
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
        if isinstance(self.lineage, BuildConceptArgs):
            self.pseudonyms.update(arg.address for arg in self.lineage.alias_arguments)
        total = isinstance(self.lineage, BuildConceptArgs) and self.lineage.reads_total
        if self.grain is not None and self.grain.total != total:
            self.grain = replace(self.grain, total=total)

    @property
    def is_aggregate(self) -> bool:
        return self.build_is_aggregate

    @property
    def zero_on_empty(self) -> bool:
        """An aggregate whose value over no rows is 0, not NULL. A sum of
        counts is not: over no groups it is NULL."""
        aggregate = self.aggregate_lineage
        if not aggregate:
            return False
        function = aggregate.function
        return function.operator in ZERO_ON_EMPTY_AGGREGATES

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
    def reads_window(self) -> bool:
        """A window anywhere in this concept's lineage. Read by
        `gather_windows`, which asks it of each concept it reaches, so the
        answer for a whole lineage costs one walk of it."""
        if self.lineage is None:
            return False
        from trilogy.core.models.build.condition_utility import gather_windows

        return bool(gather_windows(self.lineage))

    @cached_property
    def literal_derived(self) -> bool:
        """Generated purely from literals, transitively: ``unnest([1,2])``,
        ``sum(1)``, a window over either. No datasource anywhere in the
        derivation means the value can be produced beside any component without
        a join (these plan as cross joins), so it must not count toward
        disconnection."""
        seen: set[str] = set()
        stack: list[BuildConcept] = [self]
        while stack:
            concept = stack.pop()
            if concept.derivation == Derivation.CONSTANT or concept.address in seen:
                continue
            if concept.derivation == Derivation.ROOT or concept.lineage is None:
                return False
            seen.add(concept.address)
            stack.extend(
                a for a in concept.concept_arguments if isinstance(a, BuildConcept)
            )
        return True

    @cached_property
    def canonical_address_grain(self) -> str:
        return f"{self.canonical_address}@{self.grain!s}"

    @cached_property
    def graph_node(self) -> str:
        """This concept's node name in a planning graph."""
        return f"{CONCEPT_NODE_PREFIX}{self.canonical_address}@{self.grain.str_no_condition}"

    def canonical_str(self) -> str:
        return self.canonical_address_grain

    @property
    def aggregate_lineage(self) -> BuildAggregateWrapper | None:
        return self.lineage.as_aggregate if self.lineage else None

    @property
    def constant_value(self) -> Any:
        assert self.lineage is not None
        return self.lineage.constant_value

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
        aggregate = self.aggregate_lineage
        return aggregate.function.aggregate_rollup_signature if aggregate else None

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
        aggregate = self.aggregate_lineage
        return aggregate.function.aggregate_filtered_rollup if aggregate else None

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

    @cached_property
    def _regrained(self) -> Self | None:
        """This concept at its default grain, None when it already is."""
        # Built grains are compared by components, abstract grains all equal:
        # decide on the components so the common no-op builds no BuildGrain.
        if self.purpose == Purpose.METRIC:
            grain = DEFAULT_GRAIN
            if grain == self.grain:
                return None
        else:
            components = self._default_grain_components()
            if components is None:
                return None
            if self.grain is not None and (
                components == self.grain.components
                or (
                    self.grain.abstract
                    and all(c == ALL_ROWS_ADDRESS for c in components)
                )
            ):
                return None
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
        regrained = self._regrained
        return self if regrained is None else regrained

    @property
    def sources(self) -> list[BuildConcept]:
        """Every concept in this one's lineage, each once, in depth-first order.

        Walked with a visited set: a lineage that reuses a parent along
        several paths (`b <- a + a`, a regression's shared moments) is a DAG,
        and expanding it as a tree costs 2**depth.
        """
        if not self.lineage or not self.lineage.concept_arguments_are_sources:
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
            if item.lineage and item.lineage.concept_arguments_are_sources:
                stack.extend(reversed(item.lineage.concept_arguments))
        return output

    @property
    def concept_arguments(self) -> list[BuildConcept]:
        return self.lineage.concept_arguments if self.lineage else []
