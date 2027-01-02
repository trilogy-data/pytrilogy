"""A built datasource: its columns, grain and partial bindings
(`BuildDatasource`), and a union of them (`BuildUnionDatasource`)."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from functools import reduce

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import Modifier, Purpose
from trilogy.core.models.build.concept import (
    DEFAULT_GRAIN,
    BuildConcept,
    BuildGrain,
    LooseBuildConceptList,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_implication import _pinned_values
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.datasource.datasource import DatasourceMetadata

LOGGER_PREFIX = "[MODELS_BUILD]"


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
    # The column-level ``~`` a statement's WHERE completed
    # (`partial_bridging.decide_heal`): they pad nothing, and still say how a
    # row looks its dimension up.
    healed_addresses: frozenset[str] = frozenset()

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
    def unnamed_keys(self) -> frozenset[str]:
        """Its keys bound `?`: a row of it may name no member. One declared
        nullable has NULL among its members."""
        return frozenset(
            column.concept.address
            for column in self.columns
            if column.optional
            and column.concept.purpose == Purpose.KEY
            and not column.concept.is_nullable
        )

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

    def binds_complete(self, address: str) -> bool:
        """`address in full_concepts`, without building the set."""
        return any(c.concept.address == address and c.is_complete for c in self.columns)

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
        partial = [c.concept for c in self.columns if not c.is_complete]
        if not partial:
            return []
        full = self.full_concepts
        return [c for c in partial if c.address not in full]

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

    def healed_spellings(self, column: BuildColumnAssignment) -> frozenset[str]:
        """`partial_spellings`, of the ``~`` the statement's WHERE completed."""
        return self.healed_addresses & {
            column.concept.address,
            column.origin_concept_address,
        }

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
