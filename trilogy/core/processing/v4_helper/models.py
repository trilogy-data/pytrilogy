from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass, field
from enum import Enum

from trilogy.constants import MagicConstants
from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    AggregateGroupingMode,
    ComparisonOperator,
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr, BuildComparison
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.nodes import StrategyNode

from .constants import GROUPING_DERIVATIONS, DepthLabel
from .edges import EdgeMap
from .labels import Labelled


def nulls_grouping_keys(mode: AggregateGroupingMode | None) -> bool:
    """Whether a group written with this GROUP BY mode NULLs its own grouping
    keys on some of the rows it emits.

    ROLLUP/CUBE/GROUPING SETS add subtotal and grand-total rows whose rolled-up
    key columns are NULL. Every consumer above such a group must treat those
    keys as unusable: a WHERE, a join axis, or a re-aggregation keyed on them
    silently drops the subtotals. This is the single question the planner
    should ask, never "what does the group id string look like"."""
    return mode is not None and mode.nulls_grouping_keys


def pairing_keys(grain: Iterable[str]) -> frozenset[str]:
    """The columns of a grain: what a parent can be asked to carry and a merge
    can pair on. The all-rows marker in a grain says its value is one row for
    the statement; it is a constant, not a column. Carried like one, it is
    NULL on every row an outer join pads, and a pairing on it drops them."""
    return frozenset(grain) - {ALL_ROWS_ADDRESS}


class JoinedRows(Enum):
    """The groups holding rows several aggregates share: a scoped rowset
    join's (`joined_rows`), or a statement's with its region domains'
    (`region_rows`)."""

    # the rowsets joined, every padded row kept: what a WHERE aggregate over
    # the joined rows reads
    PADDED = "padded_rows"
    # those rows under the WHERE: what the select's aggregates and FINAL read
    HOST = "joined_rows"


class DomainKind(Enum):
    """Where a demanded region's own rows come from."""

    # a ROOT bucket of its own, joined back to the solid row stream
    OWN = "own"
    # the scope sources nothing absent on the region: its row stream is the
    # region's rows
    ROW_STREAM = "row_stream"
    # the rowset boundary whose body padded the region, and nothing the scope
    # derives has to be evaluated on the solid rows
    BOUNDARY = "boundary"
    # an authored coalescing relation (`union join ocust = cid`) unions the
    # region's key, and the union machinery builds it
    RELATION = "relation"
    # the row stream padded with the region's rows is every row the WHERE keeps
    # and holds the region: a domain beside it would read the dimension twice,
    # once to filter the facts and once to join back
    FILTERED = "filtered"
    # the region's rows enter the row stream itself, where it joins their
    # source
    PADDED = "padded"


class RootReason(Enum):
    """Why a set of root columns is sourced as one scan: the reader it is for.

    `root_partition.partition_root_demand` splits a scope's root demand by
    these, and every ROOT group carries the one that made it."""

    # the scope's row stream: what its derivations read together
    ROW_STREAM = "row_stream"
    # a row stream of its own: nothing it feeds meets the others below FINAL
    COMPONENT = "component"
    # single-row values, cross joined onto the keyed plan
    SINGLE_ROW = "single_row"
    # the definition of a semijoin set, read through the side channel only
    EXISTENCE = "existence"
    # attributes of one entity, joined back on its key
    ENTITY = "entity"
    # an extension region's own rows, joined back on its spans
    REGION = "region"
    # a condition stage's population, free of the SELECT side's filters
    CONDITION = "condition"
    # what one BASIC reads, all of it a function of the BASIC's grain
    BASIC_INPUT = "basic_input"


class InputChannel(Enum):
    ROW_STREAM = "row_stream"
    EXISTENCE = "existence"


@dataclass
class GroupInputContract:
    """Logical contract for one parent group feeding one consumer group."""

    parent_group_id: str
    consumer_group_id: str
    # of the consumer's input grain (`GroupAttrs.input_grain`), what this
    # parent can carry: it renders them and the merge plan pairs it on them
    required_grain: frozenset[str] = frozenset()
    # this parent's side of the statement relations tying a rowset parent to
    # its siblings, as far as it can carry it: the consumer sources and pairs
    # on them, and no side is asked to render them
    relation_keys: frozenset[str] = frozenset()
    channel: InputChannel = InputChannel.ROW_STREAM
    may_project_dimension: bool = False

    @property
    def preserve_keys(self) -> frozenset[str]:
        """The carry demand a consumer's sourcing and merge plan read."""
        return self.required_grain | self.relation_keys


@dataclass(frozen=True)
class ExtentOwnership:
    """Where the extension rows of each ``~``-licensed span come from.

    Elected on the group graph before any node is built (see
    ``extent_ownership.elect_extent_owners``) and carried on the FINAL sink's
    attrs, because extent routing is a statement-level decision. A region
    with rows of its own is held by its domain (twin domains each hold the
    spans they share) or the source padding it. The holder's built node is
    stamped with the spans (`StrategyNode.region_spans`), and the holder and
    every group built from a node reading it extend the span with those rows;
    every other group joins on solid keys. A completion's rows are a complete
    source's: whatever pads it holds every member, so no group holds it.
    """

    # each group holding a region's rows (its domain, or the source padding
    # it) -> the spans it holds them on: a leaf, extended by what is built
    # from its node and held everywhere else (`SpanScope.held`)
    holders: dict[str, frozenset[str]] = field(default_factory=dict)

    @property
    def held_spans(self) -> frozenset[str]:
        return frozenset().union(*self.holders.values())

    def holders_of(self, span: str) -> frozenset[str]:
        """Each group holding `span`'s rows: its domains (twins sharing it
        each hold it), or the one source padding a region without one."""
        return frozenset(g for g, spans in self.holders.items() if span in spans)


@dataclass
class FinalAssemblyContract:
    """Logical contract for assembling the FINAL sink.

    Stage 2 owns these semantic requirements: which user-visible concepts the
    final query must expose, and the grain those outputs should be unique at.
    How the contributors pair is the join plan's (`join_plan.plan_final_join`),
    computed over the elected cover. Stage 3 may still skip a physical
    GroupNode when the chosen source already satisfies the contract.
    """

    output_addresses: frozenset[str] = frozenset()
    required_grain: frozenset[str] = frozenset()
    # authored relation members hosted by different groups: the statement's
    # sides recombine through them (`join_plan_identity.authored_axes`)
    authored_axes: frozenset[str] = frozenset()
    deduplicate_to_grain: bool = True


class _HeldKeys:
    """The keys a group holds, read the same way off a bucket and its attrs."""

    derivation: Derivation | None
    grain_components: frozenset[str]
    primary_members: Sequence[str]
    carried_spans: Sequence[str]
    grouping_mode: AggregateGroupingMode
    dim_keys: frozenset[str]
    reason: "RootReason | None"

    @property
    def anchor_keys(self) -> frozenset[str]:
        """A dimension peel's key, a column of its own: the axis the peel joins
        back on, and the grain a scalar reading the peel alone is evaluated
        at (`_anchor_scalars_to_dim_peel_key`). An entity peel and a synthetic
        dimension (`BASIC_INPUT`) are both scans keyed by the dimension."""
        if self.reason in (RootReason.ENTITY, RootReason.BASIC_INPUT):
            return self.dim_keys
        return frozenset()

    @property
    def carried_keys(self) -> tuple[str, ...]:
        """The keys a group holds without computing them, each read off the
        field that says why: the entity key a peel's scalars are anchored to,
        the spans of the regions its rows pair with, and its grain when it
        groups."""
        grain = (
            sorted(pairing_keys(self.grain_components))
            if self.derivation in GROUPING_DERIVATIONS
            else []
        )
        keys = dict.fromkeys([*sorted(self.anchor_keys), *self.carried_spans, *grain])
        return tuple(k for k in keys if k not in self.primary_members)

    @property
    def nulls_grouping_keys(self) -> bool:
        return nulls_grouping_keys(self.grouping_mode)


@dataclass
class GroupAttrs(_HeldKeys, Labelled):
    """Strongly-typed per-group state. Lives in a side dict
    (``dict[str, GroupAttrs]``) keyed by group id rather than on the
    nx.DiGraph node attributes: the graph stays as topology + edge metadata
    only, and downstream consumers get attribute access (and mypy coverage)
    instead of stringly-typed dict lookups.

    ``derivation`` is ``None`` only for the FINAL sink (which has no
    derivation); every real group carries its bucket's derivation."""

    depth_label: DepthLabel
    derivation: Derivation | None = None
    grain_components: frozenset[str] = frozenset()
    label: str = ""
    # See `GroupBucket.boundary`.
    boundary: str | None = None
    # See `GroupBucket.joined_rows`.
    joined_rows: JoinedRows | None = None
    # On a host of region rows: what the regions with no domain carry. The
    # solid scan holds their rows, so it supplies these beside a domain.
    solid_region_columns: frozenset[str] = frozenset()
    primary_members: tuple[str, ...] = ()
    # See `GroupBucket.carried_spans`.
    carried_spans: tuple[str, ...] = ()
    member_depths: dict[str, DepthLabel] = field(default_factory=dict)
    # For an aggregate group, the row grain its inputs must be normalized to
    # before aggregation. This is the grouping grain plus the natural grain of
    # the aggregate arguments.
    aggregate_input_grain: frozenset[str] = frozenset()
    # Members merged onto this group from a coarser-input-grain sibling bucket
    # (count-of-a-key over a finer row stream): render COUNT(DISTINCT ...)
    # instead of dedup-then-COUNT.
    aggregate_distinct_addrs: frozenset[str] = frozenset()
    # See `GroupBucket.aggregate_first_row_grains`.
    aggregate_first_row_grains: dict[str, frozenset[str]] = field(default_factory=dict)
    # Atoms (BoolExpr) applied AT this group. A clause like
    # `state='TN' AND year=2000` is decomposed and each atom finds its own
    # highest-allowed group independently, so a single clause may live at
    # multiple groups, or one group may collect atoms from several clauses.
    condition_atoms: list[BoolExpr] = field(default_factory=list)
    # Conjunctive siblings of an atom hosted here, delivered so an aggregate
    # RECOMPUTE filters its input by the full clause. Kept apart from
    # `condition_atoms`: the builder folds them in only when the group
    # genuinely recomputes over rows (a twin-reused value is read through,
    # and the extra WHERE would resurrect the redundant fact-rescan parent).
    conjunction_atoms: list[BoolExpr] = field(default_factory=list)
    # a BASIC an aggregate reads, taking a default on rows naming no member of
    # a key; and whether a lookup keyed by the member would lose it
    is_member_default: bool = False
    default_lost_in_lookup: bool = False
    # See `GroupBucket.member_key`.
    member_key: BuildConcept | None = None
    # A scalar handing FINAL rows a WHERE atom rejects
    # (`ConditionPlacement.carried_by`): its merge keeps them.
    keeps_rejected_rows: bool = False
    # How this group's GROUP BY is written. Non-STANDARD modes NULL-inject
    # their grouping keys on the subtotal rows they add, which is what
    # `nulls_grouping_keys` exists to ask about.
    grouping_mode: AggregateGroupingMode = AggregateGroupingMode.STANDARD
    # Written from the demand pass's `ConceptSets` once, after injection.
    # Empty tuples until then.
    output_concepts: tuple[str, ...] = ()
    input_concepts: tuple[str, ...] = ()
    # Populated only for FINAL: the logical output/grain contract Stage 3
    # physically satisfies or prunes, and the statement's extent routing.
    final_contract: FinalAssemblyContract | None = None
    extent_ownership: ExtentOwnership | None = None
    # Set on a ROOT group that exists only to carry one extension region's own
    # rows (`region_domains.decide_region_domains`): the region's spans.
    extent_spans: frozenset[str] = frozenset()
    # Of `extent_spans`, the ones bound `?` by some source whose NULL member
    # the domain holds (`region_domain_base._takes_a_value_on_a_null_member`).
    null_member_spans: frozenset[str] = frozenset()
    # a set source whose EXISTENCE edge `_drop_implied_ordering_edges` took
    # (its consumer already reaches it by lineage): still read as a set
    feeds_set_past_lineage: bool = False
    # Set on a single-entity dimension ROOT group: the entity's key(s).
    dim_keys: frozenset[str] = frozenset()
    # Set on a ROOT group, and on a rowset boundary's region domain.
    reason: RootReason | None = None
    # Populated for non-FINAL groups once the sets are written.
    input_contracts: tuple[GroupInputContract, ...] = ()
    # the grain this group's row parents are stitched on; each edge holds the
    # part its parent can carry (`GroupInputContract.required_grain`)
    input_grain: frozenset[str] = frozenset()
    # the keys bridging a dimension to the fact rows: this group sources its
    # row parents with them, and no pairing reads them
    sourcing_keys: frozenset[str] = frozenset()
    # what a dimension parent is projected to beside a shaped sibling, beyond
    # the input grain: the sourcing keys and the grains its siblings' rows
    # already stand at
    projection_grain: frozenset[str] = frozenset()
    # a grouping stage shapes this group's rows: its own, a rowset body's it
    # reads out, or a group's below it. Never projected to a sibling's grain.
    shapes_rows: bool = False
    # the groups this group's merge plan elects to bridge its row parents
    # (`join_plan.elect_bridges`), decided before the build
    bridges: tuple[str, ...] = ()
    # of `bridges`, those elected to key a pairing (`JoinPlan.keying`) that its
    # merge joins whatever the islands
    keying_bridges: frozenset[str] = frozenset()
    # of `bridges`, those its merge joins: each joins two of its plan's
    # islands, or is one of `keying_bridges`
    joined_bridges: tuple[str, ...] = ()
    # Members of the row-preserving input groups this aggregate computes
    # inline: every reader did, so those groups were never built.
    inlined_members: tuple[str, ...] = ()
    # Of an aggregate's members, the ones a same-grain grouping group built
    # before it already outputs: read through that twin, never recomputed.
    twin_reused: frozenset[str] = frozenset()
    # the select keys a pinned value is evaluated on (`grain_pin`)
    grain_pin_anchors: frozenset[str] = frozenset()

    @classmethod
    def from_bucket(cls, bucket: "GroupBucket") -> "GroupAttrs":
        return cls(
            depth_label=bucket.depth_label,
            derivation=bucket.derivation,
            grain_components=bucket.grain_components,
            label=bucket.label,
            boundary=bucket.boundary,
            joined_rows=bucket.joined_rows,
            primary_members=tuple(bucket.primary_members),
            carried_spans=tuple(bucket.carried_spans),
            member_depths=dict(bucket.member_depths),
            aggregate_input_grain=bucket.aggregate_input_grain,
            aggregate_distinct_addrs=frozenset(bucket.aggregate_distinct_addrs),
            aggregate_first_row_grains=dict(bucket.aggregate_first_row_grains),
            grouping_mode=bucket.grouping_mode,
            extent_spans=bucket.extent_spans,
            null_member_spans=bucket.null_member_spans,
            dim_keys=bucket.dim_keys,
            reason=bucket.reason,
            member_key=bucket.member_key,
        )

    @property
    def members(self) -> tuple[str, ...]:
        return (*self.primary_members, *self.carried_keys)

    @property
    def applied_atoms(self) -> list[BoolExpr]:
        """What filters this group's rows: the WHERE's atoms, and its own
        `member_key` test, which is no atom of the WHERE."""
        if self.member_key is None:
            return list(self.condition_atoms)
        named = BuildComparison(
            left=self.member_key,
            right=MagicConstants.NULL,
            operator=ComparisonOperator.IS_NOT,
        )
        return [*self.condition_atoms, named]

    def lacks_unnamed(self, address: str) -> bool:
        """The group naming no member is missing: `address` is read elsewhere."""
        return self.member_key is not None and address not in self.primary_members

    @property
    def row_columns(self) -> frozenset[str]:
        """Every address this group's rows hold: what it reads and outputs,
        plus the all-rows marker, a constant any row can emit."""
        return frozenset(
            {*self.input_concepts, *self.output_concepts, ALL_ROWS_ADDRESS}
        )

    @property
    def emitted_grain(self) -> frozenset[str]:
        """The grain keys this group's rows carry. A grouping group's GROUP BY
        emits its grain. Any other group's grain is where its value is
        computable, which its rows hold only if it reads or outputs those keys:
        `pages_per_session + day_of_week(event_date)` is pageview-grained but
        computed off the aggregates' `(site_key, event_date)` rows."""
        return self.grain_emitted_over(self.row_columns)

    def grain_emitted_over(self, row_columns: frozenset[str]) -> frozenset[str]:
        if self.derivation in GROUPING_DERIVATIONS:
            return self.grain_components
        return self.grain_components & row_columns


@dataclass
class ConceptAttrs(Labelled):
    """Strongly-typed per-concept-node state. Like `GroupAttrs`, lives in a
    side dict (``dict[str, ConceptAttrs]``) keyed by concept-graph node id
    rather than on the nx.DiGraph node attributes: the graph stays as
    topology + edge metadata (``kind``) only, and the stage-2 grouping pipeline
    reads node state with attribute access (and mypy coverage) instead of
    stringly-typed dict lookups.

    ``address`` is the bare concept address; the node id may differ from it
    for any non-blank phase/label (the ``[label]address`` form)."""

    address: str
    label: str
    derivation: Derivation
    purpose: Purpose
    granularity: Granularity
    depth_label: DepthLabel
    grain_components: frozenset[str] = frozenset()
    # None for a non-aggregate concept; otherwise the aggregate's GROUP BY
    # mode, which `partition_aggregates` splits buckets on (one CTE cannot
    # carry both a flat GROUP BY and a GROUP BY ROLLUP).
    grouping_mode: AggregateGroupingMode | None = None
    # the rowset boundary this node is planned inside (`_node_boundary`)
    boundary: str | None = None
    aggregate_input_grain: frozenset[str] = frozenset()
    # True for a COUNT whose argument's value IS the key carrying the
    # aggregate's residual input grain (count of a key, or of a FILTER over a
    # key). Such a count may share a finer-grain sibling input stream by
    # rendering COUNT(DISTINCT ...) instead of dedup-then-COUNT.
    aggregate_distinct_rewritable: bool = False
    # Keys a datasource feeding this aggregate's inputs binds partially: a
    # rewritable count of one cannot share this aggregate's stream.
    aggregate_partial_keys: frozenset[str] = frozenset()
    # the key a COUNT counts (`count(order_id)`), whatever its input grain
    counted_key: str | None = None
    # the aggregate's function, None for any other concept
    aggregate_operator: FunctionType | None = None
    # an aggregate whose `by` is written (`by *`), not the select's grain
    fixed_grain: bool = False
    # the select keys a GRAIN_PIN evaluates on (`grain_pin`); empty otherwise
    grain_pin_anchors: frozenset[str] = frozenset()
    keys: frozenset[str] = frozenset()
    # For a ROOT whose declared keys the query never names: the KEY roots that
    # jointly determine it through the environment's FD closure (a dimension
    # behind a foreign key the fact binds). `keys` is one FD step; this is the
    # chain.
    determining_key_roots: frozenset[str] = frozenset()
    # The determinant sets of the datasources binding this concept as a column
    # (`BuildDatasource.row_determinants`): a table binding a key beside its
    # grain declares it a function of that grain.
    binding_determinants: tuple[frozenset[str], ...] = ()
    # Addresses this concept answers for under another identity (scoped-join
    # canonical collapse, `merge into`): lets grouping relate a property root
    # to its key root when the key was collapsed onto a different address.
    pseudonyms: frozenset[str] = frozenset()
    # For ROOT-leaf concepts only: identifiers of the datasources that bind
    # this concept as an output column. Two roots sharing a binding sit on one
    # physical row stream even when the demanded lineage graph never relates
    # them (a fact FK column aliased beside a fact property has one BASIC per
    # root and no shared consumer).
    datasource_bindings: frozenset[str] = frozenset()
    # every column those datasources bind: two tables sharing one join on it
    datasource_columns: frozenset[str] = frozenset()
    # every datasource those reach through shared keys: `region` and `tree`,
    # through the cities no root of the query names
    joined_datasources: frozenset[str] = frozenset()
    # True for a pure rename (``alias(...)`` lineage), a pseudonym of its
    # source. The renderer resolves it transparently to the source column, so
    # it must not be folded into a rollup group like a genuine transform dim.
    is_rename: bool = False
    # Tagged post-build for a concept that appears ONLY as an existence arg
    # (semijoin RHS) and never as a row arg; `partition_roots` places such a
    # node in its own scan bucket (side-channel subselect source).
    existence_only: bool = False
    # Added only to carry a statement join onto a rowset handle (a mate the
    # statement never names): a join key, not a row the statement demands.
    relation_only: bool = False
    # A materialized aggregate read under a WHERE finer than its grain: the
    # WHERE applies on this root's own scan, so it shares the filter columns'
    # row stream and never splits off as a single row or an entity peel.
    scan_filtered: bool = False
    # An aggregate rolled from a summary at its own grain, coarser than the
    # select's rows: its own scan, joined back on its grain keys.
    coarse_rolled: bool = False
    # A row argument of the statement's WHERE: the WHERE filters every scan
    # of the select's rows, so it co-sources with any root bound beside it.
    where_row_arg: bool = False
    # A key a WHERE aggregate groups by: the gate is paired with the select's
    # rows on it, so it ties the scans of those rows as a row argument does.
    where_gate_key: bool = False

    @property
    def keys_are_conditional_fd(self) -> bool:
        """True when `keys` do NOT functionally determine this concept's value.

        An empty-grain FILTER virtual renders as `CASE WHEN pred THEN content
        END`, which varies with predicate inputs the keys never capture, and
        collapses only in a one-row group (`filter_collapses_to_grain`).
        Nothing may be PROVEN through such a
        concept's keys; it can still ride a grouping via the lineage-parents
        rule once its content and predicate inputs are all determined."""
        return not self.grain_components and self.derivation == Derivation.FILTER


@dataclass(frozen=True)
class PlanFront:
    """A plan's concept graph and keyspace: what it reads before it groups.
    Read-only once built, so a rowset's witness and its body's plan share one
    (`V4History.plan_fronts`)."""

    concept_graph: nx.DiGraph
    concept_attrs: dict[str, ConceptAttrs]
    concept_edges: EdgeMap
    keyspace: Keyspace


# (build env id, mandatory addresses, conditions, staged conditions, roots)
PlanFrontKey = tuple[int, tuple[str, ...], str, str, tuple[str, ...]]


@dataclass
class BuildInfo:
    """Result bundle for discovery: the raw concept graph, the grouped graph,
    per-group attributes, and the materialized StrategyNode produced by
    walking the group graph."""

    concept_graph: nx.DiGraph = field(default_factory=nx.DiGraph)
    group_graph: nx.DiGraph = field(default_factory=nx.DiGraph)
    group_attrs: dict[str, GroupAttrs] = field(default_factory=dict)
    concept_attrs: dict[str, ConceptAttrs] = field(default_factory=dict)
    # Typed edge-metadata side maps, one per graph above (the graphs themselves
    # carry only topology).
    concept_edges: EdgeMap = field(default_factory=dict)
    group_edges: EdgeMap = field(default_factory=dict)
    strategy_node: StrategyNode | None = None
    keyspace: Keyspace = field(default_factory=Keyspace)
    # Why the plan failed, when a group built nothing that something needed.
    unbuilt_reason: str | None = None

    def copy(self) -> "BuildInfo":
        """Only the strategy node is mutated downstream; the graphs and
        attribute maps are read-only after build and shared."""
        return BuildInfo(
            concept_graph=self.concept_graph,
            group_graph=self.group_graph,
            group_attrs=self.group_attrs,
            concept_attrs=self.concept_attrs,
            concept_edges=self.concept_edges,
            group_edges=self.group_edges,
            strategy_node=self.strategy_node.copy() if self.strategy_node else None,
            keyspace=self.keyspace,
            unbuilt_reason=self.unbuilt_reason,
        )


@dataclass
class GroupBucket(_HeldKeys, Labelled):
    """In-flight working state for one group while we're assembling
    `group_graph`. Once all groups are populated, fields are unpacked onto the
    final nx node as attributes.

    ``label`` is the sub-graph this bucket belongs to. Empty string is
    the outer query; non-empty (e.g. ``"q5_results"``) is a rowset's
    inner sub-graph. The grouping pipeline partitions per-label so
    inner and outer BASICs at compatible grain don't merge into one
    bucket and form a group-level cycle through the rowset boundary."""

    depth_label: DepthLabel
    derivation: Derivation
    grain_components: frozenset[str]
    # primary members and carried spans are concept ADDRESSES, which is what downstream
    # strategy assembly cares about. primary_node_ids holds the matching
    # concept-graph node ids (which differ from addresses for any non-blank
    # phase/label), keyed parallel to primary_members.
    primary_members: list[str] = field(default_factory=list)
    primary_node_ids: list[str] = field(default_factory=list)
    # Spans of the extension regions this scan's rows pair with, riding it as
    # join columns: a region's domain and the scans beside it
    # (`region_domain_streams.carry_region_spans`).
    carried_spans: list[str] = field(default_factory=list)
    member_depths: dict[str, DepthLabel] = field(default_factory=dict)
    label: str = ""
    # Optional disambiguator for rules that produce multiple buckets sharing
    # the (label, derivation, depth, grain) tuple, e.g. BASIC's signature
    # split, which can land two co-grain buckets with disjoint upstream
    # sources. Empty string for rules that don't need it.
    discriminator: str = ""
    # The rowset a ROWSET bucket is the boundary of; None for any other.
    boundary: str | None = None
    # Set on the groups `joined_rows` and `region_rows` mint; None otherwise.
    joined_rows: JoinedRows | None = None
    # Grain to normalize this aggregate's inputs to before aggregating.
    aggregate_input_grain: frozenset[str] = frozenset()
    # Rowsets an aggregate's arguments read from: the rows it is computed over.
    populations: frozenset[str] = frozenset()
    # Member addresses to render COUNT(DISTINCT ...), merged in from a
    # coarser-input-grain sibling whose dedup folds into the aggregate.
    aggregate_distinct_addrs: set[str] = field(default_factory=set)
    # Members of a ROLLUP/CUBE/GROUPING SETS pass whose input stream repeats
    # their rows (two facts joined below the one pass), mapped to the grain
    # whose first row each reads.
    aggregate_first_row_grains: dict[str, frozenset[str]] = field(default_factory=dict)
    # SEMANTICS of this group's GROUP BY, as opposed to `discriminator`, which
    # only exists to keep distinct buckets at distinct group ids. Ask
    # `nulls_grouping_keys`, never the id string.
    grouping_mode: AggregateGroupingMode = AggregateGroupingMode.STANDARD
    extent_spans: frozenset[str] = frozenset()
    null_member_spans: frozenset[str] = frozenset()
    dim_keys: frozenset[str] = frozenset()
    reason: RootReason | None = None
    # The key whose members alone this aggregate reads: a row naming none has
    # no value to default (`member_rows`).
    member_key: BuildConcept | None = None

    def add_member(self, address: str, node_id: str, depth: DepthLabel) -> None:
        self.primary_members.append(address)
        self.primary_node_ids.append(node_id)
        self.member_depths[address] = depth

    def drop_members(self, indices: Collection[int]) -> None:
        """Drop the members at `indices`; their depths stay readable."""
        if not indices:
            return
        kept = [i for i in range(len(self.primary_members)) if i not in indices]
        self.primary_members = [self.primary_members[i] for i in kept]
        self.primary_node_ids = [self.primary_node_ids[i] for i in kept]

    @property
    def group_id(self) -> str:
        grain_key = "|".join(sorted(self.grain_components)) or "∅"
        label_prefix = f"[{self.label}]" if self.label else ""
        suffix = f":{self.discriminator}" if self.discriminator else ""
        return (
            f"grp:{label_prefix}{self.derivation.value}:{self.depth_label.value}:"
            f"{grain_key}{suffix}"
        )


@dataclass(frozen=True)
class ConceptSets:
    """What the demand pass states for each non-FINAL group: the columns it
    emits, the columns it reads, and the anchors its pinned values evaluate
    on. The rehome, condition injection and the next pass's FINAL spine read
    these; they are written onto the groups only by the pass after injection."""

    outputs: dict[str, frozenset[str]] = field(default_factory=dict)
    inputs: dict[str, frozenset[str]] = field(default_factory=dict)
    pin_anchors: dict[str, frozenset[str]] = field(default_factory=dict)

    def outputs_of(self, gid: str) -> frozenset[str]:
        return self.outputs.get(gid, frozenset())

    def inputs_of(self, gid: str) -> frozenset[str]:
        return self.inputs.get(gid, frozenset())

    def row_columns(self, gid: str) -> frozenset[str]:
        """`GroupAttrs.row_columns` as stated: what the group reads and emits."""
        return self.inputs_of(gid) | self.outputs_of(gid) | {ALL_ROWS_ADDRESS}

    def carried_by(self, gid: str, bucket: GroupBucket) -> frozenset[str]:
        """What the group holds that it does not compute: what it is stated to
        emit, else (a group minted since the sets were stated) its keys."""
        if outputs := self.outputs.get(gid):
            return outputs - set(bucket.primary_members)
        return frozenset(bucket.carried_keys)
