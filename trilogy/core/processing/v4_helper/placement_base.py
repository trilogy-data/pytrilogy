"""The records condition placement returns (`ConditionPlacement`,
`PlacementReason`), the scope it reads, and the group reads every
placement step shares: producers, row columns, grouping and the rows a
group's filters already restrict."""

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from functools import cached_property

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
)
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
)

from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    IN_SET_PLAN,
    NESTED_DEPTHS,
)
from .edges import (
    EdgeMap,
)
from .materialized_scan import only_stored_roots
from .models import (
    ConceptAttrs,
    GroupAttrs,
    GroupBucket,
    pairing_keys,
)

_EMITS_GROUP_BY: set[Derivation] = {
    Derivation.AGGREGATE,
    Derivation.GROUP_TO,
}


class PlacementReason(Enum):
    UPSTREAM_MOST = "upstream_most"
    FINAL_RECONVERGENCE = "final_reconvergence"
    FINAL_CROSS_GRAIN_AGGREGATE = "final_cross_grain_aggregate"
    DISCONNECTED_GATE = "disconnected_gate"
    FINAL_UNCOVERED_CONTRIBUTOR = "final_uncovered_contributor"
    CONJUNCTION_RECOMPUTE = "conjunction_recompute"
    # A row atom copied onto a select-phase aggregate that the elected host
    # does not feed, so both siblings aggregate the same filtered population.
    UNCOVERED_GROUPING_HOST = "uncovered_grouping_host"
    # An earlier `then where` stage's row atom delivered as an input filter on
    # a later stage's cross-row computation (its d1 feeder scan or host).
    STAGE_PRECONDITION = "stage_precondition"
    # A row atom over something absent on a region that has a domain,
    # restated at FINAL where the domain's rows join back.
    FINAL_SPAN_DOMAIN = "final_span_domain"
    # A row atom keyed on a pinned value's anchors, restricting the scan the
    # pin is evaluated over to the select's rows.
    PIN_INPUT = "pin_input"
    # A WHERE over a scoped rowset join, applied once on the joined rows that
    # every aggregate over them and FINAL read (`joined_rows`).
    JOINED_ROWS = "joined_rows"


@dataclass(frozen=True)
class ConditionPlacement:
    atom: BoolExpr
    group_ids: tuple[str, ...]
    reason: PlacementReason
    # the scalars handing FINAL the value tested, on rows the atom has not cut
    carried_by: tuple[str, ...] = ()


def _emits_group_by(gid: str, buckets: dict[str, GroupBucket]) -> bool:
    return gid in buckets and buckets[gid].derivation in _EMITS_GROUP_BY


def _reads_post_merge_axis(
    row_inputs: set[str], scoped_join_member_addresses: frozenset[str]
) -> bool:
    """A presence probe or scoped-join member reads the coalesced axis, which
    only exists above the completion merge."""
    return any(
        is_presence_probe(addr) or addr in scoped_join_member_addresses
        for addr in row_inputs
    )


def _reachable_input(
    gid: str,
    lineage_ancestors_graph: nx.DiGraph,
    host_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    group_members: dict[str, set[str]],
) -> set[str]:
    # A group hosts an atom over its OWN outputs only when it decides them per
    # row: a ROOT scan, or a UNION, whose stacked columns each arm renders from
    # its own contributing column (`gen_union` applies the atom in every arm).
    own = (
        set(group_members.get(gid, set()))
        if buckets.get(gid)
        and buckets[gid].derivation in (Derivation.ROOT, Derivation.UNION)
        else set()
    )
    # A ROOT joins its constraint feeders' values onto its rows, but passes
    # none of them on: a group reading the ROOT reaches them only through
    # its other parents (`max(x) by species` beside `min(x) by city, species`).
    root = buckets.get(gid) is not None and buckets[gid].derivation == Derivation.ROOT
    ancestors = nx.ancestors(lineage_ancestors_graph if root else host_graph, gid)
    if not ancestors:
        return own | set(group_members.get(gid, set()))
    reachable: set[str] = set(own)
    for anc in ancestors:
        reachable |= group_members.get(anc, set())
    return reachable


def _producer_groups(
    row_inputs: set[str],
    buckets: dict[str, GroupBucket],
    group_outputs: dict[str, set[str]],
) -> set[str]:
    producer_groups: set[str] = set()
    for addr in row_inputs:
        producers = [gid for gid in buckets if addr in group_outputs[gid]]
        main_producers = [
            gid for gid in producers if buckets[gid].depth_label not in NESTED_DEPTHS
        ]
        producer_groups.update(main_producers or producers)
    return producer_groups


def _is_global(bucket: GroupBucket) -> bool:
    return set(bucket.grain_components) <= {ALL_ROWS_ADDRESS}


def _aggregated_arguments(
    bucket: GroupBucket, environment: BuildEnvironment
) -> set[str] | None:
    """The concepts a GROUP BY group's members aggregate, never their `by`."""
    out: set[str] = set()
    for address in bucket.primary_members:
        concept = environment.concepts.get(address)
        lineage = concept.lineage if concept is not None else None
        if isinstance(lineage, BuildAggregateWrapper):
            lineage = lineage.function
        if lineage is None:
            return None
        out |= {c.address for c in lineage.concept_arguments}
    return out


def _window_reads(concept: BuildConcept | None) -> set[str]:
    lineage = concept.lineage if concept is not None else None
    if isinstance(lineage, BuildNavigationWindowItem):
        return {lineage.content.address}
    return (
        {c.address for c in lineage.arguments}
        if isinstance(lineage, BuildNumberingWindowItem)
        else set()
    )


def _windowed_arguments(
    bucket: GroupBucket, environment: BuildEnvironment
) -> set[str] | None:
    """The values a window's members read along its rows (`lag(max(height))
    over fc` reads the groups by `fc`); none for a numbering of the rows
    themselves (`row_number()`)."""
    reads = [_window_reads(environment.concepts.get(a)) for a in bucket.primary_members]
    return set().union(*reads) if reads and all(reads) else None


def _rows_filtered_by(
    gid: str, chosen: tuple[str, ...], scope: "_PlacementScope", memo: dict[str, bool]
) -> bool:
    """Whether every row `gid` reads passed through a chosen host. An aggregate
    reads the groups producing what it aggregates; any other group its row
    stream, beside aggregate values joined on (which filter nothing)."""
    if gid in chosen:
        return True
    if gid in memo:
        return memo[gid]
    memo[gid] = False
    buckets = scope.buckets
    preds = [p for p in scope.host_graph.predecessors(gid) if p in buckets]
    bucket = buckets[gid]
    arguments = (
        _aggregated_arguments(bucket, scope.environment)
        if bucket.derivation in _EMITS_GROUP_BY
        else (
            _windowed_arguments(bucket, scope.environment)
            if bucket.derivation == Derivation.WINDOW
            else None
        )
    )
    # a re-sum of a partial (`count(x) by *` over `count(x)` per key) reads
    # the partial's rows, never the columns it names
    partials = [
        p
        for p in preds
        if buckets[p].derivation in _EMITS_GROUP_BY
        and buckets[p].depth_label not in NESTED_DEPTHS
    ]
    feeding: list[str] = []
    if arguments:
        # a total's, whichever other group holds the column too
        resummed = {
            p: arguments
            & (_aggregated_arguments(buckets[p], scope.environment) or set())
            for p in partials
            if _is_global(bucket)
            and buckets[p].grain_components == bucket.aggregate_input_grain
        }
        read = arguments.difference(*resummed.values())
        feeding = [
            p
            for p in preds
            if resummed.get(p) or read & set(buckets[p].primary_members)
        ] or partials
    if feeding:
        result = all(_rows_filtered_by(p, chosen, scope, memo) for p in feeding)
    else:
        filtered = [_rows_filtered_by(p, chosen, scope, memo) for p in preds]
        result = any(filtered) and all(
            ok
            or buckets[p].derivation in _EMITS_GROUP_BY
            or buckets[p].depth_label in NESTED_DEPTHS
            for p, ok in zip(preds, filtered)
        )
    memo[gid] = result
    return result


def _aggregate_keys(atom: BoolExpr) -> set[str]:
    """The keys of the aggregates `atom` reads: what FINAL pairs a re-applied
    gate on, none for totals alone."""
    return {
        k
        for c in atom.row_arguments
        if c.is_aggregate
        for k in pairing_keys(c.grain.components)
    }


def _row_columns(atom: BoolExpr) -> set[str]:
    return {c.address for c in atom.row_arguments if not c.is_aggregate}


@contextmanager
def planning_a_set() -> Iterator[None]:
    """A set planned under the WHERE re-applies no gate on its own rows
    (`_unfiltered_filter_streams`)."""
    token = IN_SET_PLAN.set(True)
    try:
        yield
    finally:
        IN_SET_PLAN.reset(token)


def _coalescing_scope(scope: "_PlacementScope") -> bool:
    return scope.scoped_join_member_addresses <= (
        scope.environment.domain_graph.coalescing_relation_members()
    )


@dataclass
class _PlacementScope:
    """What `plan_condition_placements` derives once from the group graph,
    read by each atom's placement."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    buckets: dict[str, GroupBucket]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    keyspace: Keyspace
    scoped_join_key_groups: dict[str, set[str]]
    statement_relation_addresses: frozenset[str]
    scoped_join_member_addresses: frozenset[str]
    d0_group_ids: set[str]
    d1_root_ids: set[str]
    nested_ids: set[str]
    main_lineage: set[str]
    lineage_only: nx.DiGraph
    lineage_ancestors_graph: nx.DiGraph
    host_graph: nx.DiGraph
    # what each group holds and does not compute (`ConceptSets.carried_by`)
    carried: dict[str, frozenset[str]]
    group_members: dict[str, set[str]]
    # primary members, plus the key an unnested element is merged into
    group_outputs: dict[str, set[str]]
    attrs_by_address: dict[str, ConceptAttrs]
    group_own_keys: dict[str, set[str]]
    group_relatable: dict[str, set[str]]
    pin_sealed_relatable: dict[str, set[str]]
    existence_set_producers: set[str]
    subset_sources: set[str]
    # join keys of a side the statement's `subset join`s keep every row of
    kept_side_keys: set[str]
    rowset_final_groups: set[str]
    # groups computing a value some WHERE atom reads
    condition_producers: set[str]

    @cached_property
    def read_only(self) -> frozenset[str]:
        """The derived values the plan reads from a table, as nothing gives
        what they are computed from (`only_stored`)."""
        return only_stored_roots(
            (
                address
                for address, ca in self.attrs_by_address.items()
                if ca.derivation == Derivation.ROOT
            ),
            self.environment,
        )

    def rowset_boundary_deferred(self, gid: str) -> bool:
        return len(self.rowset_final_groups) > 1 and gid in self.rowset_final_groups

    def reachable_input(self, gid: str) -> set[str]:
        return _reachable_input(
            gid,
            self.lineage_ancestors_graph,
            self.host_graph,
            self.buckets,
            self.group_members,
        )

    def reads_pin(self, row_inputs: set[str]) -> bool:
        return any(
            ca.grain_pin_anchors
            for addr in row_inputs
            if (ca := self.attrs_by_address.get(addr)) is not None
        )


def accumulated_atoms_above(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> list[BoolExpr]:
    """Atoms applied at any STRICT ancestor of `gid` that still hold on this
    group's rows. Threaded into the node as `preexisting_conditions` so
    nullable inference (and any later optimizer) knows which rows the parent
    already filtered, without re-emitting the same WHERE on this CTE.

    A standard grouping ancestor applies its atom to the rows it aggregates;
    the groups it emits are filtered only when the atom is decided per group
    (every row arg among the group's own columns). Otherwise a descendant that
    joins those groups back onto a row stream re-admits rows the atom
    rejects, so the atom is not preexisting for it."""
    accumulated: list[BoolExpr] = []
    for anc in nx.ancestors(group_graph, gid):
        if anc == FINAL_NODE_ID:
            continue
        anc_attrs = attrs[anc]
        collapsing = anc_attrs.derivation in GROUPING_DERIVATIONS
        columns = set(anc_attrs.members) | set(anc_attrs.grain_components)
        for atom in anc_attrs.condition_atoms:
            if collapsing and not ({c.address for c in atom.row_arguments} <= columns):
                continue
            if atom not in accumulated:
                accumulated.append(atom)
    return accumulated


def feeder_conditions_implied(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    feeder_gid: str,
    sibling_gid: str,
) -> bool:
    """Whether every row-reducing condition in the feeder's subtree (the atoms at
    it AND at its ancestors) is also applied in the grouping sibling's subtree.

    A redundant fact-rescan feeder can only be dropped in favor of a co-grain
    grouping sibling if the sibling's rows are filtered at least as much;
    otherwise dropping the feeder silently widens the row set. A feeder whose
    parent scan carries a post-aggregate condition the sibling does not apply
    must stay."""
    feeder = list(attrs[feeder_gid].condition_atoms) + accumulated_atoms_above(
        group_graph, attrs, feeder_gid
    )
    if not feeder:
        return True
    sibling = list(attrs[sibling_gid].condition_atoms) + accumulated_atoms_above(
        group_graph, attrs, sibling_gid
    )
    return all(atom in sibling for atom in feeder)
