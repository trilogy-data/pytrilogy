"""The grouping rules' buckets assigned and materialized into the group
graph's nodes and edges."""

from collections import defaultdict
from dataclasses import dataclass, field

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept, BuildGrain

from .constants import (
    DEPENDENCY_EDGE_KINDS,
    FINAL_NODE_ID,
    NESTED_DEPTHS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    add_edge,
    edge_kind,
    edges_of_kind,
    lineage_predecessors,
    lineage_subgraph,
    remove_edge,
)
from .group_graph_base import (
    _BuiltGroups,
    _GroupGraphInputs,
    trace_group_graph,
)
from .group_rule_base import _lineage_reach
from .group_rules import DEFAULT_RULE, GROUPING_RULES
from .joined_rows import host_joined_rows
from .models import (
    ConceptAttrs,
    FinalAssemblyContract,
    GroupAttrs,
    GroupBucket,
)
from .region_domain_feeds import feed_region_domains_to_present_scalars
from .region_domain_streams import split_carried_only_row_streams
from .region_groups import group_by_shown_values
from .region_rows import host_region_rows
from .root_partition import RootPartition, partition_root_demand, trace_buckets


def _assign_groups(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str] = frozenset(),
) -> tuple[dict[str, str], dict[str, GroupBucket]]:
    """Group every concept by dispatching to its derivation's rule.

    Rules run once per derivation, lazily, via an `ensure_assigned` callback:
    a rule that needs another derivation already bucketed (BASIC walks its
    lineage parents to compute a stop-signature and asks for each parent's
    group id) calls `ensure_assigned(parent_derivation)` and that rule runs
    on demand, so no derivation is privileged in the call order."""
    by_derivation: dict[Derivation, list[tuple[str, ConceptAttrs]]] = defaultdict(list)
    for node in concept_graph.nodes:
        a = concept_attrs[node]
        # A non-ROWSET node tagged with a rowset (a presence probe over a
        # rowset member) is an obligation of that rowset's boundary: route it
        # to the rowset rule so it buckets with the boundary group and
        # `resolve_rowset` materializes it pre-merge.
        derivation = Derivation.ROWSET if a.boundary is not None else a.derivation
        by_derivation[derivation].append((node, a))

    assigner = _GroupAssigner(
        concept_graph, concept_edges, concept_attrs, output_addresses, by_derivation
    )
    for derivation in by_derivation:
        assigner.ensure_assigned(derivation)
    return assigner.primary_group, assigner.buckets


@dataclass
class _GroupAssigner:
    """`_assign_groups`' state. A class rather than a closure: a nested
    function that passes itself on is a reference cycle, and one holding the
    whole concept graph until the collector runs."""

    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    output_addresses: frozenset[str]
    by_derivation: dict[Derivation, list[tuple[str, ConceptAttrs]]]
    primary_group: dict[str, str] = field(default_factory=dict)
    buckets: dict[str, GroupBucket] = field(default_factory=dict)
    assigned: set[Derivation] = field(default_factory=set)

    def ensure_assigned(self, derivation: Derivation) -> None:
        if derivation in self.assigned:
            return
        self.assigned.add(derivation)
        rule = GROUPING_RULES.get(derivation, DEFAULT_RULE)
        for bucket in rule(
            self.by_derivation.get(derivation, []),
            self.concept_graph,
            self.concept_edges,
            self.concept_attrs,
            self.primary_group,
            self.ensure_assigned,
            self.output_addresses,
        ):
            self.buckets[bucket.group_id] = bucket
            for member in bucket.primary_node_ids:
                self.primary_group[member] = bucket.group_id


def _lineage_leaf_addresses(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    node: str,
) -> set[str]:
    """Addresses of `node`'s lineage ancestors that have no lineage parent of
    their own: the raw inputs the concept ultimately computes from."""
    return {
        concept_attrs[ancestor].address
        for ancestor in _lineage_reach(
            node, lineage_predecessors, concept_graph, concept_edges
        )
        if not lineage_predecessors(concept_graph, concept_edges, ancestor)
    }


def _fold_rollup_key_dims(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    buckets: dict[str, GroupBucket],
) -> None:
    """Fold a BASIC dim that is purely a function of a ROLLUP/CUBE/GROUPING_SETS
    group's grouping keys into that group, so it is emitted as a column of the
    GROUP BY ROLLUP node and carries the rolled-up key values on the
    subtotal/grand-total rows.

    Otherwise such a dim (``channel <- case chan``) buckets by
    stop-signature/grain into a leaf-grain BASIC group and is joined back to
    the rollup on the raw keys. At a subtotal row the rolled-up key is NULL,
    so the join finds no leaf match and the dim comes back NULL. Such dims are
    already marked nullable for the null-safe assembly join.

    Scoped to non-standard grouping: a standard GROUP BY key is never
    NULL-injected, so a downstream dim computed over the key join is already
    correct and folding there would only churn SQL shape."""
    rollups = [
        (gid, b)
        for gid, b in buckets.items()
        if b.derivation == Derivation.AGGREGATE and b.nulls_grouping_keys
    ]
    if not rollups:
        return
    # Most specific (largest key set) first so a dim folds into the rollup whose
    # keys most tightly cover it.
    rollups.sort(key=lambda kv: (-len(kv[1].grain_components), kv[0]))
    moves: dict[str, str] = {}
    for gid, bucket in buckets.items():
        if bucket.derivation != Derivation.BASIC:
            continue
        for node in bucket.primary_node_ids:
            attrs = concept_attrs[node]
            if attrs.depth_label in NESTED_DEPTHS:
                continue
            # A pure rename is a pseudonym of its source key; the renderer
            # resolves it to the rolled-up key column directly, so it neither
            # needs nor tolerates folding.
            if attrs.is_rename:
                continue
            leaves = _lineage_leaf_addresses(
                concept_graph, concept_edges, concept_attrs, node
            )
            if not leaves:
                continue
            for r_gid, r_bucket in rollups:
                if r_gid == gid or r_bucket.label != bucket.label:
                    continue
                if leaves <= set(r_bucket.grain_components):
                    moves[node] = r_gid
                    break
    for node, target_gid in moves.items():
        src = buckets[primary_group[node]]
        idx = src.primary_node_ids.index(node)
        address = src.primary_members.pop(idx)
        src.primary_node_ids.pop(idx)
        src.member_depths.pop(address, None)
        tgt = buckets[target_gid]
        if node not in tgt.primary_node_ids:
            tgt.add_member(address, node, concept_attrs[node].depth_label)
        primary_group[node] = target_gid
    for gid in [g for g, b in buckets.items() if not b.primary_node_ids]:
        del buckets[gid]


# The group-edge `kind` records the strongest concept-level edge that maps
# to it: lineage > constraint > existence. Lineage means the row stream
# flows along this edge (JOIN partners, demand propagation, sibling-grain
# projection). Constraint means topo ordering for filter pushdown with an
# implied JOIN. Existence means side-channel only (subselect): the source
# must be built and ordered before the consumer, but never JOINed in or
# projected for sibling JOIN keys. When edges collapse, the stronger
# guarantee wins.
_EDGE_KIND_PRIORITY: dict[EdgeKind, int] = {
    EdgeKind.EXISTENCE: 0,
    EdgeKind.CONSTRAINT: 1,
    EdgeKind.LINEAGE: 2,
}


def _materialize_group_graph(
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    buckets: dict[str, GroupBucket],
    partition: RootPartition,
) -> tuple[nx.DiGraph, dict[str, GroupAttrs], EdgeMap]:
    """Realize the in-flight `GroupBucket` map as an nx.DiGraph plus a
    side-table of typed `GroupAttrs` keyed by group id and the typed
    `group_edges` metadata map. The graph holds topology only; downstream
    consumers read per-group state via `attrs[gid]` and edge kinds via
    `group_edges`, getting attribute access + type checking."""
    group_graph: nx.DiGraph = nx.DiGraph()
    group_edges: EdgeMap = {}
    attrs: dict[str, GroupAttrs] = {}
    for gid, bucket in buckets.items():
        attrs[gid] = GroupAttrs.from_bucket(bucket)
        group_graph.add_node(gid)
    _lift_concept_edges(
        group_graph, group_edges, concept_edges, concept_attrs, primary_group, partition
    )
    for gu in _drop_implied_ordering_edges(group_graph, group_edges):
        attrs[gu].feeds_set_past_lineage = True
    return group_graph, attrs, group_edges


def _group_edge_source(
    u: str,
    v: str,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    partition: RootPartition,
) -> str:
    """Root edge routing: when a d1 calc node exists (an aggregate inside a
    WHERE clause), its lineage-feeding roots are duplicated into a second
    ROOT bucket (R_d1). Any root -> d1-subgraph edge sources from R_d1 so
    the d1 calc reads from a pristine scan; root -> anything-else routes
    through the default bucket and inherits its pushed-down WHEREs. With
    `then where` stage-qualified condition labels, each stage has its own
    R_d1; the consuming node's label picks the feeder."""
    gu = primary_group[u]
    d1_feeders = partition.condition_feeders
    if d1_feeders and v in partition.condition_nodes:
        stage = concept_attrs[v].condition_stage
        gu = d1_feeders.get(stage, {}).get(u, gu)
    return gu


def _lift_concept_edges(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    partition: RootPartition,
) -> None:
    """Propagate concept-level edges to the group level. Both `lineage` and
    `constraint` edges become group predecessor relationships: lineage is a
    computational dependency; constraint is a d1->d0 must-be-above ordering.
    Downstream consumers (the strategy walker, condition placement) treat
    both as "this group's outputs must be in the input CTE for the
    consumer". Without constraints a d1 aggregate used in a filter would be
    an island: the filter atom has nowhere to land and the d0 aggregate that
    consumes the filtered rows never gets the d1 group as a parent."""
    for (u, v), ed in concept_edges.items():
        kind = ed.kind
        if kind not in DEPENDENCY_EDGE_KINDS:
            continue
        gu = _group_edge_source(u, v, concept_attrs, primary_group, partition)
        gv = primary_group[v]
        if gu == gv:
            continue
        current = edge_kind(group_edges, gu, gv)
        if current is not None:
            if _EDGE_KIND_PRIORITY[kind] > _EDGE_KIND_PRIORITY[current]:
                group_edges[(gu, gv)].kind = kind
        else:
            add_edge(group_graph, group_edges, gu, gv, kind)


def _drop_implied_ordering_edges(
    group_graph: nx.DiGraph, group_edges: EdgeMap
) -> set[str]:
    """An EXISTENCE edge only orders the subselect source before its consumer.
    When the source group is itself a LINEAGE-descendant of the consumer
    group, that ordering is already implied by lineage and the extra edge is
    a pure back-edge forming a cycle with no new ordering (the gated row arg
    and the existence source's input share one node). Drop those.

    Same for a CONSTRAINT edge: it orders the condition group at or ABOVE the
    group it constrains. When that group is a lineage ANCESTOR of the
    condition group (the condition is computed FROM its rows, which is what
    a scalar BASIC over the shared root becomes when `_d1_calc_subgraph`
    declines to split the condition's roots out), everything at or above
    the condition group is already above it, so the edge adds no ordering,
    only a cycle. The atom lands at the merge instead, which for a
    row-level scalar selects exactly the same conjunction.

    Returns the sources of the EXISTENCE edges dropped: still sets."""
    lineage_sub = lineage_subgraph(group_graph, group_edges)
    set_sources: set[str] = set()
    for gu, gv in edges_of_kind(group_edges, EdgeKind.EXISTENCE, EdgeKind.CONSTRAINT):
        if nx.has_path(lineage_sub, gv, gu):
            if edge_kind(group_edges, gu, gv) == EdgeKind.EXISTENCE:
                set_sources.add(gu)
            remove_edge(group_graph, group_edges, gu, gv)
    return set_sources


def _add_final_node(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    mandatory_list: list[BuildConcept],
) -> None:
    """Attach a single FINAL sink with a merge edge from every group. Added before `_inject_conditions` so a
    cross-arm post-merge filter (which no pre-final group can host) can land on
    it; `_color_phases` colors the merge edges afterward like the rest."""
    group_graph.add_node(FINAL_NODE_ID)
    attrs[FINAL_NODE_ID] = GroupAttrs(
        depth_label=DepthLabel.FINAL,
        final_contract=FinalAssemblyContract(
            output_addresses=frozenset(c.address for c in mandatory_list),
            required_grain=frozenset(
                BuildGrain.from_concepts(mandatory_list).components
            ),
        ),
    )
    for gid in buckets:
        add_edge(group_graph, group_edges, gid, FINAL_NODE_ID, EdgeKind.MERGE)


def _assigned_buckets(
    stmt: _GroupGraphInputs,
) -> tuple[dict[str, str], dict[str, GroupBucket], RootPartition]:
    """Bucket the concepts, partition the root demand and split carried-only
    row streams."""
    primary_group, buckets = _assign_groups(
        stmt.concept_graph,
        stmt.concept_edges,
        stmt.concept_attrs,
        stmt.demand.output_addresses | stmt.condition_arg_addresses,
    )
    _fold_rollup_key_dims(
        stmt.concept_graph,
        stmt.concept_edges,
        stmt.concept_attrs,
        primary_group,
        buckets,
    )
    trace_buckets("buckets assigned", buckets, primary_group)
    partition = partition_root_demand(
        buckets,
        primary_group,
        stmt.concept_graph,
        stmt.concept_edges,
        stmt.concept_attrs,
        stmt.conditions,
        stmt.mandatory_list,
        stmt.environment,
        stmt.datasources,
        stmt.keyspace,
        stmt.demand.rollup_padded,
    )
    split_carried_only_row_streams(
        buckets, primary_group, partition.domains, stmt.keyspace, stmt.environment
    )
    group_by_shown_values(
        buckets,
        stmt.concept_attrs,
        frozenset(c.address for c in stmt.mandatory_list),
        stmt.keyspace,
        stmt.environment,
    )
    trace_buckets("carried-only row streams split", buckets, primary_group)
    return primary_group, buckets, partition


def _materialized_groups(stmt: _GroupGraphInputs) -> _BuiltGroups:
    """The buckets as a group graph with its FINAL sink and hosted joined rows."""
    primary_group, buckets, partition = _assigned_buckets(stmt)
    group_graph, attrs, group_edges = _materialize_group_graph(
        stmt.concept_edges,
        stmt.concept_attrs,
        primary_group,
        buckets,
        partition,
    )
    feed_region_domains_to_present_scalars(
        group_graph, group_edges, attrs, stmt.keyspace, stmt.environment
    )
    trace_group_graph("group graph materialized", group_graph, group_edges, attrs)
    # FINAL must exist before injection so a cross-arm post-merge filter can
    # land on it (no pre-final group can host one); `_color_phases` then colors
    # its merge edges along with the rest.
    _add_final_node(group_graph, group_edges, attrs, buckets, stmt.mandatory_list)
    trace_group_graph("FINAL added", group_graph, group_edges, attrs)
    if host_joined_rows(
        group_graph, group_edges, attrs, buckets, stmt.conditions, stmt.environment
    ):
        trace_group_graph("joined rows hosted", group_graph, group_edges, attrs)
    elif host_region_rows(
        group_graph,
        group_edges,
        attrs,
        buckets,
        stmt.conditions,
        stmt.mandatory_list,
        stmt.keyspace,
        stmt.environment,
    ):
        trace_group_graph("region rows hosted", group_graph, group_edges, attrs)
    return _BuiltGroups(group_graph, group_edges, attrs, buckets)
