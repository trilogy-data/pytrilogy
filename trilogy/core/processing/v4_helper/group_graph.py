"""Stage 2: collapse the concept graph into compatible-concept groups and
append a single FINAL sink.

Pipeline:
    assign groups via per-derivation grouping rules ->
    partition the root demand by reader (`root_partition`) ->
    carry grain keys -> wire group-level lineage edges ->
    inject condition clauses -> color edges by pre/post-condition phase ->
    attach FINAL sink

The assignment pass is one uniform loop: each derivation's rule in
`group_rules.GROUPING_RULES` produces its buckets. The rule decides whether
to merge by equality (the default, keying on `(depth_label, grain)`) or by
some other relation (BASIC merges by grain subset; ROOT collapses to a
single bucket). No derivation is privileged in the orchestrator.
"""

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from functools import cached_property

from trilogy.constants import logger
from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.author import UnionSelectLineage
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    BuildDatasource,
    BuildGrain,
    BuildRowsetItem,
    BuildWhereClause,
    handle_content,
    is_grouping_identity,
    rowset_of,
    rowsets_read_by,
)
from trilogy.core.models.build_environment import (
    BuildEnvironment,
)
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing import plan_trace
from trilogy.core.processing.condition_utility import args_holding_on_absent
from trilogy.core.processing.functional_dependency import (
    joined_fd_closure,
    reads_select_grain,
    strict_fd_closure,
    strict_fd_determines,
    strict_fd_determines_all,
)
from trilogy.core.processing.node_generators.presence_probe import is_presence_probe

from .concept_graph import (
    _statement_scoped_relation_members,
    computed_origin_relation_members,
)
from .condition_placement import (
    PlacementReason,
    plan_condition_placements,
)
from .constants import (
    DEPENDENCY_EDGE_KINDS,
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    NESTED_DEPTHS,
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
    EdgePhase,
)
from .edges import (
    EdgeMap,
    add_edge,
    dependency_subgraph,
    edge_kind,
    edges_of_kind,
    feeds_only_sets,
    lineage_edges,
    lineage_predecessors,
    lineage_subgraph,
    only_a_set,
    remove_edge,
)
from .extent_ownership import (
    elect_extent_owners,
)
from .functional_dependency import (
    concept_attr_fd_determines,
)
from .group_behaviors import Behavior, behavior_for
from .group_rules import DEFAULT_RULE, GROUPING_RULES, _lineage_reach
from .join_plan import (
    authored_axes,
    carryable,
    final_predecessors,
    merge_axes,
    row_identity,
)
from .joined_rows import host_joined_rows, joined_rows_group
from .models import (
    ConceptAttrs,
    ConceptSets,
    FinalAssemblyContract,
    GroupAttrs,
    GroupBucket,
    GroupInputContract,
    InputChannel,
    RootReason,
    pairing_keys,
)
from .projection import (
    iter_row_lineage,
    rollup_padded_keys,
)
from .region_domains import (
    detach_final_span_domain_producers,
    feed_region_domains_to_present_scalars,
    key_aggregates_apart,
    split_carried_only_row_streams,
)
from .root_partition import RootPartition, partition_root_demand, trace_buckets

_REGRAFTABLE_DERIVATIONS: set[Derivation] = {
    Derivation.BASIC,
    Derivation.WINDOW,
}


def _leaf_inputs(
    starts: Iterable[str], primaries: set[str], lineage_parents: dict[str, set[str]]
) -> set[str]:
    """The first non-primary lineage ancestors of the primaries in `starts`:
    the columns a group actually consumes for them. Walks through primaries
    computed inside the group (a primary whose lineage arg is another primary,
    such as a chained rename) so the demand bottoms out on real inputs, not
    intermediates."""
    leaves: set[str] = set()
    for c in starts:
        stack = list(lineage_parents.get(c, set()))
        seen: set[str] = set()
        while stack:
            p = stack.pop()
            if p in seen:
                continue
            seen.add(p)
            if p in primaries:
                stack.extend(lineage_parents.get(p, set()))
            else:
                leaves.add(p)
    return leaves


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
    _drop_implied_ordering_edges(group_graph, group_edges)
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


def _drop_implied_ordering_edges(group_graph: nx.DiGraph, group_edges: EdgeMap) -> None:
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
    row-level scalar selects exactly the same conjunction."""
    lineage_sub = lineage_subgraph(group_graph, group_edges)
    for gu, gv in edges_of_kind(group_edges, EdgeKind.EXISTENCE, EdgeKind.CONSTRAINT):
        if nx.has_path(lineage_sub, gv, gu):
            remove_edge(group_graph, group_edges, gu, gv)


def _statement_relation_addresses(environment: BuildEnvironment) -> frozenset[str]:
    """Endpoints of query-scoped join declarations and global `merge union`s:
    the relations whose completion merge can null-extend a side in this
    query. Global identity merges are excluded; they pair INNER and never
    null-extend.
    Computed-origin merges (which DO null-extend) are widened in per-query
    row-level statements by `plan_condition_placements`, not here: with a
    grouping contributor the completion merge sits below the aggregate and a
    FINAL-deferred side WHERE would filter aggregated rows."""
    return frozenset(
        addr
        for e in environment.domain_graph.edges
        if e.null_extends
        for addr in (e.source, e.target)
    )


def _inject_conditions(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    sets: ConceptSets,
    conditions: list[BuildWhereClause],
    demand: "Demand",
    staged_conditions: list[BuildWhereClause] | None,
    keyspace: Keyspace,
) -> set[str]:
    """Apply the typed condition-placement plan to the mutable group attrs."""
    condition_group_ids: set[str] = set()
    placements = plan_condition_placements(
        group_graph,
        group_edges,
        buckets,
        conditions,
        demand.mandatory_list,
        demand.environment,
        keyspace,
        demand.environment.scoped_join_key_groups,
        demand.concept_attrs,
        demand.null_extending_relations,
        staged_conditions,
        sets,
    )
    if plan_trace.active():
        plan_trace.record(
            "condition placements",
            plan_trace.PlacementStep(
                placements=[
                    plan_trace.PlacementTrace(
                        atom=plan_trace.expression(p.atom),
                        groups=list(p.group_ids),
                        reason=p.reason.value,
                    )
                    for p in placements
                ]
            ),
        )
    for placement in placements:
        for gid in placement.group_ids:
            if placement.atom not in attrs[gid].condition_atoms:
                attrs[gid].condition_atoms.append(placement.atom)
            # A conjunction-coverage copy is tagged so the builder can strip
            # it from a twin-reused aggregate at build time; its host is
            # already colored by the sibling atom that put it in play. A stage
            # precondition likewise leaves phase coloring to the atom's own
            # UPSTREAM_MOST placement: it is an input filter on a d1 side
            # channel, not a gate host.
            if placement.reason is PlacementReason.CONJUNCTION_RECOMPUTE:
                if placement.atom not in attrs[gid].conjunction_atoms:
                    attrs[gid].conjunction_atoms.append(placement.atom)
                continue
            if placement.reason is PlacementReason.STAGE_PRECONDITION:
                continue
            condition_group_ids.add(gid)
    detach_final_span_domain_producers(group_graph, group_edges, buckets, placements)
    return condition_group_ids


def _virtual_filter_scoped_columns(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    d1_gid: str,
) -> set[str]:
    """Columns already scoped by a `?` virtual-filter (`count(x ? a > b)`)
    downstream of `d1_gid`. Such a predicate is the user's per-aggregate
    selector; its source columns sit in `root_d1` only to feed that CASE-WHEN,
    so a raw outer filter on those columns must NOT be propagated onto the
    shared scan: doing so re-narrows a sibling aggregate that deliberately
    omits the predicate."""
    addr_to_nodes: dict[str, list[str]] = {}
    for nid, ca in concept_attrs.items():
        addr_to_nodes.setdefault(ca.address, []).append(nid)
    scoped: set[str] = set()
    for desc in nx.descendants(group_graph, d1_gid):
        if attrs[desc].derivation != Derivation.FILTER:
            continue
        for addr in attrs[desc].primary_members:
            for nid in addr_to_nodes.get(addr, []):
                for parent in lineage_predecessors(concept_graph, concept_edges, nid):
                    scoped.add(concept_attrs[parent].address)
    return scoped


def _propagate_raw_filters_to_d1_roots(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    datasource_columns: list[frozenset[str]],
) -> set[str]:
    """A `root_d1` bucket is a pristine DUPLICATE of a main fact scan, split off
    so a d1 calc reads rows untouched by *sibling* WHERE atoms: a
    WHERE-referenced cross-row computation gates at POPULATION scope, ignoring
    its peers in the clause (dual-scope contract; `where f = 1 and sum(z) by x
    > 5` gates on the unfiltered sums).

    The exception is a GROUP-ATOMIC atom: one whose every row arg is
    functionally determined by the grouping grain of EVERY cross-row d1
    aggregate reading the scan. Such an atom keeps or drops whole groups, so
    the population and filtered values coincide, and NOT propagating it leaks
    physical artifacts (an `sk is not null` atom on the aggregates' by-key,
    left unpropagated, leaves a NULL-sk population group that rides the final
    merge into a spurious all-NULL output row). Mirrors
    `_where_is_group_atomic` in where_scope_normalization.

    Additional gates, each still required: (a) root_d1 feeds no existence
    source (propagating cycles the CTE graph); (b) some single datasource
    carries BOTH the atom's columns and root_d1's scan columns (an item-dim avg
    is never narrowed by a sales-grain date filter); (c) a
    `?`-virtual-filter-scoped predicate is the user's per-aggregate selector
    and stays off the shared scan; (d) a d1 WINDOW/GROUP_TO downstream blocks
    propagation entirely: atomicity for a window is partition-key
    containment, and partition keys are not visible on the bucket. Returns the
    root_d1 gids that gained atoms."""
    existence_sources = {u for u, _ in edges_of_kind(group_edges, EdgeKind.EXISTENCE)}
    main_roots = _filtered_main_roots(group_graph, attrs)
    touched: set[str] = set()
    for d1_gid in _d1_root_gids(group_graph, attrs):
        reach = nx.descendants(group_graph, d1_gid) | {d1_gid}
        if reach & existence_sources:
            continue
        cross_row_grains = _d1_cross_row_grains(attrs, reach - {d1_gid})
        if cross_row_grains is None:
            continue
        scan_cols = _d1_scan_columns(
            set(attrs[d1_gid].primary_members), datasource_columns
        )
        if not scan_cols:
            continue
        filter_scoped = _virtual_filter_scoped_columns(
            group_graph, attrs, concept_graph, concept_edges, concept_attrs, d1_gid
        )
        for m_gid in main_roots:
            for atom in attrs[m_gid].condition_atoms:
                if not _atom_reaches_d1_scan(
                    atom, scan_cols, filter_scoped, cross_row_grains, concept_attrs
                ):
                    continue
                if atom not in attrs[d1_gid].condition_atoms:
                    attrs[d1_gid].condition_atoms.append(atom)
                    touched.add(d1_gid)
    return touched


def _d1_root_gids(group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs]) -> list[str]:
    return [
        gid
        for gid in group_graph.nodes
        if gid in attrs and attrs[gid].depth_label == DepthLabel.ROOT_D1
    ]


def _filtered_main_roots(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs]
) -> list[str]:
    return [
        gid
        for gid in group_graph.nodes
        if gid in attrs
        and attrs[gid].derivation == Derivation.ROOT
        and attrs[gid].depth_label == DepthLabel.ROOT
        and attrs[gid].condition_atoms
    ]


def _d1_cross_row_grains(
    attrs: dict[str, GroupAttrs], downstream: set[str]
) -> list[set[str]] | None:
    """The grouping grains of the d1 aggregates below a root_d1, or None when
    a d1 WINDOW/GROUP_TO blocks propagation."""
    cross_row_grains: list[set[str]] = []
    for desc in downstream:
        desc_attrs = attrs.get(desc)
        if desc_attrs is None or desc_attrs.depth_label != DepthLabel.D1:
            continue
        if desc_attrs.derivation in (Derivation.WINDOW, Derivation.GROUP_TO):
            return None
        if desc_attrs.derivation == Derivation.AGGREGATE:
            cross_row_grains.append(set(desc_attrs.grain_components))
    return cross_row_grains


def _d1_scan_columns(
    d1_members: set[str], datasource_columns: list[frozenset[str]]
) -> frozenset[str]:
    """The datasource that supplies the MOST of root_d1's inputs is the table
    the d1 aggregate actually scans (an item-level avg scans the item
    table, not the fact, even though they share the `item.id` join key).
    Propagate a raw filter only when its columns live in THAT table;
    otherwise a filter on the fact wrongly narrows an item-level avg.
    Requiring all d1_members in one table fails for joined dim attributes
    that aren't base columns, so pick the best-overlap table instead."""
    scan_cols: frozenset[str] = frozenset()
    best = 0
    for cols in datasource_columns:
        overlap = len(d1_members & cols)
        if overlap > best:
            best = overlap
            scan_cols = cols
    return scan_cols


def _atom_reaches_d1_scan(
    atom: BoolExpr,
    scan_cols: frozenset[str],
    filter_scoped: set[str],
    cross_row_grains: list[set[str]],
    concept_attrs: dict[str, ConceptAttrs],
) -> bool:
    row_args = {a.address for a in atom.row_arguments}
    if not row_args <= scan_cols:
        return False
    # A `?` virtual-filter downstream already scopes this predicate
    # per-aggregate; propagating it to the shared scan would narrow a
    # sibling aggregate that omits it.
    if row_args and row_args <= filter_scoped:
        return False
    # Group-atomicity: every row arg FD by every downstream d1
    # aggregate's grouping grain, so whole groups drop and the
    # population value is unchanged. A non-atomic peer must never
    # narrow a population gate's input (dual-scope contract).
    return all(
        concept_attr_fd_determines(concept_attrs, grain, arg)
        for grain in cross_row_grains
        for arg in row_args
    )


def _scan_columns(ds: BuildDatasource, environment: BuildEnvironment) -> frozenset[str]:
    """The addresses `ds` holds as this plan's concept, not a namesake: a
    select-pinned value is not the column persisting it (`grain_pin`)."""
    out: set[str] = set()
    for c in ds.output_concepts:
        planned = environment.concepts.get(c.address)
        if planned is None or planned.canonical_address == c.canonical_address:
            out.add(c.address)
    return frozenset(out)


def _color_phases(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    condition_group_ids: set[str],
) -> None:
    """Mark each edge as `pre_condition` or `post_condition`. Any edge from a
    condition-bearing group (or any descendant of one) is post-condition;
    everything earlier is pre-condition."""
    downstream: set[str] = set(condition_group_ids)
    for cgid in condition_group_ids:
        downstream |= nx.descendants(group_graph, cgid)
    for (u, v), attrs in group_edges.items():
        attrs.phase = (
            EdgePhase.POST_CONDITION if u in downstream else EdgePhase.PRE_CONDITION
        )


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


def _grain_determines(
    environment: BuildEnvironment,
    determinants: frozenset[str],
    targets: frozenset[str],
) -> bool:
    """Every key of `targets` is a function of `determinants` together."""
    if not determinants or not targets:
        return False
    return strict_fd_determines_all(environment, determinants, targets)


def _offered_at_grain(
    offered: set[str], fact: "GroupFacts", environment: BuildEnvironment
) -> set[str]:
    """What a BASIC step offers FINAL: a column of rows finer than its grain
    would put those rows under it (a class by species carrying the trees'
    `tree_id` holds one row per tree, #972); FINAL reads it off the rows."""
    if fact.derivation != Derivation.BASIC or not fact.grain:
        return offered
    determined = strict_fd_closure(environment, fact.grain)
    if not all(_declared_at(environment, determined, addr) for addr in fact.primary):
        return offered
    return offered & (fact.primary | determined)


def _offered_to_final(
    offered: set[str], fact: "GroupFacts", environment: BuildEnvironment
) -> set[str]:
    """What a group offers FINAL of the columns it can carry. A value an
    aggregate's input read is not one it groups by: FINAL reads it off the
    rows it describes."""
    if fact.derivation in GROUPING_DERIVATIONS:
        return offered & (fact.primary | fact.grain)
    return _offered_at_grain(offered, fact, environment)


def _siblings(group_graph: nx.DiGraph, gid: str, succ: str) -> list[str]:
    """The groups feeding `succ` beside `gid`."""
    return [
        pred
        for pred in group_graph.predecessors(succ)
        if pred not in (gid, FINAL_NODE_ID)
    ]


def _declared_at(
    environment: BuildEnvironment, determined: frozenset[str], addr: str
) -> bool:
    """A member whose own grain sits in `determined` (a select-grain value has
    none)."""
    concept = environment.concepts.get(addr)
    if concept is None or reads_select_grain(concept):
        return False
    keys = concept.grain.components if concept.grain else set()
    return bool(keys) and keys <= determined


def _rows_at_grain(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, "GroupFacts"],
    gid: str,
) -> bool:
    """A row step's rows are one per its grain when it reads only groups."""
    parents = lineage_predecessors(group_graph, group_edges, gid)
    return bool(parents) and all(
        facts[p].derivation in GROUPING_DERIVATIONS for p in parents
    )


def _stored_columns(environment: BuildEnvironment) -> frozenset[str]:
    """Every address some datasource binds as a column of this plan."""
    return frozenset().union(
        *(_scan_columns(ds, environment) for ds in environment.datasources.values())
    )


def _source_asked_root_keys(
    attrs: dict[str, GroupAttrs], environment: BuildEnvironment
) -> None:
    """A ROOT asked to carry a stored key its rows determine, held by no table
    beside its outputs, sources it: a lookup keeps its rows (`tree_id` ->
    `genus` through species, for a reader stitched on genus to a value by
    genus), and a scan cannot be widened through a join after the fact. A key
    its own tables bind is widened in place; a derived key (a spine, a merged
    name) is computed where it is read; a region domain pairs on its spans
    alone."""
    asked: dict[str, set[str]] = defaultdict(set)
    for group in attrs.values():
        for contract in group.input_contracts:
            asked[contract.parent_group_id] |= contract.required_grain
    tables = [_scan_columns(ds, environment) for ds in environment.datasources.values()]
    stored = frozenset().union(*tables)
    for gid, keys in asked.items():
        root = attrs[gid]
        if root.derivation != Derivation.ROOT or root.extent_spans:
            continue
        outputs = set(root.output_concepts)
        missing = sorted(
            key
            for key in keys - outputs
            if key in stored
            and (concept := environment.concepts.get(key)) is not None
            and concept.purpose == Purpose.KEY
            and concept.derivation == Derivation.ROOT
            # a table beside the outputs that binds it widens to it in place
            and not any(key in t and outputs <= t for t in tables)
            and strict_fd_determines(environment, outputs, key)
        )
        if missing:
            root.output_concepts = (*root.output_concepts, *missing)


def _refresh_final_contract(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    demand: "Demand",
) -> None:
    if FINAL_NODE_ID not in attrs:
        return
    mandatory_list = demand.mandatory_list
    environment = demand.environment
    output_addresses = demand.output_addresses
    # A bare axis-member projection (every output is a member of a scoped
    # join-key relation) has no dedup grain of its own: the output IS the
    # joined relation row-by-row, so a same-key fan-out (two this-year weeks
    # matching one next-year store) must survive into the result. Deduping to
    # the members' combined "grain" would collapse those rows to distinct key
    # pairs.
    scoped_members = environment.all_scoped_join_group_members()
    axis_only_projection = bool(scoped_members) and all(
        concept.address in scoped_members for concept in mandatory_list
    )
    # ...and only when some relation has BOTH sides projected: the row-by-row
    # contract is the author pairing the sides themselves. A SOLE projected
    # member of its relation is the unified axis, the coalesce of the domains,
    # deduped to the output grain.
    # A set-op rowset's member is no such side: its rows differ only by the
    # synthetic arm key, and a set op's projection is its distinct tuples.
    if axis_only_projection:
        row_sides = {
            concept.address for concept in mandatory_list if not _set_op_member(concept)
        }
        axis_only_projection = any(
            len({canonical, *members} & row_sides) >= 2
            for canonical, members in environment.scoped_join_key_groups.items()
        )
    # ...and a WHERE FINAL tests carries its columns at their own grain: when
    # every side's rows are just its projected member, those columns add only
    # rows the dedup to the outputs removes (`year` per sale line beside
    # `ticket`).
    groups = final_predecessors(group_graph, attrs)
    authored = authored_axes(groups, attrs, environment, demand.relation_edge_members)
    if axis_only_projection and attrs[FINAL_NODE_ID].condition_atoms:
        axes = merge_axes(groups, attrs, mandatory_list, authored)
        axis_only_projection = not all(
            row_identity(group_graph, attrs, gid, groups, axes, environment)
            <= output_addresses
            for gid in groups
        )
    attrs[FINAL_NODE_ID].final_contract = FinalAssemblyContract(
        output_addresses=output_addresses,
        required_grain=frozenset(BuildGrain.from_concepts(mandatory_list).components),
        authored_axes=authored,
        deduplicate_to_grain=not axis_only_projection,
    )


def _set_op_member(concept: BuildConcept) -> bool:
    lineage = concept.lineage
    return isinstance(lineage, BuildRowsetItem) and isinstance(
        lineage.rowset.select, UnionSelectLineage
    )


def row_parents(group_graph: nx.DiGraph, group_edges: EdgeMap, gid: str) -> list[str]:
    """`gid`'s parents that feed it rows, not a subselect."""
    return [
        pred
        for pred in group_graph.predecessors(gid)
        if pred != FINAL_NODE_ID
        and edge_kind(group_edges, pred, gid) != EdgeKind.EXISTENCE
    ]


# The condition-phase row streams an UNNEST or a WINDOW is never built over.
_SKIPPED_CONDITION_STREAMS: dict[Derivation | None, tuple[Derivation, ...]] = {
    Derivation.UNNEST: (Derivation.BASIC, Derivation.FILTER, Derivation.WINDOW),
    Derivation.WINDOW: (Derivation.WINDOW,),
}


def read_row_parents(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> list[str]:
    """The row parents `gid` is built over: an UNNEST or a WINDOW skips a
    condition-phase row stream, whose rows the condition already narrowed.
    One whose value an atom `gid` applies reads is kept when another atom
    thinned `gid`'s rows: the WHERE-scope rank ranks every row, and computed
    inline it would rank only the rows kept."""
    skipped = _SKIPPED_CONDITION_STREAMS.get(attrs[gid].derivation, ())
    gated = {
        arg.address for atom in attrs[gid].condition_atoms for arg in atom.row_arguments
    }
    return [
        pgid
        for pgid in row_parents(group_graph, group_edges, gid)
        if not (
            attrs[pgid].depth_label == DepthLabel.D1
            and attrs[pgid].derivation in skipped
            and not (
                gated & set(attrs[pgid].primary_members)
                and _thinned_past(group_graph, attrs, gid, pgid)
            )
        )
    ]


def _thinned_past(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str, twin: str
) -> bool:
    """An atom outside `twin`'s lineage filters the rows `gid` reads. One
    reading the twin's value is the gate itself, tested after."""
    twin_side = nx.ancestors(group_graph, twin) | {twin}
    twin_values = set(attrs[twin].primary_members)
    return any(
        not {arg.address for arg in atom.row_arguments} & twin_values
        for other in (nx.ancestors(group_graph, gid) | {gid}) - twin_side
        if other in attrs
        for atom in attrs[other].condition_atoms
    )


def _consumer_required_input_grain(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    rows_pair_facts: bool = False,
) -> frozenset[str]:
    # A UNION stacks its arms; its grain names every arm's key and no arm can
    # carry another's, so it requires no input grain of them.
    if attrs[gid].derivation == Derivation.UNION:
        return frozenset()
    # A group's own derived output can be a grain component (a filter/rowset
    # concept whose identity IS its grain). Parents can't supply it; requiring
    # it as an input grain forces a parent to re-derive the concept (e.g. a
    # filter's per-row CASE at a merge that lacks the aggregate arg). Drop it.
    grain: set[str] = set(attrs[gid].grain_components) - set(attrs[gid].primary_members)
    row_preds = row_parents(group_graph, group_edges, gid)
    if _over_grouped_rows(attrs, gid, row_preds):
        grain = set()
    filtered = sum(attrs[p].derivation == Derivation.FILTER for p in row_preds)
    for pred in row_preds:
        # beside paired facts, a row derivation on its own slice joins the
        # rest on its grain, as an aggregate parent does
        sliced_row_derivation = (
            rows_pair_facts
            and attrs[pred].derivation == Derivation.BASIC
            and len(row_preds) > 1
            and bool(attrs[pred].grain_components)
        )
        if (
            attrs[pred].derivation in GROUPING_DERIVATIONS
            or attrs[pred].derivation == Derivation.ROWSET
            or sliced_row_derivation
        ):
            # A pred whose row stream reaches this consumer through a GROUPING
            # descendant pred that grouped the axis away has no such axis at
            # this merge: requiring it resurrects the raw pred as a parent CTE
            # beside the descendant, and the two share no joinable key (rollup
            # over union-joined rowsets: the raw `r` rowset beside the rollup
            # aggregate, whose ROLLUP grain is `channel` only). The
            # descendant's own grain, declared below on its own iteration, is
            # the merge axis.
            pred_grain = set(attrs[pred].grain_components)
            axis_grouped_away = any(
                other != pred
                and pred in nx.ancestors(group_graph, other)
                and attrs[other].derivation in GROUPING_DERIVATIONS
                and not (pred_grain <= set(attrs[other].output_concepts))
                for other in row_preds
            )
            if axis_grouped_away:
                continue
            grain |= pred_grain
        elif (
            attrs[gid].derivation in GROUPING_DERIVATIONS
            and len(row_preds) > 1
            and (
                attrs[pred].derivation == Derivation.UNNEST
                or (attrs[pred].derivation == Derivation.FILTER and filtered > 1)
            )
        ):
            # an unnest beside the rows it expands pairs with them on their
            # identity; on the grouping key alone, every row of a group meets
            # every element (`Unnest.coarse_pair_overcounts`). So do two
            # filtered row streams (`Rows.coarse_pair_squares`)
            grain |= attrs[gid].aggregate_input_grain
    return pairing_keys(grain)


def _over_grouped_rows(
    attrs: dict[str, GroupAttrs], gid: str, row_preds: Iterable[str]
) -> bool:
    """A BASIC whose every input a grouping parent outputs is computed on that
    parent's rows: its own grain (`store.sk` of `store.id as sid`) is no key
    of them (`sid` over an aggregate grouped by `store.id`)."""
    if attrs[gid].derivation != Derivation.BASIC:
        return False
    grouped = set().union(
        *(
            attrs[p].output_concepts
            for p in row_preds
            if attrs[p].derivation in GROUPING_DERIVATIONS
        )
    )
    return bool(grouped) and set(attrs[gid].input_concepts) <= grouped


# Consumers that JOIN their row parents (vs. stack/expand them). Only these need
# a bridge join key declared; UNION arms stack and UNNEST/RECURSIVE expand, so a
# shared key there is not a join condition.
_ROW_JOIN_CONSUMER_DERIVATIONS: set[Derivation] = {
    Derivation.AGGREGATE,
    Derivation.WINDOW,
    Derivation.GROUP_TO,
    Derivation.BASIC,
}


def _transitive_lineage_ancestors(
    seeds: frozenset[str], lineage_parents: dict[str, set[str]]
) -> set[str]:
    """All addresses reachable upward from `seeds` through concept lineage."""
    ancestors: set[str] = set()
    stack = list(seeds)
    while stack:
        addr = stack.pop()
        for parent in lineage_parents.get(addr, ()):
            if parent not in ancestors:
                ancestors.add(parent)
                stack.append(parent)
    return ancestors


def _shared_row_parent_join_keys(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    key_addresses: frozenset[str],
    lineage_parents: dict[str, set[str]],
) -> frozenset[str]:
    """Keys carried by >=2 row-stream parents of `gid` that bridge a fixed-grain
    dimension CTE to the fact scan: the join key their merge must use. A
    dimension derived from the source of the consumer's grouping key
    (`top_orders <- rank(order)` over the `order`-bearing fact) is its own CTE
    whose only link to the fact rows is that shared source key. Without
    declaring it, `_consumer_required_input_grain` yields only the consumer
    grain (which the fact parent lacks) and the merge degrades to ON 1=1.

    A key counts only when it is BOTH a lineage ancestor of the consumer's own
    grouping grain (the column the group key is derived from) AND not held by
    any parent as that parent's own grain. A grain-owning parent is the
    canonical dimension at the key and folds with the others, and a key
    unrelated to the grouping grain is co-carried by plain projections of a
    common scan; declaring either as a sourcing key over-constrains
    sourcing."""
    if attrs[gid].derivation not in _ROW_JOIN_CONSUMER_DERIVATIONS:
        return frozenset()
    rows = row_parents(group_graph, group_edges, gid)
    if len(rows) < 2:
        return frozenset()
    grain_ancestors = _transitive_lineage_ancestors(
        attrs[gid].grain_components, lineage_parents
    )
    if not grain_ancestors:
        return frozenset()
    counts: dict[str, int] = defaultdict(int)
    grain_owners: set[str] = set()
    for pred in rows:
        for addr in attrs[pred].output_concepts:
            counts[addr] += 1
            if addr in attrs[pred].grain_components:
                grain_owners.add(addr)
    return frozenset(
        addr
        for addr, n in counts.items()
        if n >= 2
        and addr in grain_ancestors
        and addr in key_addresses
        and addr not in grain_owners
    )


def _rowset_relation_keys(
    row_parents: list[str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    input_grain: frozenset[str],
) -> frozenset[str]:
    """The statement relations tying a rowset row parent to its siblings.

    `count(rs2.oid)` by `name` under `subset join rs2.cid = customer_id` reads
    `name` off a customers scan and `oid` off the rowset: neither is the other's
    key, and the declared relation is their only link. Without it the sibling
    projects `name` alone and the merge cross-joins. Only a relation reaching a
    ROOT concept: two rowsets pair through their own handles. A `union join`
    counts only when the consumer's input grain holds its coalesced axis
    (`_aggregate_axis_members`)."""
    if len(row_parents) < 2:
        return frozenset()
    rowsets = frozenset().union(*(_group_rowsets(attrs[pred]) for pred in row_parents))
    if not rowsets:
        return frozenset()
    statement = _statement_scoped_relation_members(environment)
    coalescing = environment.domain_graph.coalescing_relation_members()
    keys: set[str] = set()
    for relation in environment.scoped_join_relations():
        if not relation & statement or (
            relation & coalescing and not relation & input_grain
        ):
            continue
        concepts = [
            c for addr in relation if (c := environment.concepts.get(addr)) is not None
        ]
        if any(c.derivation == Derivation.ROOT for c in concepts) and any(
            rowset_of(c) in rowsets for c in concepts
        ):
            keys |= relation
    return frozenset(keys)


def _group_rowsets(group: GroupAttrs) -> frozenset[str]:
    """The rowset a ROWSET group is the boundary of; empty for any other."""
    return frozenset() if group.boundary is None else frozenset({group.boundary})


def _edge_relation_keys(
    relation_keys: frozenset[str],
    parent: GroupAttrs,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The side of a consumer's statement relations one row parent sources: a
    rowset its own handles, any other parent the members no rowset feeds
    (`subset join rs2.cid = customer_id` asks the rowset for `rs2.cid` and the
    customers scan for `customer_id`). A member it already outputs it carries
    either way."""
    own = _group_rowsets(parent)
    return frozenset(
        key
        for key in relation_keys
        if key in parent.output_concepts
        or (
            (
                rowsets := rowsets_read_by(
                    c for c in [environment.concepts.get(key)] if c is not None
                )
            )
            <= own
            and bool(rowsets) == bool(own)
        )
    )


GroupedRowMemo = dict[str, tuple[frozenset[str], bool] | None]


def _grouped_row_grain(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    memo: GroupedRowMemo,
) -> frozenset[str] | None:
    """The grain a row parent computed off aggregates is one row per, which a
    row-grain sibling must carry to pair with it; None when no aggregate
    feeds it. Off aggregates alone it is theirs (`ay / ax` over two
    aggregates by `cls` is one row per `cls`, whatever grain the BASIC group
    was labelled at); a row parent whose outputs a grouped parent also
    supplies (`cls` beside `avg(y) by cls`) is read off that one. Off other
    rows too it is the group's own (a `case` over `cls` rows and `avg(y) by
    cls`, at `species`). `memo` is shared across one pass; a group still
    being walked (a malformed cycle) reads as None."""
    found = _grouped_rows(group_graph, group_edges, attrs, gid, memo)
    return found[0] if found else None


def reads_grouped_rows_only(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    memo: GroupedRowMemo,
) -> bool:
    """`gid` is built off aggregates alone, so its rows are one per their
    grain and carry no row parent's columns (`_grouped_row_grain`)."""
    found = _grouped_rows(group_graph, group_edges, attrs, gid, memo)
    return found is not None and found[1]


def _grouped_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    memo: GroupedRowMemo,
) -> tuple[frozenset[str], bool] | None:
    if gid in memo:
        return memo[gid]
    memo[gid] = None
    memo[gid] = _walk_grouped_rows(group_graph, group_edges, attrs, gid, memo)
    return memo[gid]


def _walk_grouped_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    memo: GroupedRowMemo,
) -> tuple[frozenset[str], bool] | None:
    if attrs[gid].derivation in GROUPING_DERIVATIONS:
        return attrs[gid].grain_components, True
    if attrs[gid].derivation != Derivation.BASIC:
        return None
    parents = [p for p in row_parents(group_graph, group_edges, gid) if p in attrs]
    found = {
        p: _grouped_rows(group_graph, group_edges, attrs, p, memo) for p in parents
    }
    grouped = {p: f for p, f in found.items() if f is not None}
    if not grouped:
        return None
    supplied = frozenset().union(*(attrs[p].output_concepts for p in grouped))
    reads = set(attrs[gid].input_concepts)
    if any(
        not supplied.issuperset(reads.intersection(attrs[p].output_concepts))
        for p in parents
        if p not in grouped
    ):
        return attrs[gid].grain_components, False
    return (
        frozenset().union(*(grain for grain, _ in grouped.values())),
        all(pure for _, pure in grouped.values()),
    )


def _consumer_sibling_grains(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    grouped_grains: GroupedRowMemo,
) -> frozenset[str]:
    """The grains `gid`'s row parents already stand at, which a dimension
    parent beside them is projected to rather than asked to carry: the grain
    of any parent computed off aggregates, and the spans of any region
    domain. No pairing reads them; they only fix the projection."""
    rows = row_parents(group_graph, group_edges, gid)
    # A non-grouping consumer pairing a GROUPING row parent (a population
    # aggregate at grain G) with row-grain siblings reads the sibling at G
    # (`sum(z) by x + w`: the w rows project to x before the sum joins).
    grouping_parent_grain: frozenset[str] = frozenset()
    if attrs[gid].derivation not in GROUPING_DERIVATIONS and len(rows) >= 2:
        grouping_parent_grain = frozenset().union(
            *(
                _grouped_row_grain(
                    group_graph, group_edges, attrs, pred, grouped_grains
                )
                or frozenset()
                for pred in rows
            )
        )
    domain_spans: frozenset[str] = frozenset().union(
        *(attrs[pred].extent_spans for pred in rows)
    )
    return pairing_keys(grouping_parent_grain | domain_spans)


def _rowset_body_shapes_rows(
    handle: BuildRowsetItem, environment: BuildEnvironment
) -> bool:
    """A rowset's body groups or windows its rows when any of its columns does."""
    for addr in handle.rowset.derived_concepts:
        content = handle_content(environment.concepts.get(addr))
        if content is not None and any(
            c.derivation in GROUPING_DERIVATIONS for c in iter_row_lineage(content)
        ):
            return True
    return False


def _shapes_rows_here(group: GroupAttrs, environment: BuildEnvironment) -> bool:
    if group.derivation in GROUPING_DERIVATIONS:
        return True
    if group.derivation != Derivation.ROWSET:
        return False
    handles = {
        concept.lineage.rowset.name: concept.lineage
        for addr in group.members
        if (concept := environment.concepts.get(addr)) is not None
        and isinstance(concept.lineage, BuildRowsetItem)
    }
    return any(
        _rowset_body_shapes_rows(handle, environment) for handle in handles.values()
    )


def _refresh_shapes_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> None:
    """Mark each group whose rows a grouping stage shapes: its own, a rowset
    body's it reads out, or that of any group its rows flow from. A condition
    an aggregate answers filters the rows it constrains; it does not shape them."""
    for gid in (g for g in nx.topological_sort(group_graph) if g in attrs):
        attrs[gid].shapes_rows = _shapes_rows_here(attrs[gid], environment) or any(
            attrs[pred].shapes_rows
            for pred in lineage_predecessors(group_graph, group_edges, gid)
            if pred in attrs
        )


def shape_through_bridges(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    order: Sequence[str],
) -> None:
    """A group whose merge plan elects a shaped bridge holds that bridge's
    rows (q64: a rowset across a `union join`), and so does every group its
    rows flow to. `order` is the build order, which puts a bridge before its
    consumer though no edge does."""
    bridged: set[str] = set()
    for gid in (g for g in order if g in attrs):
        if any(b in attrs and attrs[b].shapes_rows for b in attrs[gid].bridges) or (
            bridged & set(lineage_predecessors(group_graph, group_edges, gid))
        ):
            bridged.add(gid)
            attrs[gid].shapes_rows = True


def _channel_contracts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> tuple[GroupInputContract, ...]:
    """Each parent edge's channel, before any edge's keys are read."""
    input_grain = attrs[gid].input_grain
    contracts = []
    for pred in sorted(group_graph.predecessors(gid)):
        if pred == FINAL_NODE_ID or pred not in attrs:
            continue
        is_existence = edge_kind(group_edges, pred, gid) == EdgeKind.EXISTENCE
        contracts.append(
            GroupInputContract(
                parent_group_id=pred,
                consumer_group_id=gid,
                channel=(
                    InputChannel.EXISTENCE if is_existence else InputChannel.ROW_STREAM
                ),
                may_project_dimension=(
                    bool(input_grain)
                    and not is_existence
                    and attrs[pred].derivation not in GROUPING_DERIVATIONS
                ),
            )
        )
    return tuple(contracts)


def _refresh_input_contracts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    demand: "Demand",
    rows_pair_facts: bool = False,
) -> None:
    environment = demand.environment
    key_addresses = demand.key_addresses
    lineage_parents = demand.lineage_parents
    grouped_grains: GroupedRowMemo = {}
    consumers = [
        gid for gid in group_graph.nodes if gid != FINAL_NODE_ID and gid in attrs
    ]
    _refresh_shapes_rows(group_graph, group_edges, attrs, environment)
    # every grain and channel first: what a parent can carry reads its own
    # input grain, and the rows it is stitched on (`GroupAttrs.joined_on`)
    for gid in consumers:
        attrs[gid].input_grain = _consumer_required_input_grain(
            group_graph, group_edges, attrs, gid, rows_pair_facts
        )
        attrs[gid].input_contracts = _channel_contracts(
            group_graph, group_edges, attrs, gid
        )
    for gid in consumers:
        input_grain = attrs[gid].input_grain
        # a bridge widens the consumer's sourcing and fixes the projection; no
        # pairing reads it
        sourcing_keys = _shared_row_parent_join_keys(
            group_graph, group_edges, attrs, gid, key_addresses, lineage_parents
        )
        attrs[gid].sourcing_keys = sourcing_keys
        relation_keys = _rowset_relation_keys(
            row_parents(group_graph, group_edges, gid),
            attrs,
            environment,
            attrs[gid].aggregate_input_grain,
        )
        attrs[gid].projection_grain = sourcing_keys | _consumer_sibling_grains(
            group_graph, group_edges, attrs, gid, grouped_grains
        )
        attrs[gid].input_contracts = tuple(
            (
                replace(
                    contract,
                    required_grain=carryable(
                        group_graph,
                        attrs,
                        contract.parent_group_id,
                        input_grain,
                        environment,
                    ),
                    relation_keys=carryable(
                        group_graph,
                        attrs,
                        contract.parent_group_id,
                        _edge_relation_keys(
                            relation_keys, attrs[contract.parent_group_id], environment
                        ),
                        environment,
                    ),
                )
                if contract.channel == InputChannel.ROW_STREAM
                else contract
            )
            for contract in attrs[gid].input_contracts
        )


@dataclass
class GroupFacts:
    primary: set[str]
    grain: frozenset[str]
    derivation: Derivation | None
    behavior: Behavior
    native_grain: frozenset[str] = frozenset()

    def regrain(self, grain: frozenset[str]) -> None:
        """Re-anchor the rows this group emits, declared and native alike."""
        self.grain = grain
        self.native_grain = grain


@dataclass
class GroupIOPlan:
    capability: dict[str, set[str]] = field(default_factory=dict)
    outputs: dict[str, set[str]] = field(default_factory=dict)
    inputs: dict[str, set[str]] = field(default_factory=dict)

    @classmethod
    def for_groups(cls, group_graph: nx.DiGraph) -> "GroupIOPlan":
        return cls(
            capability={gid: set() for gid in group_graph.nodes},
            outputs={gid: set() for gid in group_graph.nodes},
            inputs={gid: set() for gid in group_graph.nodes},
        )


def _lineage_parents_by_address(
    concept_edges: EdgeMap, concept_attrs: dict[str, ConceptAttrs]
) -> dict[str, set[str]]:
    lineage_parents: dict[str, set[str]] = {}
    for u, v in lineage_edges(concept_edges):
        u_addr = concept_attrs[u].address
        v_addr = concept_attrs[v].address
        lineage_parents.setdefault(v_addr, set()).add(u_addr)
    return lineage_parents


def _source_grain_by_address(
    concept_graph: nx.DiGraph, concept_attrs: dict[str, ConceptAttrs]
) -> dict[str, frozenset[str]]:
    source_grain: dict[str, frozenset[str]] = {}
    for node in concept_graph.nodes:
        address = concept_attrs[node].address
        grain = concept_attrs[node].grain_components
        if grain:
            source_grain[address] = frozenset(grain)
    return source_grain


def _build_group_facts(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    buckets: dict[str, GroupBucket],
) -> dict[str, GroupFacts]:
    facts: dict[str, GroupFacts] = {}
    for gid in group_graph.nodes:
        a = attrs[gid]
        facts[gid] = GroupFacts(
            primary=set(a.primary_members),
            grain=frozenset(a.grain_components),
            derivation=a.derivation,
            behavior=behavior_for(a.derivation),
        )
    for gid, bucket in buckets.items():
        facts[gid].native_grain = facts[gid].behavior.native_grain(
            bucket, concept_graph, concept_edges, concept_attrs
        )
    return facts


def _grouping_output_contributors(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    rides: dict[str, frozenset[str]],
    gid: str,
) -> list[str]:
    """`gid`'s lineage predecessors that sit on a grouping output: the grouping
    groups themselves plus any group already established as riding one. ROOT
    predecessors never qualify: they carry raw fact columns the grouped rows do
    not have."""
    return [
        pred
        for pred in lineage_predecessors(group_graph, group_edges, gid)
        if pred in rides
    ]


_GLOBAL_GRAIN = frozenset({ALL_ROWS_ADDRESS})


def _extend_grouping_output_rides(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    lineage_parents: dict[str, set[str]],
    rides: dict[str, frozenset[str]],
) -> bool:
    """One pass: mark every non-grouping group whose whole input demand is met
    by grouping-output contributors as riding that grouping grain, re-anchoring
    its grain when it was pinned finer. Returns whether anything changed."""
    changed = False
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID or gid in rides:
            continue
        if (
            fact.derivation == Derivation.ROOT
            or fact.derivation in GROUPING_DERIVATIONS
        ):
            continue
        leaves = _leaf_inputs(fact.primary, fact.primary, lineage_parents)
        if not leaves:
            continue
        contributors = _grouping_output_contributors(
            group_graph, group_edges, rides, gid
        )
        grains = {rides[pred] for pred in contributors}
        # a global aggregate is one row that broadcasts onto any grain
        if len(grains) > 1:
            grains -= {_GLOBAL_GRAIN}
        if len(grains) != 1:
            continue
        grouping_grain = next(iter(grains))
        covered = set(grouping_grain) | _GLOBAL_GRAIN
        for pred in contributors:
            covered |= facts[pred].primary
        if not leaves <= covered:
            continue
        rides[gid] = grouping_grain
        changed = True
        if not fact.grain <= grouping_grain:
            fact.regrain(grouping_grain)
    return changed


def _apply_grouping_parent_grain_overrides(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    lineage_parents: dict[str, set[str]],
) -> None:
    """Correct non-grouping groups that compute pointwise over grouping parents.

    Iterated to a fixed point because a *chained* named intermediate reaches the
    grouping output one bucket further out than the one-hop spelling: `parent <-
    case when level = 0 then category end` over `level <- grouping(category) +
    grouping(class)` consumes `level`, a primary of a sibling BASIC rather than
    of the ROLLUP itself, so `parent` only reads as pointwise-over-the-rollup
    once that sibling has been marked. Left pinned at its key-transitive fact
    grain, `parent` keeps a redundant fact rescan alive through parent election,
    and that rescan INNER JOINs back onto the ROLLUP rows on their NULL-injected
    grouping keys, fanning every subtotal row out. Each pass only adds to
    `rides`, so this terminates.

    A rowset boundary is a fixed-grain barrier too: a projection computed
    pointwise over its handles emits the boundary's rows, so a grain pinned
    outside that identity (the coalesced axis of a scoped join over the
    handles) re-anchors to it rather than deduplicating the rows to the axis
    and re-joining the boundary for every other column."""
    rides: dict[str, frozenset[str]] = {
        gid: fact.grain
        for gid, fact in facts.items()
        if gid != FINAL_NODE_ID
        and fact.grain
        and (
            fact.derivation in GROUPING_DERIVATIONS
            or fact.derivation == Derivation.ROWSET
        )
    }
    while _extend_grouping_output_rides(
        group_graph, group_edges, facts, lineage_parents, rides
    ):
        pass


def _anchor_scalars_to_dim_peel_key(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    attrs: dict[str, GroupAttrs],
    region_join_keys: frozenset[str],
) -> None:
    """A BASIC reading only a dim-peel scan runs on that scan's rows, one per
    entity key, whatever grain its own lineage pins.

    `upper(address.state)` beside `sum(net_paid) by customer.sk` peels `state`
    onto a `customer -> address` scan keyed by `customer.sk`, while the scalar
    stays pinned at `address.sk`, which the FINAL merge never names. Left
    there it cannot carry the entity key and joins its siblings keyless.

    A region's span riding hidden on a solid fact scan (`region_join_keys`)
    is not the scan's key: `status` over the orders scan carrying
    `customer_id` for the domain stays at the order grain, or it cannot carry
    `amount` for the WHERE and is joined to its own parent on the span."""
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID or fact.derivation != Derivation.BASIC:
            continue
        parents = lineage_predecessors(group_graph, group_edges, gid)
        keys = {
            attrs[pred].anchor_keys - region_join_keys
            for pred in parents
            if facts[pred].derivation == Derivation.ROOT
        }
        if len(keys) != 1 or len(parents) != sum(
            facts[pred].derivation == Derivation.ROOT for pred in parents
        ):
            continue
        key = next(iter(keys))
        if key and not fact.grain <= key:
            fact.regrain(key)


def _grouping_lineage_ancestors(
    gid: str,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
) -> set[str]:
    """The grouping groups `gid` reads directly or through BASIC groups."""
    out: set[str] = set()
    seen: set[str] = set()
    stack = [gid]
    while stack:
        node = stack.pop()
        for pred in lineage_predecessors(group_graph, group_edges, node):
            if pred in seen:
                continue
            seen.add(pred)
            if facts[pred].derivation in GROUPING_DERIVATIONS:
                out.add(pred)
            elif facts[pred].derivation == Derivation.BASIC:
                stack.append(pred)
    return out


def _widen_window_grain_to_grouping_parent(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    environment: BuildEnvironment,
) -> None:
    """A WINDOW runs pointwise over its parent's rows; it never reduces grain.
    Its bucket grain is the partition-by key, which can be coarser than the
    rows it actually emits: a `rank() over (partition by g1)` over a `sum() by
    rollup g1, g2` produces one row per rollup row (grain g1, g2), not one per
    g1. Left at the partition grain, the window node exposes only g1, so the
    FINAL merge joins it back to the dims on that single non-unique key and
    fans out the ROLLUP subtotal rows. Widen to the grouping parent's grain so
    the window carries the full join key; a ROLLUP parent's grouping() flags
    are part of that key, the only thing telling a subtotal row from a NULL
    key's detail row. A window ordering by a scalar over the aggregate
    (`coalesce(sum(x), 0)`) reads the grouping group through that BASIC."""
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID or fact.derivation != Derivation.WINDOW:
            continue
        grouping_grains = {
            facts[pred].grain
            | {
                m
                for m in facts[pred].primary
                if (c := environment.concepts.get(m)) is not None
                and is_grouping_identity(c)
            }
            for pred in _grouping_lineage_ancestors(
                gid, group_graph, group_edges, facts
            )
        }
        if len(grouping_grains) != 1:
            continue
        parent_grain = next(iter(grouping_grains))
        if fact.grain < parent_grain:
            fact.regrain(parent_grain)


def _widen_mixed_scalar_basic_to_final_spine(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    stated: ConceptSets,
    relation_edge_members: frozenset[str] = frozenset(),
) -> None:
    """A BASIC scalar mixing row values with a by-key aggregate
    (`order_status <- case when amount = min(amount) by user_id ...`) is
    pointwise over the merged row stream, not over its args' composite grain.
    Left at that coarser grain beside a finer FINAL merge it becomes a
    row-bearing contributor whose key set is disjoint from its siblings'
    (stranded cover, keyless merge), and its joined value NULLs out on
    extension rows where the CASE's ELSE must produce a value. Widen to the
    FINAL merge grain so the group hosts the spine merge itself and computes
    the scalar over the full, extension-bearing stream."""
    if FINAL_NODE_ID not in facts:
        return
    candidates: list[str] = []
    for gid, fact in facts.items():
        if fact.derivation != Derivation.BASIC or not fact.grain:
            continue
        if not group_graph.has_edge(gid, FINAL_NODE_ID):
            continue
        lineage_preds = lineage_predecessors(group_graph, group_edges, gid)
        pred_derivations = {facts[pred].derivation for pred in lineage_preds}
        if Derivation.ROOT not in pred_derivations or not (
            pred_derivations & GROUPING_DERIVATIONS
        ):
            continue
        candidates.append(gid)
    if not candidates:
        return
    groups = final_predecessors(group_graph, attrs)
    spine = merge_axes(
        groups,
        attrs,
        mandatory_list,
        authored_axes(groups, attrs, environment, relation_edge_members),
        stated.row_columns,
    )
    # Only a spine that is the result's own row identity qualifies: every
    # spine key is a requested output, or is FD-determined by them (the by-key
    # aggregate's key under an output fact grain). A merge grain carrying
    # genuinely finer internal keys (raw fact keys under a store/week output)
    # means the scalar rides post-dedup; re-graining it onto that finer
    # internal stream would misplace it.
    if not spine:
        return
    mandatory_addresses = {c.address for c in mandatory_list}
    extra_keys = spine - mandatory_addresses
    if extra_keys and not strict_fd_determines_all(
        environment, mandatory_addresses, extra_keys
    ):
        return
    for gid in candidates:
        if facts[gid].grain < spine:
            facts[gid].regrain(spine)


def _solid_aggregate_over_region_group(
    gid: str,
    pgid: str,
    addr: str,
    fact: GroupFacts,
    domain_readers: set[str],
    environment: BuildEnvironment,
) -> bool:
    """An aggregate a solid parent computes by a key absent on a region does
    not ride through a grouping over that region's rows: there the key's NULL
    group unites the padded rows with the value NULL ones, so the solid
    aggregate's NULL group (value NULL only) cannot be read back off it.
    FINAL sources it from its producer instead."""
    if (
        gid not in domain_readers
        or pgid in domain_readers
        or fact.derivation not in GROUPING_DERIVATIONS
        or addr in fact.grain
    ):
        return False
    concept = environment.concepts.get(addr)
    return concept is not None and concept.derivation == Derivation.AGGREGATE


def _topological_dependency_order(
    group_graph: nx.DiGraph, group_edges: EdgeMap
) -> list[str] | None:
    dep_graph = dependency_subgraph(group_graph, group_edges)
    try:
        return list(nx.topological_sort(dep_graph))
    except nx.NetworkXUnfeasible:
        try:
            cycle = nx.find_cycle(dep_graph)
        except nx.NetworkXNoCycle:
            cycle = None
        logger.warning(
            "[v4] group-graph lineage cycle, skipping concept-set pass: %s",
            cycle,
        )
        return None


def _scoped_axis_mates(environment: BuildEnvironment) -> dict[str, frozenset[str]]:
    """Each STATEMENT-scoped join axis member -> the OTHER sides' members. They
    are alternative physical columns for one logical axis, so a group that owns
    one of them owns the axis. Global `merge` identities are excluded (they pair
    INNER and never redefine row identity) EXCEPT a merge whose collapsed
    member keeps a computed origin (`merge recursive_parent into
    root_parent.id`): that is the same axis-equality-between-different-lineages
    as a statement relation, and the concept graph re-injects it with RELATION
    edges, so its members must count as axis mates or the computing group never
    exposes the axis and is dropped from the FINAL cover."""
    scoped = set(_statement_scoped_relation_members(environment)) | set(
        computed_origin_relation_members(environment)
    )
    mates: dict[str, set[str]] = {}
    for canonical, members in environment.scoped_join_key_groups.items():
        relation = {canonical, *members} & scoped
        for address in relation:
            mates.setdefault(address, set()).update(relation - {address})
    return {address: frozenset(other) for address, other in mates.items()}


def _hosted_condition_outputs(
    atoms: list[BoolExpr], derivation: Derivation | None, capability: set[str]
) -> set[str]:
    if derivation in GROUPING_DERIVATIONS or not any(
        arg.derivation == Derivation.AGGREGATE
        for atom in atoms
        for arg in atom.row_arguments
    ):
        return set()
    return {arg.address for atom in atoms for arg in atom.row_arguments} & capability


@dataclass
class _InputPass:
    """What `_concept_sets` derives before its reverse pass, read by
    each group's inputs (`_group_inputs`)."""

    demand: "Demand"
    attrs: dict[str, GroupAttrs]
    domain_carried: dict[str, set[str]]
    domain_gids: set[str]
    domain_members: dict[str, set[str]]
    existence_demand: dict[str, set[str]]
    facts: dict[str, GroupFacts]
    final_condition_args: set[str]
    final_gate_grains: frozenset[str]
    group_edges: EdgeMap
    group_graph: nx.DiGraph
    io: GroupIOPlan
    lineage_sub: nx.DiGraph
    mandatory_alias_addresses: set[str]
    region_join_keys: frozenset[str]
    solid: set[str]
    pin_anchors: dict[str, frozenset[str]]
    # the group holding a scoped rowset join's rows under the WHERE, if any
    joined_rows: str | None
    # the rowsets each aggregate group's rows come from (`GroupBucket.populations`)
    populations: dict[str, frozenset[str]]


def _groups_joined_rows(gid: str, ctx: _InputPass) -> bool:
    """`gid` groups the rows the joined-rows host holds."""
    host = ctx.joined_rows
    return (
        host is not None
        and ctx.facts[gid].derivation in GROUPING_DERIVATIONS
        and ctx.group_graph.has_edge(host, gid)
    )


def _held_off_joined_rows(gid: str, ctx: _InputPass) -> set[str]:
    """The shown columns a group of the joined rows holds on each of its rows:
    those its grain fixes. FINAL reads them there, as it reads the group's
    keys; read off the host they are the joined rows again, paired back with
    the group and deduplicated (39726, 143848)."""
    host = ctx.joined_rows
    if host is None or not _groups_joined_rows(gid, ctx):
        return set()
    shown = ctx.io.capability[gid] & ctx.mandatory_alias_addresses
    return shown & ctx.io.capability[host]


def _never_padded(rowsets: set[str], environment: BuildEnvironment) -> bool:
    """Every rowset of `rowsets` is a `subset join`'s kept side."""
    kept = environment.domain_graph.statement_kept_side_keys()
    keys = {
        a
        for r in environment.scoped_join_relations()
        for a in r
        if environment.rowsets_of({a}) <= rowsets
    }
    return bool(keys) and keys <= kept


def _rowset_columns_fixed_here(gid: str, ctx: _InputPass) -> set[str]:
    """The shown rowset columns a group keyed across joined rowsets fixes by
    its grain: the select grain dropped them through a join key
    (`t.tree_id -> t.tag = r.tag`), so FINAL reads them here. Read off their
    own rowset, they pair on the rest of the grain alone and fan out (45002).
    One whose join mate is in the grain FINAL pairs on the mate (40350)."""
    fact = ctx.facts[gid]
    environment = ctx.demand.environment
    if fact.derivation not in GROUPING_DERIVATIONS:
        return set()
    if len(environment.rowsets_of(fact.grain)) >= 2:
        wanted = _shown_rowset_columns(gid, ctx)
    else:
        wanted = _final_keys_held_here(gid, ctx)
    paired = set(fact.grain).union(
        *(r for r in environment.scoped_join_relations() if r & fact.grain)
    )
    return (wanted - paired) & joined_fd_closure(environment, fact.grain)


def _shown_rowset_columns(gid: str, ctx: _InputPass) -> set[str]:
    environment = ctx.demand.environment
    return {
        a
        for a in (ctx.io.capability[gid] & ctx.mandatory_alias_addresses)
        - ctx.facts[gid].grain
        if (c := environment.concepts.get(a)) is not None
        and c.derivation == Derivation.ROWSET
        and not c.is_aggregate
    }


def _final_keys_held_here(gid: str, ctx: _InputPass) -> set[str]:
    """A group of the joined rows on one never-padded rowset's grain holds
    the other rowset's columns that grain fixes, NULL on the rows that rowset
    pads. Off their own rowset those rows hold none, so a sibling FINAL pairs
    on one (`sum(t.w0) by r.v1`) finds no partner for its NULL key (147230)."""
    environment = ctx.demand.environment
    grain_rowsets = environment.rowsets_of(ctx.facts[gid].grain)
    if len(ctx.populations.get(gid, frozenset())) < 2 or not _never_padded(
        grain_rowsets, environment
    ):
        return set()
    keys = set().union(
        *(
            ctx.facts[g].grain
            for g in ctx.group_graph.predecessors(FINAL_NODE_ID)
            if g != gid and g in ctx.facts
        )
    )
    return _shown_rowset_columns(gid, ctx) & keys


def _final_pin_anchors(ctx: _InputPass) -> frozenset[str]:
    """A pinned value is evaluated on the select's rows, keyed by its anchors
    (`grain_pin`): FINAL pairs it with the row stream on them, so every group
    feeding FINAL exposes the anchors it can."""
    return frozenset().union(
        *(
            ctx.pin_anchors.get(gid, frozenset())
            for gid in ctx.group_graph.predecessors(FINAL_NODE_ID)
        )
    )


def _filtered_by(gid: str, atoms: list[BoolExpr], ctx: _InputPass) -> bool:
    """Whether `gid` or a group upstream of it hosts one of `atoms`."""
    groups = {gid} | nx.ancestors(ctx.group_graph, gid)
    return any(
        atom in ctx.attrs[g].condition_atoms
        for g in groups
        if g in ctx.attrs
        for atom in atoms
    )


def _gate_args_filtered_here(gid: str, succ: str, ctx: _InputPass) -> set[str]:
    """The aggregate arguments of an atom `succ` hosts that `gid` reads past a
    host of the same atom, where an unfiltered sibling supplies them: past the
    host they are the kept groups' values, and an atom that holds on an absent
    group (`avg(x) by * is null`) reads a rejected one's padding as a pass. A
    null-rejecting atom reads the same either way
    (`SelectGrain.gate_past_host_exact_if_null_rejecting`)."""
    absent = [
        (atom, held)
        for atom in ctx.attrs[succ].condition_atoms
        if (held := args_holding_on_absent(atom))
    ]
    atoms = [atom for atom, _ in absent]
    if not atoms or not _filtered_by(gid, atoms, ctx):
        return set()
    args = {
        arg.address
        for atom, held in absent
        for arg in atom.row_arguments
        if arg.derivation == Derivation.AGGREGATE and arg.address in held
    } - ctx.facts[gid].primary
    return {
        addr
        for addr in args
        if any(
            addr in ctx.io.capability.get(sib, set())
            and not _filtered_by(sib, atoms, ctx)
            for sib in ctx.group_graph.predecessors(succ)
            if sib != gid
            and edge_kind(ctx.group_edges, sib, succ) != EdgeKind.EXISTENCE
        )
    }


def _group_inputs(gid: str, ctx: _InputPass) -> None:
    """One step of the reverse topological pass: what `gid` reads from its
    parents, given what its consumers read from it."""
    if gid == FINAL_NODE_ID:
        return
    fact = ctx.facts[gid]
    outs = _group_outputs(gid, fact, ctx)
    ctx.io.outputs[gid] = outs
    ctx.io.inputs[gid] = _group_reads(gid, fact, outs, ctx)


def _group_outputs(gid: str, fact: GroupFacts, ctx: _InputPass) -> set[str]:
    """What `gid` exposes, given what each of its consumers reads from it."""
    attrs = ctx.attrs
    cap_gid = ctx.io.capability[gid]
    outs: set[str] = ctx.existence_demand.get(gid, set()) & cap_gid
    outs |= _hosted_condition_outputs(
        attrs[gid].condition_atoms, fact.derivation, cap_gid
    )
    for succ in ctx.group_graph.successors(gid):
        if succ == FINAL_NODE_ID:
            _final_outputs(gid, succ, fact, outs, ctx)
            continue
        if edge_kind(ctx.group_edges, gid, succ) == EdgeKind.EXISTENCE:
            continue
        _consumer_outputs(gid, succ, fact, outs, ctx)
    if fact.derivation in GROUPING_DERIVATIONS:
        outs |= fact.grain & cap_gid
        _grain_axis_mate_outputs(fact, cap_gid, outs, ctx.demand)
    return outs


def _final_outputs(
    gid: str, succ: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """Grow `outs` with what FINAL reads off `gid`."""
    attrs = ctx.attrs
    facts = ctx.facts
    environment = ctx.demand.environment
    region_join_keys = ctx.region_join_keys
    is_grouping = fact.derivation in GROUPING_DERIVATIONS
    cap_gid = ctx.io.capability[gid]
    mand = _offered_to_final(cap_gid & ctx.mandatory_alias_addresses, fact, environment)
    mand |= _held_off_joined_rows(gid, ctx)
    mand |= _rowset_columns_fixed_here(gid, ctx)
    for desc in nx.descendants(ctx.lineage_sub, gid):
        if facts[desc].derivation in GROUPING_DERIVATIONS:
            mand -= ctx.io.outputs[desc]
    if gid in ctx.solid:
        mand -= ctx.domain_carried.get(attrs[gid].label, set())
    outs |= mand
    final_args_here = _offered_to_final(
        cap_gid & ctx.final_condition_args, fact, environment
    )
    outs |= final_args_here
    outs |= cap_gid & region_join_keys
    outs |= cap_gid & _final_pin_anchors(ctx)
    # a row-level argument or a dimension peel beside a gate pairs on
    # the gate's grain (`rqty > 1 or sum(amount) by cust_id > 8`)
    if gid in ctx.domain_gids or (
        (final_args_here or attrs[gid].dim_keys) and not is_grouping
    ):
        outs |= cap_gid & ctx.final_gate_grains
    # a dim peel beside a region domain joins the region's rows
    # back on its keys (the fact's FK cluster is the bridge)
    # and a dim peel sending FINAL a value (a stored `min(height) by
    # city, species` a HAVING reads) pairs on the keys its rows are
    # identified by
    if attrs[gid].dim_keys and (region_join_keys or outs):
        outs |= cap_gid & attrs[gid].dim_keys
    # A FINAL-deferred presence-probe filter joins its producer
    # back on the probe's KEY (`ord_cust` ~ the anchor's key via
    # the scoped-join pseudonym); expose the key alongside the
    # probe or the side input degrades to a 1=1 cross join.
    for addr in final_args_here:
        if is_presence_probe(addr):
            outs |= ctx.demand.lineage_parents.get(addr, set()) & cap_gid
    _relation_member_outputs(gid, succ, fact, outs, ctx)
    if fact.grain:
        _sibling_grain_outputs(gid, succ, fact, outs, ctx)


def _relation_member_outputs(
    gid: str, succ: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """A relation carried on the concept graph's RELATION edges (an
    authored axis whose collapsed side is a first-class computed
    node) joins its sides at THIS merge: expose the group's own
    member whenever a FINAL sibling hosts one of its mates.
    Without the exposure neither side outputs the axis and the
    minimum-contributor cover drops the member's group entirely
    (`union join rank orders.oid order by orders.amt desc =
    customers.rnk` degrades to a 1=1 cross join)."""
    relation_edge_members = ctx.demand.relation_edge_members
    scoped_axis_mates = ctx.demand.scoped_axis_mates
    if not (relation_edge_members and scoped_axis_mates):
        return
    for member in sorted(fact.primary & relation_edge_members):
        member_mates = scoped_axis_mates.get(member, frozenset())
        if not member_mates:
            continue
        if any(
            member_mates & ctx.facts[sibling].primary
            for sibling in _siblings(ctx.group_graph, gid, succ)
        ):
            outs.add(member)


def _sibling_grain_outputs(
    gid: str, succ: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """Grow `outs` with the axes `gid` pairs on with its FINAL siblings."""
    for sibling in _siblings(ctx.group_graph, gid, succ):
        _cross_stream_outputs(gid, sibling, fact, outs, ctx)
        _coarser_row_step_outputs(gid, sibling, fact, outs, ctx)
        # Same-grain sibling: the grain IS the shared row
        # identity. A STRICTLY FINER sibling that can also
        # produce these components is the same story one level
        # down: this group is a dimension projection joining
        # back to the fact stream on its FD key (a rowset
        # body's `cid as s_cid` beside `sum(net)` grouped by
        # `csk, year`). Without the axis the merge cross-joins
        # every dimension row onto every fact row.
        sibling_fact = ctx.facts[sibling]
        if sibling_fact.grain == fact.grain or (
            fact.grain < sibling_fact.grain and fact.grain <= ctx.io.capability[sibling]
        ):
            outs |= fact.grain & ctx.io.capability[gid]
            break


def _cross_stream_outputs(
    gid: str, sibling: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """Two ROW STREAMS at incomparable grains related by
    FD, one solid and one reading a region domain: a
    scalar keyed on what it reads (`cost * amount` at
    (order, product), fed by the product domain) beside
    `state_qty` at item grain over the solid rows, item
    -> order and item -> product. Neither folds into the
    other (the fold would put the solid derivation on
    the padding, or the domain reader's rows on the
    solid stream), so the coarser exposes its grain and
    the finer the coarser's, or the two pair on the one
    requested key and every item fans out by its
    product's other orders. Two solid streams fold (a
    customer rename beside the line values);
    nested grains are the subset rule below; a grouping
    sibling pairs on its own grain, which it emits."""
    environment = ctx.demand.environment
    rollup_padded = ctx.demand.rollup_padded
    sibling_fact = ctx.facts[sibling]
    cap_gid = ctx.io.capability[gid]
    if not (
        (gid in ctx.solid) != (sibling in ctx.solid)
        and fact.derivation not in GROUPING_DERIVATIONS
        and sibling_fact.derivation not in GROUPING_DERIVATIONS
        and not fact.grain <= sibling_fact.grain
        and not sibling_fact.grain <= fact.grain
    ):
        return
    if fact.grain <= ctx.io.capability[sibling] and _grain_determines(
        environment, sibling_fact.grain, fact.grain
    ):
        outs |= (fact.grain - rollup_padded) & cap_gid
    if _grain_determines(environment, fact.grain, sibling_fact.grain):
        outs |= (sibling_fact.grain - rollup_padded) & cap_gid


def _coarser_row_step_outputs(
    gid: str, sibling: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """A row stream beside a coarser row step over groups,
    whose stored grain its own grain determines, pairs on
    that grain: it carries it (a per-tree value beside a flag by city and
    species, the trees holding both). A derived grain (a
    class off a CASE) is computed where it is read, and a
    sibling still on row-level rows is no lookup. A grouping
    sibling emits its grain and pairs through the rules
    above; so does one that can hold this stream's grain."""
    environment = ctx.demand.environment
    sibling_fact = ctx.facts[sibling]
    cap_gid = ctx.io.capability[gid]
    if (
        fact.derivation not in GROUPING_DERIVATIONS
        and sibling_fact.grain
        and sibling_fact.grain <= _stored_columns(environment)
        and sibling_fact.derivation not in GROUPING_DERIVATIONS
        and _rows_at_grain(ctx.group_graph, ctx.group_edges, ctx.facts, sibling)
        and not fact.grain & ctx.io.capability[sibling]
        and not sibling_fact.grain <= fact.grain
        and sibling_fact.grain <= cap_gid
        and _grain_determines(environment, fact.grain, sibling_fact.grain)
    ):
        outs |= sibling_fact.grain - ctx.demand.rollup_padded


def _consumer_outputs(
    gid: str, succ: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """Grow `outs` with what the non-FINAL consumer `succ` reads off `gid`."""
    group_graph = ctx.group_graph
    group_edges = ctx.group_edges
    cap_gid = ctx.io.capability[gid]
    demanded = ctx.io.inputs.get(succ, set()) & cap_gid
    demanded -= _gate_args_filtered_here(gid, succ, ctx)
    if gid in ctx.solid:
        # only a domain feeding `succ` supplies it: another region's
        # domain (the customers beside a bucket-fed aggregate) does not
        for pred in group_graph.predecessors(succ):
            demanded -= ctx.domain_members.get(pred, set())
    if fact.derivation in GROUPING_DERIVATIONS:
        keep = fact.primary | fact.grain
        demanded -= _sibling_providable(gid, succ, ctx) - keep
    outs |= demanded
    # an aggregate of the joined rows the host reads back is not grouped by
    # a host key its grain lacks: a join key is the coalesced key there,
    # which splits a NULL group the padded rows share (208609)
    unpairable = _coalesced_keys_off_grain(gid, succ, fact, ctx)
    for sibling in row_parents(group_graph, group_edges, succ):
        if sibling != gid:
            outs |= (ctx.facts[sibling].grain & cap_gid) - unpairable
    # a dimension peel is read by its key: the reader pairs it with the
    # rows it decorates on that axis, whatever else it demands
    outs |= ctx.attrs[gid].anchor_keys & cap_gid


def _coalesced_keys_off_grain(
    gid: str, succ: str, fact: GroupFacts, ctx: _InputPass
) -> set[str]:
    if (
        succ != ctx.joined_rows
        or fact.derivation not in GROUPING_DERIVATIONS
        or len(ctx.populations.get(gid, frozenset())) < 2
    ):
        return set()
    environment = ctx.demand.environment
    held = joined_fd_closure(environment, fact.grain)
    return {a for r in environment.scoped_join_relations() if not r & held for a in r}


def _sibling_providable(gid: str, succ: str, ctx: _InputPass) -> set[str]:
    """What the row siblings of grouping `gid` under `succ` can supply."""
    # a set beside it feeds no rows: it supplies nothing
    sibling_providable: set[str] = set()
    for sib in row_parents(ctx.group_graph, ctx.group_edges, succ):
        if (
            sib != gid
            and ctx.facts[sib].derivation not in GROUPING_DERIVATIONS
            # the host beside a group of its own rows: a column that
            # group's grain fixes is read through it, not paired back
            # onto it from the host (35056)
            and not (sib == ctx.joined_rows and _groups_joined_rows(gid, ctx))
        ):
            sibling_providable |= ctx.io.capability.get(sib, set())
    return sibling_providable


def _grain_axis_mate_outputs(
    fact: GroupFacts, cap_gid: set[str], outs: set[str], demand: "Demand"
) -> None:
    """A grouping group whose grain component is a STATEMENT-scoped join
    axis it cannot produce still owns that axis through its OWN side's
    member of the relation (`subset join fut.period + 53 = agg.period`
    canonicalizes the axis to `agg.period`, but the fut side's column IS
    the derived key). Advertise the member it can produce, or the group
    renders as a grainless global aggregate the FINAL merge can only
    cross-join. A global-merge pseudonym twin licenses the same
    substitution (an unbound `merge` key whose only physical column is
    its rowset rename)."""
    for missing in fact.grain - cap_gid:
        mates = set(demand.scoped_axis_mates.get(missing, frozenset()))
        mates |= demand.pseudonym_mates.get(missing, frozenset())
        for mate in sorted(mates):
            if mate in cap_gid:
                outs.add(mate)
                break


def _group_reads(
    gid: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> set[str]:
    """What `gid` reads from its parents to compute `outs` and its atoms."""
    demand = ctx.demand
    attrs = ctx.attrs
    lineage_parents = demand.lineage_parents
    is_grouping = fact.derivation in GROUPING_DERIVATIONS
    # A primary member a hosted atom references is computed here for the
    # WHERE even when nothing downstream demands it (`where all_amt > 0`
    # over a union that selects only `all_k`), so it demands its inputs of
    # the parents exactly like an output does.
    hosted_primary = {
        arg.address
        for atom in attrs[gid].condition_atoms
        for arg in atom.row_arguments
        if arg.address in fact.primary
    }
    computed = outs | hosted_primary
    ins = _leaf_inputs(computed & fact.primary, fact.primary, lineage_parents)
    if is_grouping:
        # a component of the rows the aggregate reads (a coarser aggregate's
        # partial at `city, form`) is their identity, not a value to read at
        # its own source grain
        for leaf in ins - fact.grain - attrs[gid].aggregate_input_grain:
            ins |= demand.source_grain.get(leaf, frozenset()) - fact.primary
    for concept_addr in computed - fact.primary:
        parent_addrs = lineage_parents.get(concept_addr, set())
        # a presence probe reads its member's own side, never the coalesced
        # key a grain holds (`Rowsets.presence_probe_reads_own_side`)
        if (
            is_grouping
            and parent_addrs
            and parent_addrs <= fact.grain
            and not is_presence_probe(concept_addr)
        ):
            ins |= parent_addrs
        else:
            ins.add(concept_addr)
    for atom in attrs[gid].condition_atoms:
        for arg in atom.row_arguments:
            if arg.address not in fact.primary:
                ins.add(arg.address)
    return ins


@dataclass(frozen=True)
class Demand:
    """What every demand pass over one statement reads besides the group
    graph: the concept graph, the select, and the axes the statement relates.
    Both passes, before the rehome and after injection, read the same one."""

    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    rollup_padded: frozenset[str]
    scoped_axis_mates: dict[str, frozenset[str]] = field(default_factory=dict)
    relation_edge_members: frozenset[str] = frozenset()

    # Read off the concept graph, the select and the environment, which no
    # step after the concept graph is built changes: each is stated once,
    # whichever step reads it first.
    @cached_property
    def output_addresses(self) -> frozenset[str]:
        return frozenset(c.address for c in self.mandatory_list)

    @cached_property
    def key_addresses(self) -> frozenset[str]:
        return frozenset(
            a.address for a in self.concept_attrs.values() if a.purpose == Purpose.KEY
        )

    @cached_property
    def lineage_parents(self) -> dict[str, set[str]]:
        return _lineage_parents_by_address(self.concept_edges, self.concept_attrs)

    @cached_property
    def source_grain(self) -> dict[str, frozenset[str]]:
        return _source_grain_by_address(self.concept_graph, self.concept_attrs)

    @cached_property
    def pseudonym_mates(self) -> dict[str, frozenset[str]]:
        mates: dict[str, set[str]] = {}
        for ca in self.concept_attrs.values():
            for twin in ca.pseudonyms:
                mates.setdefault(twin, set()).add(ca.address)
                mates.setdefault(ca.address, set()).add(twin)
        return {k: frozenset(v) for k, v in mates.items()}

    @cached_property
    def null_extending_relations(self) -> frozenset[str]:
        return _statement_relation_addresses(self.environment)

    @cached_property
    def scan_relation_members(self) -> tuple[str, ...]:
        """Non-ROWSET members of the statement's authored relations, the axis
        vocabulary a fresh scan may advertise (`_concept_sets`)."""
        environment = self.environment
        out: list[str] = []
        for member in sorted(_statement_scoped_relation_members(environment)):
            concept = environment.concepts.get(member)
            if concept is not None and concept.derivation != Derivation.ROWSET:
                out.append(member)
        return tuple(out)


def statement_demand(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> Demand:
    # Members of an authored join-axis equality whose collapsed side keeps
    # its computed lineage as a first-class node (the concept graph's
    # RELATION edges). These relations join above a computation, so the
    # axis members must surface as group outputs and the FINAL merge grain:
    # the same edges that drove the root-side partition.
    relation_edge_members = frozenset(
        concept_attrs[n].address
        for u, v in concept_graph.edges
        if edge_kind(concept_edges, u, v) == EdgeKind.RELATION
        for n in (u, v)
    )
    return Demand(
        concept_graph=concept_graph,
        concept_edges=concept_edges,
        concept_attrs=concept_attrs,
        mandatory_list=mandatory_list,
        environment=environment,
        rollup_padded=rollup_padded_keys(environment),
        scoped_axis_mates=_scoped_axis_mates(environment),
        relation_edge_members=relation_edge_members,
    )


def _write_concept_sets(attrs: dict[str, GroupAttrs], sets: ConceptSets) -> None:
    """Write the stated sets onto the groups still in the graph; a group
    folded since they were stated is gone."""
    for gid, anchors in sets.pin_anchors.items():
        if gid in attrs:
            attrs[gid].grain_pin_anchors = anchors
    for gid, outputs in sets.outputs.items():
        if gid not in attrs:
            continue
        attrs[gid].output_concepts = tuple(sorted(outputs))
        attrs[gid].input_concepts = tuple(sorted(sets.inputs[gid]))


def _all_primary_members(attrs: dict[str, GroupAttrs]) -> set[str]:
    return {
        member
        for gid, a in attrs.items()
        if gid != FINAL_NODE_ID
        for member in a.primary_members
    }


def _mandatory_alias_addresses(
    demand: Demand, all_primary_members: set[str]
) -> set[str]:
    """A struct field demanded as the canonical key (`local.a`) is produced
    under its derivable pseudonym (`unnest_array.a`); the FINAL demand
    intersect must match those aliases so the producing group keeps the field
    as an output. Gate strictly on the canonical key having NO group of its
    own, i.e. it is only reachable through the pseudonym. A plain alias
    (`channel_out <- channel_label`) IS a group primary, so it keeps its own
    projection and must not be matched against its alias's group."""
    mandatory_alias_addresses = set(demand.output_addresses)
    for c in demand.mandatory_list:
        if c.address not in all_primary_members:
            mandatory_alias_addresses.update(c.pseudonyms)
    return mandatory_alias_addresses


def _stated_facts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    demand: Demand,
    stated: ConceptSets,
) -> tuple[dict[str, GroupFacts], frozenset[str]]:
    """The groups' facts with every grain correction applied, and the keys a
    region domain's rows join back on at FINAL."""
    environment = demand.environment
    facts = _build_group_facts(
        group_graph,
        attrs,
        demand.concept_graph,
        demand.concept_edges,
        demand.concept_attrs,
        buckets,
    )
    _apply_grouping_parent_grain_overrides(
        group_graph, group_edges, facts, demand.lineage_parents
    )
    _widen_window_grain_to_grouping_parent(group_graph, group_edges, facts, environment)
    # what a region domain's rows join back on, at FINAL
    region_join_keys: frozenset[str] = frozenset().union(
        *(a.extent_spans for a in attrs.values())
    )
    _anchor_scalars_to_dim_peel_key(
        group_graph, group_edges, facts, attrs, region_join_keys
    )
    _widen_mixed_scalar_basic_to_final_spine(
        group_graph,
        group_edges,
        facts,
        attrs,
        demand.mandatory_list,
        environment,
        stated,
        demand.relation_edge_members,
    )
    return facts, region_join_keys


def _pin_anchors(
    buckets: dict[str, GroupBucket], concept_attrs: dict[str, ConceptAttrs]
) -> dict[str, frozenset[str]]:
    return {
        gid: frozenset().union(
            *(
                concept_attrs[nid].grain_pin_anchors
                for nid in bucket.primary_node_ids
                if nid in concept_attrs
            )
        )
        for gid, bucket in buckets.items()
    }


@dataclass(frozen=True)
class _RegionDomains:
    gids: set[str]
    readers: set[str]
    solid: set[str]
    members: dict[str, set[str]]
    carried: dict[str, set[str]]


def _region_domains(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    region_join_keys: frozenset[str],
) -> _RegionDomains:
    # what a region domain carries: a solid ROOT beside it does not emit those
    # to a consumer that reads the domain (FINAL, an aggregate over the
    # region), or the scan joins the dimension for a column it never uses
    domain_gids = {gid for gid, a in attrs.items() if a.extent_spans}
    # a group that reads no domain holds the solid rows only
    domain_readers = domain_gids.union(
        *(nx.descendants(group_graph, d) for d in domain_gids)
    )
    solid = {g for g in attrs if domain_gids and g not in domain_readers}
    domain_members = {
        gid: {m for m in attrs[gid].primary_members if m not in region_join_keys}
        for gid in domain_gids
    }
    domain_carried: dict[str, set[str]] = {}
    for gid, members in domain_members.items():
        domain_carried.setdefault(attrs[gid].label, set()).update(members)
    return _RegionDomains(
        gids=domain_gids,
        readers=domain_readers,
        solid=solid,
        members=domain_members,
        carried=domain_carried,
    )


@dataclass(frozen=True)
class _CapabilityPass:
    """What the forward pass reads to state which columns each group can
    preserve (`io.capability`)."""

    demand: Demand
    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    facts: dict[str, GroupFacts]
    io: GroupIOPlan
    pin_anchors: dict[str, frozenset[str]]
    domain_readers: set[str]
    region_join_keys: frozenset[str]
    # Non-ROWSET members of authored statement relations that NO group hosts:
    # the axis vocabulary a fresh scan may advertise (`_root_capability`).
    scan_advertisable_members: list[str]


def _forward_capability(topo: list[str], cp: _CapabilityPass) -> None:
    for gid in topo:
        if gid == FINAL_NODE_ID:
            continue
        cp.io.capability[gid] = _group_capability(gid, cp)


def _group_capability(gid: str, cp: _CapabilityPass) -> set[str]:
    fact = cp.facts[gid]
    if fact.derivation == Derivation.ROOT:
        return _root_capability(gid, fact, cp)
    # a recursive walk emits its own value and the edge it walks, nothing
    # it could pass through (`gen_recursive`)
    if fact.derivation == Derivation.RECURSIVE:
        lineage_parents = cp.demand.lineage_parents
        return set(fact.primary).union(
            *(lineage_parents.get(addr, set()) for addr in fact.primary)
        )
    return _preserved_capability(gid, fact, cp)


def _root_capability(gid: str, fact: GroupFacts, cp: _CapabilityPass) -> set[str]:
    environment = cp.demand.environment
    source_grain_of = cp.demand.source_grain
    cap: set[str] = set(fact.primary)
    for addr in list(cap):
        cap.update(source_grain_of.get(addr, frozenset()))
    # A fresh scan can re-source an authored scoped-join axis member
    # its columns FD-determine (`billing_customer.sk` determines the
    # unique `billing_customer.id` a `subset join cust.cid = ...id`
    # names). Advertise it so the demand rules can elect the axis for
    # the merge; without it the address intersection fails and the
    # FINAL merge loses the authored join key. Rowset handles are
    # excluded: a scan that absorbs one would drop the rowset's
    # internal filter.
    for member in cp.scan_advertisable_members:
        if member not in cap and strict_fd_determines(environment, cap, member):
            cap.add(member)
    # a dim peel's keys identify its rows, the axis it joins back on;
    # a region's span rides the scan as the axis the region's rows do
    cap |= cp.attrs[gid].dim_keys
    cap |= set(cp.attrs[gid].carried_spans)
    return cap


def _grain_mates(fact: GroupFacts, demand: Demand) -> set[str]:
    """A grouping group's grain component that is a STATEMENT-scoped join axis
    is equally expressed by any other member of that relation; the members
    ARE the same value, each rendered on its own side. So a mate a parent
    supplies is preservable even though it isn't the group's own grain key.
    A global-merge pseudonym twin is the same story without a statement
    relation: `merge stages.stage into step` makes the two one value, so a
    group at grain {step} preserves a parent-supplied `stages.stage`."""
    grain_mates: set[str] = set()
    if fact.derivation in GROUPING_DERIVATIONS:
        for component in fact.grain:
            grain_mates |= demand.scoped_axis_mates.get(component, frozenset())
            grain_mates |= demand.pseudonym_mates.get(component, frozenset())
    return grain_mates


def _preserved_capability(gid: str, fact: GroupFacts, cp: _CapabilityPass) -> set[str]:
    demand = cp.demand
    environment = demand.environment
    cap: set[str] = set(fact.primary)
    grain_mates = _grain_mates(fact, demand)
    # a region's span riding HIDDEN on a solid fact scan (one of a ROOT's
    # `carried_spans`, `region_join_keys`) has no concept attributes of
    # its own, so the FD rule below cannot see that the fact binds it at
    # its grain; a pointwise child of that scan carries it, as the axis
    # every FINAL feeder pairs the region's rows on
    pointwise = fact.derivation not in GROUPING_DERIVATIONS
    for pgid in cp.group_graph.predecessors(gid):
        # a set feeds no rows: nothing is preserved through it
        if (
            pgid == FINAL_NODE_ID
            or edge_kind(cp.group_edges, pgid, gid) == EdgeKind.EXISTENCE
        ):
            continue
        hidden_spans = (
            set(cp.attrs[pgid].carried_spans)
            if pointwise and cp.facts[pgid].derivation == Derivation.ROOT
            else frozenset()
        )
        for addr in cp.io.capability.get(pgid, set()):
            if _solid_aggregate_over_region_group(
                gid, pgid, addr, fact, cp.domain_readers, environment
            ):
                continue
            if (
                addr in grain_mates
                or addr in hidden_spans
                # a pinned value is evaluated on its anchors' rows
                or addr in cp.pin_anchors.get(gid, frozenset())
                or fact.behavior.can_preserve(
                    demand.concept_graph,
                    demand.concept_edges,
                    demand.concept_attrs,
                    fact.native_grain,
                    addr,
                )
                or _model_fd_preserves(
                    fact,
                    addr,
                    demand.concept_attrs,
                    cp.region_join_keys,
                    environment,
                )
            ):
                cap.add(addr)
    return cap


def _final_condition_args(
    attrs: dict[str, GroupAttrs], mandatory_addresses: frozenset[str]
) -> set[str]:
    final_condition_args: set[str] = set()
    for atom in attrs[FINAL_NODE_ID].condition_atoms:
        final_condition_args |= {a.address for a in atom.row_arguments}
    final_condition_args -= mandatory_addresses
    return final_condition_args


def _final_gate_grains(
    group_graph: nx.DiGraph,
    facts: dict[str, GroupFacts],
    final_condition_args: set[str],
) -> frozenset[str]:
    """The grains of the aggregates a FINAL atom reads: a region domain pairs
    with them there on what it carries (`count(order_id) by city`)."""
    return frozenset().union(
        *(
            facts[p].grain
            for p in group_graph.predecessors(FINAL_NODE_ID)
            if facts[p].derivation in GROUPING_DERIVATIONS
            and facts[p].primary & final_condition_args
        )
    )


def _primary_to_gid(facts: dict[str, GroupFacts]) -> dict[str, str]:
    primary_to_gid: dict[str, str] = {}
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID:
            continue
        for addr in fact.primary:
            primary_to_gid.setdefault(addr, gid)
    return primary_to_gid


def _existence_demand(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    facts: dict[str, GroupFacts],
) -> dict[str, set[str]]:
    """What each group must expose for an existence check another group's
    condition (or an EXISTENCE edge) reads off it."""
    primary_to_gid = _primary_to_gid(facts)
    existence_demand: dict[str, set[str]] = {gid: set() for gid in group_graph.nodes}
    for gid in group_graph.nodes:
        if gid == FINAL_NODE_ID:
            continue
        for atom in attrs[gid].condition_atoms:
            for arg_group in atom.existence_arguments or ():
                for arg in arg_group:
                    source_gid = primary_to_gid.get(arg.address)
                    if source_gid is None or source_gid == gid:
                        continue
                    existence_demand[source_gid].add(arg.address)
    for src_gid, _ in edges_of_kind(group_edges, EdgeKind.EXISTENCE):
        existence_demand[src_gid].update(attrs[src_gid].primary_members)
    return existence_demand


def _concept_sets(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    demand: Demand,
    stated: ConceptSets | None = None,
) -> ConceptSets:
    """Per-group input/output concept sets.

    The pass has three explicit pieces:
    - stable graph facts (`GroupFacts`): primary members, grain, behavior
    - forward capability: which columns each group can preserve
    - reverse demand: which outputs/inputs each group must expose

    `stated` is the statement a previous pass made, read where a group's
    columns are asked for (the FINAL spine)."""
    stated = stated or ConceptSets()
    mandatory_addresses = demand.output_addresses
    all_primary_members = _all_primary_members(attrs)
    mandatory_alias_addresses = _mandatory_alias_addresses(demand, all_primary_members)
    facts, region_join_keys = _stated_facts(
        group_graph, group_edges, attrs, buckets, demand, stated
    )
    topo = _topological_dependency_order(group_graph, group_edges)
    if topo is None:
        return ConceptSets()
    pin_anchors = _pin_anchors(buckets, demand.concept_attrs)
    io = GroupIOPlan.for_groups(group_graph)
    domains = _region_domains(group_graph, attrs, region_join_keys)
    # A member some group already carries as a primary needs no re-sourcing,
    # and advertising it there only widens the scan and the merge keys with
    # equalities the fact grain already determines.
    scan_advertisable_members = [
        m for m in demand.scan_relation_members if m not in all_primary_members
    ]
    _forward_capability(
        topo,
        _CapabilityPass(
            demand=demand,
            group_graph=group_graph,
            group_edges=group_edges,
            attrs=attrs,
            facts=facts,
            io=io,
            pin_anchors=pin_anchors,
            domain_readers=domains.readers,
            region_join_keys=region_join_keys,
            scan_advertisable_members=scan_advertisable_members,
        ),
    )

    lineage_sub = lineage_subgraph(group_graph, group_edges)
    final_condition_args = _final_condition_args(attrs, mandatory_addresses)
    io.outputs[FINAL_NODE_ID] = set(mandatory_addresses)
    io.inputs[FINAL_NODE_ID] = set(mandatory_addresses) | final_condition_args
    ctx = _InputPass(
        demand=demand,
        attrs=attrs,
        domain_carried=domains.carried,
        domain_gids=domains.gids,
        domain_members=domains.members,
        existence_demand=_existence_demand(group_graph, group_edges, attrs, facts),
        facts=facts,
        final_condition_args=final_condition_args,
        final_gate_grains=_final_gate_grains(group_graph, facts, final_condition_args),
        group_edges=group_edges,
        group_graph=group_graph,
        io=io,
        lineage_sub=lineage_sub,
        mandatory_alias_addresses=mandatory_alias_addresses,
        region_join_keys=region_join_keys,
        solid=domains.solid,
        pin_anchors=pin_anchors,
        joined_rows=joined_rows_group(attrs),
        populations={gid: b.populations for gid, b in buckets.items()},
    )
    for gid in reversed(topo):
        _group_inputs(gid, ctx)

    groups = [gid for gid in group_graph.nodes if gid != FINAL_NODE_ID]
    return ConceptSets(
        outputs={gid: frozenset(io.outputs[gid]) for gid in groups},
        inputs={gid: frozenset(io.inputs[gid]) for gid in groups},
        pin_anchors=pin_anchors,
    )


def _model_fd_preserves(
    fact: GroupFacts,
    address: str,
    concept_attrs: dict[str, ConceptAttrs],
    region_join_keys: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """The model's FD, the one the join plan pairs on, carries what the
    concept-graph FD cannot see: a hop through a key the statement never names
    (`customer -> address -> state`, `item -> order`).

    A grouped stream carries anything its grain determines but a region's
    span: grouping by one makes the stream a reader of the region's rows. A
    pointwise stream carries only what has no concept node, or a span every
    fact binding it names among its keys (orders and returns both
    `~customer_id`): the stream's own fact determines it."""
    if not fact.native_grain:
        return False
    if fact.derivation in GROUPING_DERIVATIONS:
        # a grouped stream's NULL group is every row a join padded
        return address not in region_join_keys and address in joined_fd_closure(
            environment, fact.native_grain
        )
    if address in concept_attrs and address not in region_join_keys:
        return False
    return strict_fd_determines(environment, fact.native_grain, address)


def build_group_graph(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    *,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    staged_conditions: list[BuildWhereClause] | None = None,
    keyspace: Keyspace,
) -> tuple[nx.DiGraph, EdgeMap, dict[str, GroupAttrs]]:
    """Collapse compatible concepts into groups and append a single FINAL sink.

    Returns the topology graph, its typed `group_edges` metadata map, and a
    side-table of typed per-group attributes keyed by group id.

    Grouping is delegated to per-derivation rules in `group_rules.py`:
    most derivations group by equality on `(depth_label, grain)`; ROOT
    collapses to one bucket; BASIC merges by grain subset/equality.
    """
    condition_arg_addresses = _mark_condition_args(
        concept_graph, concept_attrs, conditions
    )
    stmt = _GroupGraphInputs(
        concept_graph,
        concept_edges,
        concept_attrs,
        conditions,
        mandatory_list,
        environment,
        datasources,
        staged_conditions,
        keyspace,
        statement_demand(
            concept_graph, concept_edges, concept_attrs, mandatory_list, environment
        ),
        condition_arg_addresses,
    )
    built = _materialized_groups(stmt)
    sets = _elect_and_apply_reads(stmt, built)
    condition_group_ids = _placed_conditions(stmt, built, sets)
    _settle_contracts(stmt, built, sets, condition_group_ids)
    return built.graph, built.edges, built.attrs


@dataclass(frozen=True)
class _GroupGraphInputs:
    """The statement every group-graph step reads."""

    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    conditions: list[BuildWhereClause]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    datasources: Sequence[BuildDatasource]
    staged_conditions: list[BuildWhereClause] | None
    keyspace: Keyspace
    demand: Demand
    condition_arg_addresses: frozenset[str]


@dataclass(frozen=True)
class _BuiltGroups:
    """The group graph the later steps rewrite in place."""

    graph: nx.DiGraph
    edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    buckets: dict[str, GroupBucket]


def _mark_condition_args(
    concept_graph: nx.DiGraph,
    concept_attrs: dict[str, ConceptAttrs],
    conditions: list[BuildWhereClause],
) -> frozenset[str]:
    """Flag the WHERE's row args and aggregate gate keys; return the row args."""
    # Roots reconverge into one row stream not only at the SELECT projection but
    # also at the WHERE: a filter row-arg is a join target the same way an
    # output is. Folding the condition row-args into the convergence set lets
    # `partition_roots` co-source a filter root that descends from a remote
    # model (joined to the SELECT's roots only through an intermediate fact)
    # with the SELECT roots, so the bridge planner sees them in one request
    # and discovers the connector instead of cross-joining ON 1=1 at the FINAL
    # merge. Component-gated in `partition_roots`, so this only unions roots
    # already weakly-connected (via the condition's constraint edge).
    condition_arg_addresses = frozenset(
        arg.address for clause in conditions for arg in clause.row_arguments
    )
    gate_key_addresses = frozenset(
        k
        for clause in conditions
        for arg in clause.row_arguments
        if arg.is_aggregate and arg.grain is not None
        for k in arg.grain.components
    )
    for node in concept_graph.nodes:
        if concept_attrs[node].address in condition_arg_addresses:
            concept_attrs[node].where_row_arg = True
        if concept_attrs[node].address in gate_key_addresses:
            concept_attrs[node].where_gate_key = True
    return condition_arg_addresses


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
    return _BuiltGroups(group_graph, group_edges, attrs, buckets)


def _elect_and_apply_reads(stmt: _GroupGraphInputs, built: _BuiltGroups) -> ConceptSets:
    """State the concept sets, elect folds, grouping providers and projections,
    then apply them; return the stated sets."""
    graph, edges, attrs, buckets = built.graph, built.edges, built.attrs, built.buckets
    sets = _concept_sets(graph, edges, attrs, buckets, stmt.demand)
    folds = _elect_folds(graph, edges, attrs, sets, stmt.concept_attrs)
    grouping = _elect_grouping_providers(graph, attrs, sets, stmt.environment, folds)
    placed = _place_projections(graph, edges, attrs, buckets, grouping)
    trace_group_graph(
        "concept sets stated, window folds and grouping providers elected,"
        " projections placed",
        graph,
        edges,
        attrs,
        {
            "concept sets": sets,
            "window folds": folds,
            "grouping providers": grouping,
            "projections placed": placed,
        },
    )
    _fold_groups(graph, edges, attrs, buckets, folds)
    if folds:
        trace_group_graph("window folds absorbed", graph, edges, attrs)
    _apply_reads(
        graph,
        edges,
        attrs,
        sets,
        buckets,
        stmt.concept_attrs,
        stmt.environment,
        placed,
    )
    trace_group_graph("sources regrafted", graph, edges, attrs)
    return sets


def _placed_conditions(
    stmt: _GroupGraphInputs, built: _BuiltGroups, sets: ConceptSets
) -> set[str]:
    """Inject the WHERE and the raw filters pushed to d1 roots; return the
    condition groups."""
    condition_group_ids = _inject_conditions(
        built.graph,
        built.edges,
        built.attrs,
        built.buckets,
        sets,
        stmt.conditions,
        stmt.demand,
        stmt.staged_conditions,
        stmt.keyspace,
    )
    condition_group_ids |= _propagate_raw_filters_to_d1_roots(
        built.graph,
        built.edges,
        built.attrs,
        stmt.concept_graph,
        stmt.concept_edges,
        stmt.concept_attrs,
        [_scan_columns(ds, stmt.environment) for ds in stmt.datasources],
    )
    trace_group_graph(
        "conditions injected",
        built.graph,
        built.edges,
        built.attrs,
        {"condition groups": condition_group_ids},
    )
    return condition_group_ids


def _settle_contracts(
    stmt: _GroupGraphInputs,
    built: _BuiltGroups,
    sets: ConceptSets,
    condition_group_ids: set[str],
) -> None:
    """Color phases, write the concept sets, and set every input contract, the
    FINAL contract and the extent owners."""
    graph, edges, attrs, demand = built.graph, built.edges, built.attrs, stmt.demand
    _color_phases(graph, edges, condition_group_ids)
    _write_concept_sets(
        attrs,
        _concept_sets(graph, edges, attrs, built.buckets, demand, stated=sets),
    )
    key_aggregates_apart(graph, attrs, stmt.keyspace, stmt.environment)
    _refresh_input_contracts(graph, edges, attrs, demand, stmt.keyspace.rows_pair_facts)
    _source_asked_root_keys(attrs, demand.environment)
    _refresh_final_contract(graph, attrs, demand)
    attrs[FINAL_NODE_ID].extent_ownership = elect_extent_owners(
        graph, attrs, stmt.keyspace
    )
    trace_group_graph(
        "phases colored, concept sets written, contracts and extent owners set",
        graph,
        edges,
        attrs,
    )


@plan_trace.off_clock
def trace_group_graph(
    title: str,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    elections: Mapping[str, object] | None = None,
) -> None:
    if plan_trace.active():
        plan_trace.record(
            title,
            plan_trace.GroupGraphStep(
                graph=plan_trace.graph(group_graph, group_edges, attrs),
                elections={
                    k: plan_trace.jsonable(v) for k, v in (elections or {}).items()
                },
            ),
        )


@dataclass(frozen=True)
class RowProvider:
    """The row source a group is re-homed onto: the parent it reads, the
    lineage parents that parent replaces, and the dimension ROOT minted for
    it. A placement drops; a dimension read drops and mints; a sibling or
    spine read holds only the parent."""

    parent: str | None
    drop: frozenset[str] = frozenset()
    minted: GroupBucket | None = None


def _feeds_a_set(group_graph: nx.DiGraph, group_edges: EdgeMap, gid: str) -> bool:
    """Some reader of `gid` is a set or feeds only sets."""
    return any(
        only_a_set(group_graph, group_edges, reader)
        or feeds_only_sets(group_graph, group_edges, reader)
        for reader in group_graph.successors(gid)
        if reader != FINAL_NODE_ID
    )


@dataclass(frozen=True)
class _Regraft:
    """The group being re-sourced and what a sibling must hold to source it."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    sets: ConceptSets
    gid: str
    needed: frozenset[str]
    # Concepts a partial-coverage spine may lean on for the inputs it lacks.
    pred_outputs: set[str]
    ancestors: set[str]
    paired_downstream: bool
    allow_partial: bool
    environment: BuildEnvironment | None

    @property
    def current(self) -> GroupAttrs:
        return self.attrs[self.gid]


def _regraft(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    gid: str,
    needed: frozenset[str],
    allow_partial: bool,
    environment: BuildEnvironment | None,
) -> _Regraft:
    pred_outputs: set[str] = set()
    if allow_partial:
        for pred in lineage_predecessors(group_graph, group_edges, gid):
            pred_outputs |= sets.outputs_of(pred)
    return _Regraft(
        group_graph,
        group_edges,
        attrs,
        sets,
        gid,
        needed,
        pred_outputs,
        nx.ancestors(group_graph, gid),
        any(reader != FINAL_NODE_ID for reader in group_graph.successors(gid)),
        allow_partial,
        environment,
    )


def _sibling_kind(req: _Regraft, candidate: str) -> bool:
    """A non-ROOT/BASIC group of `gid`'s label that holds rows of its own."""
    if candidate in (req.gid, FINAL_NODE_ID):
        return False
    cattrs = req.attrs[candidate]
    if cattrs.derivation in {Derivation.ROOT, Derivation.BASIC}:
        return False
    if cattrs.label != req.current.label:
        return False
    # a set holds only the rows its own condition kept, and a group only
    # sets read the rows the set reads
    return not (
        only_a_set(req.group_graph, req.group_edges, candidate)
        or feeds_only_sets(req.group_graph, req.group_edges, candidate)
    )


def _drops_paired_keys(req: _Regraft, candidate: str) -> bool:
    # a redirect onto grouped rows keeps only their keys: a reader pairing
    # `gid` with other rows on its own grain finds none of it there
    # Nor for FINAL off a group a set reads: its keys are the set's
    # grouping, not `gid`'s (`Filters.regraft_keeps_paired_key`)
    return (
        (
            req.paired_downstream
            or _feeds_a_set(req.group_graph, req.group_edges, candidate)
        )
        and req.attrs[candidate].derivation in GROUPING_DERIVATIONS
        and not pairing_keys(req.current.grain_components)
        <= req.sets.outputs_of(candidate)
    )


def _partial_spine(req: _Regraft, candidate: str, covered: frozenset[str]) -> bool:
    # Partial spine: join-bearing, so gate for safety only. Any
    # non-ROOT/BASIC sibling at the BASIC's exact grain (1:1, no fan-out)
    # is eligible iff the inputs it lacks are already built upstream; the
    # right one is chosen by depth below, not by derivation type.
    current = req.current
    return (
        req.allow_partial
        and current.derivation == Derivation.BASIC
        and _same_rows(
            req.attrs[candidate].grain_components,
            current.grain_components,
            req.environment,
        )
        and (req.needed - covered) <= req.pred_outputs
    )


def _regraft_score(req: _Regraft, candidate: str) -> tuple[int, ...] | None:
    """How well `candidate` sources `gid`'s inputs, or None if it cannot."""
    if not _sibling_kind(req, candidate):
        return None
    candidate_ancestors = nx.ancestors(req.group_graph, candidate)
    if not (req.ancestors & candidate_ancestors) or req.gid in candidate_ancestors:
        return None
    covered = req.needed & req.sets.outputs_of(candidate)
    if not covered:
        return None
    full = covered >= req.needed
    if full and _drops_paired_keys(req, candidate):
        return None
    if not full and not _partial_spine(req, candidate, covered):
        return None
    # Selection: full coverage (a single redirect, no join) always wins.
    # Among partial spines, prefer the DEEPEST same-grain candidate (most
    # ancestors), the most-derived stream at that grain: every shallower
    # same-grain node folds into it and nothing downstream remains to
    # re-join, so a window built over the base aggregate beats the bare
    # aggregate without naming a type. Coverage then breaks ties (fewer
    # remainder joins), then grouping, then richness.
    return (
        int(full),
        len(candidate_ancestors),
        len(covered),
        int(req.attrs[candidate].derivation in GROUPING_DERIVATIONS),
        len(req.sets.outputs_of(candidate)),
    )


def _regraft_candidate(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    gid: str,
    *,
    allow_partial: bool,
    environment: BuildEnvironment | None = None,
) -> str | None:
    """Find the richest row-compatible sibling to source `gid`'s inputs.

    A candidate must share an ancestor with `gid` (row-compatible), carry `gid`'s
    label, not be a descendant of `gid`, and cover some of its inputs.

    With `allow_partial=False` the candidate must cover *all* of `gid`'s inputs:
    `gid` is redirected onto it as a single parent, no join, so grain is
    irrelevant.

    With `allow_partial=True` a candidate covering a non-empty *proper subset*
    is also eligible: it becomes the SPINE and the remaining inputs join onto
    it. This lets a scalar BASIC over two sibling aggregates
    (`sum_minus_avg = sum_sales - avg_monthly_sales`) source its spine through
    the most-derived same-grain stream, while the coarser `avg` rides in via
    the BASIC's existing lineage parents, collapsing a redundant intermediate
    merge into a single inline join. The partial case is join-bearing, so it
    is gated: the BASIC's grain must equal the spine's (1:1, no fan-out) and
    every remaining input must already be built by `gid`'s current lineage
    parents. Among eligible spines the DEEPEST (most ancestors) wins, not the
    one with the most coverage: a lag window that exposes only the grain keys
    is preferred over the bare `sum_sales` aggregate it sits downstream of, so
    the aggregate folds in and the window, itself a required output, never
    has to be re-joined.

    Grains are the same rows when each determines the other (`environment`
    given): an aggregate by (item, order) beside a pinned BASIC at the item
    holds its rows once per item. A BASIC reading a region domain keeps that
    edge, so a spine the domain does not feed is padded in the BASIC's own
    merge.
    """
    needed = sets.inputs_of(gid)
    if not needed:
        return None
    req = _regraft(
        group_graph,
        group_edges,
        attrs,
        sets,
        gid,
        needed,
        allow_partial,
        environment,
    )
    best_gid: str | None = None
    best_score: tuple[int, ...] = ()
    for candidate in group_graph.nodes:
        score = _regraft_score(req, candidate)
        if score is not None and score > best_score:
            best_score = score
            best_gid = candidate
    return best_gid


def _same_rows(
    a: frozenset[str], b: frozenset[str], environment: BuildEnvironment | None
) -> bool:
    """Two grains that key the same rows: equal, or each determining the
    other's extra components (an order beside the item that belongs to it)."""
    if a == b:
        return True
    if environment is None or not a or not b:
        return False
    return (not (b - a) or _grain_determines(environment, a, b - a)) and (
        not (a - b) or _grain_determines(environment, b, a - b)
    )


def _grain_needed_by_independent_sibling(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    provider_gid: str,
    grouping: dict[str, str],
) -> bool:
    """Whether an independent FINAL-bound group co-grains on the provider's grain.

    Grafting the projection onto the provider fuses it into that group, which
    re-labels the provider's grouping key as this alias. Groups inside the
    provider's own lineage follow that relabeling, and so does a projection
    placed at the same provider, but one that merges with it as a separate arm
    does not: it would look for a key that no longer exists and the merge
    would degenerate to a cross join.
    """
    provider_grain = attrs[provider_gid].grain_components
    if not provider_grain:
        return False
    related = (
        nx.ancestors(group_graph, provider_gid)
        | nx.descendants(group_graph, provider_gid)
        | {g for g, p in grouping.items() if p == provider_gid}
        | {gid, provider_gid, FINAL_NODE_ID}
    )
    for other in group_graph.nodes:
        if other in related:
            continue
        if FINAL_NODE_ID not in group_graph.successors(other):
            continue
        if attrs[other].grain_components & provider_grain:
            return True
    return False


def _terminal_basic_grouping_provider(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    gid: str,
    environment: BuildEnvironment,
) -> str | None:
    """Choose a shaped provider for a terminal scalar projection.

    A BASIC inherited from a row stream may retain that stream's physical key
    as a grain-only input even when its expression needs only a grouping key.
    When the projection feeds only FINAL, place it at the deepest grouping
    provider that covers its expression inputs and adopt that provider's grain.
    A grain key the expression itself reads (`coalesce(min(id) by cell, id)`)
    is a genuine input that keeps the projection at row grain, not a
    grain-only passenger, so it stays in the inputs the provider must cover.
    """
    current = attrs[gid]
    if current.derivation != Derivation.BASIC or current.condition_atoms:
        return None
    if any(successor != FINAL_NODE_ID for successor in group_graph.successors(gid)):
        return None
    members = [environment.concepts.get(a) for a in current.primary_members]
    read_by_expression = {
        c.address
        for member in members
        if member is not None and member.lineage is not None
        for c in member.lineage.concept_arguments
    }
    expression_inputs = (sets.inputs_of(gid) - current.grain_components) | (
        read_by_expression & current.grain_components
    )
    if not expression_inputs:
        return None
    # a grain key the statement outputs is no passenger: a provider that drops
    # it (a window over a rollup, ranking without its grouping id) strands it
    contract = attrs[FINAL_NODE_ID].final_contract
    demanded = (
        pairing_keys(current.grain_components) & contract.output_addresses
        if contract is not None
        else frozenset()
    )
    my_ancestors = nx.ancestors(group_graph, gid)
    best_gid: str | None = None
    best_score: tuple[int, int] | None = None
    for candidate in group_graph.nodes:
        if candidate in (gid, FINAL_NODE_ID):
            continue
        candidate_attrs = attrs[candidate]
        if candidate_attrs.derivation not in GROUPING_DERIVATIONS:
            continue
        if candidate_attrs.label != current.label:
            continue
        candidate_ancestors = nx.ancestors(group_graph, candidate)
        if not (my_ancestors & candidate_ancestors):
            continue
        if gid in candidate_ancestors:
            continue
        candidate_outputs = sets.outputs_of(candidate)
        if not (expression_inputs | demanded) <= candidate_outputs:
            continue
        if not candidate_attrs.grain_components <= expression_inputs:
            continue
        score = (len(candidate_ancestors), len(candidate_outputs))
        if best_score is None or score > best_score:
            best_score = score
            best_gid = candidate
    return best_gid


def _synthetic_dimension_regraft_parent(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    gid: str,
) -> RowProvider | None:
    current = attrs[gid]
    if current.derivation != Derivation.BASIC:
        return None
    # A condition-phase (d1) group's real input demand only lands when atoms
    # are injected AFTER this regraft runs; a synthetic bucket built from its
    # pre-injection inputs would freeze out the lineage columns the
    # condition's derived arg needs.
    if current.depth_label == DepthLabel.D1:
        return None
    key = set(current.grain_components)
    if not key:
        return None
    lineage_preds = lineage_predecessors(group_graph, group_edges, gid)
    root_preds = [
        pred for pred in lineage_preds if attrs[pred].derivation == Derivation.ROOT
    ]
    if not root_preds or len(root_preds) != len(lineage_preds):
        return None
    # a parent the WHERE filters holds the statement's rows; a fresh scan of
    # the dimension does not, and an aggregate over this group would count
    # the rows the WHERE rejected
    if any(
        c.where_row_arg
        and c.label == attrs[pred].label
        and c.address in attrs[pred].primary_members
        for pred in root_preds
        for c in concept_attrs.values()
    ) or any(
        edge_kind(group_edges, feeder, pred) == EdgeKind.CONSTRAINT
        for pred in root_preds
        for feeder in group_graph.predecessors(pred)
    ):
        return None
    inputs = sorted(sets.inputs_of(gid))
    if not inputs:
        return None
    if not all(
        concept_attr_fd_determines(concept_attrs, key, address) for address in inputs
    ):
        return None
    # An aggregate is a function of its grain only over the rows the
    # statement's filters keep: no unfiltered lookup holds its value.
    if any(
        attrs_.address in inputs
        and (
            attrs_.derivation in GROUPING_DERIVATIONS
            or attrs_.aggregate_operator is not None
        )
        for attrs_ in concept_attrs.values()
    ):
        return None
    if not any(
        key <= set(attrs[candidate].grain_components)
        for candidate in group_graph.nodes
        if candidate != FINAL_NODE_ID
        and attrs[candidate].derivation in GROUPING_DERIVATIONS
    ):
        return None

    dimension_root = _covering_dimension_root(root_preds, inputs, attrs, buckets)
    if dimension_root is not None:
        return RowProvider(
            dimension_root, drop=frozenset(root_preds) - {dimension_root}
        )
    bucket = GroupBucket(
        depth_label=DepthLabel.ROOT,
        derivation=Derivation.ROOT,
        grain_components=frozenset(),
        label=current.label,
        discriminator=f"basic_input:{'|'.join(sorted(key))}",
        dim_keys=frozenset(key),
        reason=RootReason.BASIC_INPUT,
        primary_members=list(inputs),
    )
    return RowProvider(bucket.group_id, drop=frozenset(root_preds), minted=bucket)


def _covering_dimension_root(
    root_ids: list[str],
    inputs: list[str],
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
) -> str | None:
    required = set(inputs)
    for root_id in root_ids:
        bucket = buckets.get(root_id)
        if (
            bucket is not None
            and bucket.reason
            in (RootReason.ENTITY, RootReason.BASIC_INPUT, RootReason.REGION)
            and required <= set(attrs[root_id].members)
        ):
            return root_id
    return None


def _absorb_group(
    gid: str,
    parent_gid: str,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
) -> None:
    """Fold group `gid`'s members into `parent_gid` and delete `gid`, so the
    parent node renders `gid`'s outputs in its own SELECT. Repoints `gid`'s
    consumers onto the parent; IO/contract refresh is left to the caller's
    `_concept_sets` rerun."""
    a = attrs[gid]
    pa = attrs[parent_gid]

    pa.primary_members = tuple(dict.fromkeys([*pa.primary_members, *a.primary_members]))
    pa.member_depths = {**a.member_depths, **pa.member_depths}

    pb = buckets.get(parent_gid)
    b = buckets.get(gid)
    if pb is not None and b is not None:
        for addr, node_id in zip(b.primary_members, b.primary_node_ids):
            if addr not in pb.primary_members:
                pb.primary_members.append(addr)
                pb.primary_node_ids.append(node_id)
        pb.member_depths = {**b.member_depths, **pb.member_depths}

    for succ in list(group_graph.successors(gid)):
        if succ == parent_gid or group_graph.has_edge(parent_gid, succ):
            continue
        kind = edge_kind(group_edges, gid, succ) or EdgeKind.LINEAGE
        add_edge(group_graph, group_edges, parent_gid, succ, kind)

    for edge in [e for e in group_edges if gid in e]:
        group_edges.pop(edge, None)
    group_graph.remove_node(gid)
    del attrs[gid]
    buckets.pop(gid, None)


def _renders_inline(
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    gid: str,
    parent: str,
) -> bool:
    """Whether WINDOW `parent` renders scalar BASIC `gid` in its own SELECT, so
    the group folds into it instead of forcing the window to materialize every
    passthrough column for a separate projection node.

    Gated to the one case the optimizer cannot express: `CollapseSingleParent`
    blocks BASIC-into-WINDOW, since a row projection can't ride a window
    node's SELECT through a generic fold (an AGGREGATE parent is its
    `basic_fold_into_group_is_safe`). A post-window filter needs no handling:
    none is injected yet, and placement never hosts a filter on a window
    group's own output."""
    a = attrs[gid]
    pa = attrs[parent]
    if pa.derivation != Derivation.WINDOW:
        return False
    if pa.grain_components != a.grain_components:
        return False
    # the window must already source every input, from its outputs or its
    # inputs: a spine lacking one needs a real join the fold can't create
    return sets.inputs_of(gid) <= sets.outputs_of(parent) | sets.inputs_of(parent)


def _inline_window(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    concept_attrs: dict[str, ConceptAttrs],
    gid: str,
) -> str | None:
    """The WINDOW that renders scalar BASIC `gid` inline, if any."""
    a = attrs[gid]
    if a.derivation != Derivation.BASIC or a.condition_atoms:
        return None
    # an aggregate or window member can't render in the parent's SELECT
    if any(
        m in concept_attrs
        and concept_attrs[m].derivation in ROW_SHAPE_BARRIER_DERIVATIONS
        for m in a.primary_members
    ):
        return None
    # The BASIC may also read a sibling the window already sources
    # (`round(lag(x))` reads `x` directly AND via the lag, so its parents are
    # the window and the BASIC the window reads): fall back to a partial
    # spine, which `_renders_inline` gates on carrying every input.
    parent = _regraft_candidate(
        group_graph, group_edges, attrs, sets, gid, allow_partial=False
    ) or _regraft_candidate(
        group_graph, group_edges, attrs, sets, gid, allow_partial=True
    )
    if parent is None or not _renders_inline(attrs, sets, gid, parent):
        return None
    return parent


def _elect_folds(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    concept_attrs: dict[str, ConceptAttrs],
) -> dict[str, str]:
    """Each scalar BASIC a WINDOW renders inline, to that WINDOW, elected over
    the graph stage 2 built. A fold target is a WINDOW, so no fold removes
    another's."""
    folds: dict[str, str] = {}
    for gid in group_graph.nodes:
        if gid == FINAL_NODE_ID:
            continue
        window = _inline_window(
            group_graph, group_edges, attrs, sets, concept_attrs, gid
        )
        if window is not None:
            folds[gid] = window
    return folds


def _fold_groups(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    folds: dict[str, str],
) -> None:
    for gid, window in folds.items():
        _absorb_group(gid, window, group_graph, group_edges, attrs, buckets)


def _elect_grouping_providers(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    environment: BuildEnvironment,
    folds: dict[str, str],
) -> dict[str, str]:
    """Each terminal scalar projection's grouping provider, elected over the
    graph stage 2 built. A fold outranks it: that projection keeps its grain
    and renders in its WINDOW."""
    providers: dict[str, str] = {}
    for gid in group_graph.nodes:
        if gid == FINAL_NODE_ID or gid in folds:
            continue
        provider = _terminal_basic_grouping_provider(
            group_graph, attrs, sets, gid, environment
        )
        if provider is not None:
            providers[gid] = provider
    return providers


def _state_projection_grains(
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    grouping: dict[str, str],
) -> None:
    """Place each terminal projection at its grouping provider's grain. No
    provider is a BASIC, so no statement reads another."""
    for gid, provider in grouping.items():
        grain = attrs[provider].grain_components
        attrs[gid].grain_components = grain
        if gid in buckets:
            buckets[gid].grain_components = grain


def _projection_placements(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    grouping: dict[str, str],
) -> dict[str, RowProvider]:
    """Each stated projection's edge onto its grouping provider and the
    lineage parents it replaces, read over the graph stage 2 built. A
    projection whose provider's grain an independent sibling co-grains on is
    not placed: it keeps its parents and takes a read."""
    placements: dict[str, RowProvider] = {}
    for gid, provider in grouping.items():
        if _grain_needed_by_independent_sibling(
            group_graph, attrs, gid, provider, grouping
        ):
            continue
        # Placed at the provider's grain, the projection has no use for a
        # finer relation the provider was built from. Joined back, it pairs
        # the provider's groups on a non-key (a region domain on a nullable
        # description) and drops or multiplies them.
        provider_ancestors = nx.ancestors(group_graph, provider)
        drop = frozenset(
            pred
            for pred in lineage_predecessors(group_graph, group_edges, gid)
            if pred in provider_ancestors
        )
        placements[gid] = RowProvider(provider, drop)
    return placements


def _place_projections(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    grouping: dict[str, str],
) -> frozenset[str]:
    """State each terminal projection's grain and, where no independent
    sibling needs that grain, its lineage: an edge from its grouping provider
    in place of the parents the provider was built from. Every projection
    feeds only FINAL, so no placement moves another group's ancestors.
    Returns the projections placed."""
    _state_projection_grains(attrs, buckets, grouping)
    placements = _projection_placements(group_graph, group_edges, attrs, grouping)
    for gid, placement in placements.items():
        _apply_row_provider(group_graph, group_edges, attrs, buckets, gid, placement)
    return frozenset(placements)


def _rehomeable(attrs: dict[str, GroupAttrs], gid: str, placed: frozenset[str]) -> bool:
    return (
        gid != FINAL_NODE_ID
        and gid not in placed
        and attrs[gid].derivation in _REGRAFTABLE_DERIVATIONS
    )


def _elect_read(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    gid: str,
) -> RowProvider | None:
    """`gid`'s read over the graph, in rank order: a full-coverage sibling,
    the dimension ROOT a BASIC reads its inputs off, a partial spine."""
    sibling = _regraft_candidate(
        group_graph, group_edges, attrs, sets, gid, allow_partial=False
    )
    if sibling is not None:
        return RowProvider(sibling)
    dimension = _synthetic_dimension_regraft_parent(
        group_graph, group_edges, attrs, sets, buckets, concept_attrs, gid
    )
    if dimension is not None:
        return dimension
    spine = _regraft_candidate(
        group_graph,
        group_edges,
        attrs,
        sets,
        gid,
        allow_partial=True,
        environment=environment,
    )
    return RowProvider(spine) if spine is not None else None


def _elect_reads(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    placed: frozenset[str],
) -> dict[str, RowProvider]:
    """Each unplaced regraftable group's read, elected over the folded graph:
    no election reads another's.

    Concrete datasource selection remains in `source_planning` and
    StrategyNode construction in `strategy_builder`.
    """
    reads: dict[str, RowProvider] = {}
    for gid in group_graph.nodes:
        if not _rehomeable(attrs, gid, placed):
            continue
        read = _elect_read(
            group_graph,
            group_edges,
            attrs,
            sets,
            buckets,
            concept_attrs,
            environment,
            gid,
        )
        if read is not None:
            reads[gid] = read
    return reads


def _apply_reads(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    placed: frozenset[str],
) -> None:
    """Re-home each read onto its sibling, dimension ROOT or spine, minting
    the ROOT when none covers its inputs, in place of the ROOT parents it
    replaces. Every read is elected before any is applied."""
    reads = _elect_reads(
        group_graph,
        group_edges,
        attrs,
        sets,
        buckets,
        concept_attrs,
        environment,
        placed,
    )
    for gid, read in reads.items():
        _apply_row_provider(group_graph, group_edges, attrs, buckets, gid, read)


def _apply_row_provider(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    gid: str,
    provider: RowProvider,
) -> None:
    minted = provider.minted
    if minted is not None and minted.group_id not in group_graph:
        group_graph.add_node(minted.group_id)
        attrs[minted.group_id] = GroupAttrs.from_bucket(minted)
        buckets[minted.group_id] = minted
    for pred in provider.drop:
        if group_graph.has_edge(pred, gid):
            remove_edge(group_graph, group_edges, pred, gid)
    parent = provider.parent
    if parent is None or group_graph.has_edge(parent, gid):
        return
    add_edge(group_graph, group_edges, parent, gid, EdgeKind.LINEAGE)
