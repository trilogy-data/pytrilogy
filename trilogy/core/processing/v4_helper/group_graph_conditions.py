"""The WHERE's atoms placed on the group graph: raw filters propagated to
the D1 roots and the conditions injected at their groups."""

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing import plan_trace

from .condition_placement import plan_condition_placements
from .constants import (
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    edges_of_kind,
    lineage_predecessors,
)
from .functional_dependency import (
    concept_attr_fd_determines,
)
from .group_graph_base import (
    Demand,
    _BuiltGroups,
    _GroupGraphInputs,
    _scan_columns,
    trace_group_graph,
)
from .models import (
    ConceptAttrs,
    ConceptSets,
    GroupAttrs,
    GroupBucket,
)
from .placement_base import PlacementReason
from .region_coverage import read_tested_rows
from .region_domain_streams import (
    detach_final_one_row_gates,
    detach_final_span_domain_producers,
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
        for gid in placement.carried_by:
            attrs[gid].keeps_rejected_rows = True
    read_tested_rows(
        group_graph,
        group_edges,
        buckets,
        placements,
        demand.output_addresses,
        demand.environment,
    )
    detach_final_span_domain_producers(group_graph, group_edges, buckets, placements)
    detach_final_one_row_gates(group_graph, group_edges, buckets, placements, keyspace)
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
    merge into a spurious all-NULL output row).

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
