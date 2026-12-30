"""An atom placed on a region domain: its grouping hosts. Whether FINAL tests it
too is `region_coverage`'s to say."""

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.condition_null_proofs import gather_non_null_proofs
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import build_fd_determines_all
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.keyspace import Keyspace

from .constants import FINAL_NODE_ID, EdgeKind
from .edges import EdgeMap, edge_kind
from .group_graph_base import tests_beside_grouping
from .keyspace_entities import lineage_reads
from .models import GroupBucket
from .placement_base import (
    ConditionPlacement,
    PlacementReason,
    _emits_group_by,
    _is_global,
    _PlacementScope,
    _rows_filtered_by,
)


def _over_aggregates_by_span(
    row_inputs: set[str],
    buckets: dict[str, GroupBucket],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """Every input is an aggregate keyed on a region domain's spans: a value
    per member of the region, 0 on the member no fact row references."""
    spans = [
        keyspace.entities_of(bucket.extent_spans)
        for bucket in buckets.values()
        if bucket.extent_spans
    ]
    if not spans or not row_inputs:
        return False
    for address in row_inputs:
        concept = environment.concepts.get(address)
        if concept is None or not isinstance(concept.lineage, BuildAggregateWrapper):
            return False
        keys = keyspace.keys_of(address)
        if not keys or not any(keys <= s for s in spans):
            return False
    return True


def _grain_within_a_span(bucket: GroupBucket, buckets: dict[str, GroupBucket]) -> bool:
    grain = set(bucket.grain_components)
    return bool(grain) and any(
        grain <= b.extent_spans for b in buckets.values() if b.extent_spans
    )


def _keeps_groups_whole(
    bucket: GroupBucket, row_inputs: set[str], scope: _PlacementScope
) -> bool:
    """Each group of `bucket`, keyed within a span, reads one value of every
    aggregate in `row_inputs`: a total by region does of a count by region,
    not of a count by its cities."""
    return _grain_within_a_span(bucket, scope.buckets) and build_fd_determines_all(
        scope.environment,
        bucket.grain_components,
        frozenset().union(*(scope.keyspace.keys_of(a) for a in row_inputs)),
    )


def _lineage_closure(addresses: set[str], environment: BuildEnvironment) -> set[str]:
    """`addresses` and every concept their lineage reads, transitively."""
    seen: set[str] = set()
    stack = list(addresses)
    while stack:
        address = stack.pop()
        if address not in seen:
            seen.add(address)
            stack.extend(lineage_reads(address, environment))
    return seen


def _reads_region_domain(
    gid: str,
    buckets: dict[str, GroupBucket],
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
) -> bool:
    return any(
        pred in buckets
        and buckets[pred].extent_spans
        and edge_kind(group_edges, pred, gid) == EdgeKind.LINEAGE
        for pred in group_graph.predecessors(gid)
    )


def _region_domain_grouping_hosts(
    candidates: list[str],
    buckets: dict[str, GroupBucket],
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
) -> tuple[str, ...]:
    """The candidate grouping groups a region domain feeds. Such a group is
    evaluated over the region's rows (`count(order_id) by customer_id`,
    `count(customer_id) by status`): the domain's rows and the solid stream
    unite on its input, below FINAL, so an atom restated "where the domain's
    rows join back" belongs there, on every united row before the aggregate.
    Restated at FINAL instead it would filter aggregated rows by a per-row
    value (fanning out through its producer, or silently dropping the rows
    the aggregate should have lost)."""
    return tuple(
        gid
        for gid in candidates
        if _emits_group_by(gid, buckets)
        and _reads_region_domain(gid, buckets, group_graph, group_edges)
    )


def _window_hosts(
    candidates: list[str],
    hosts: tuple[str, ...],
    buckets: dict[str, GroupBucket],
    group_graph: nx.DiGraph,
) -> tuple[str, ...]:
    """The select-phase windows over the rows: the WHERE keeps their rows
    before they rank them (a pre-window input filter), as it does where
    nothing pads. FINAL still tests the region's rows. A window over a
    grouping host's own groups ranks rows that host already filtered, which no
    longer hold the value tested."""
    return tuple(
        gid
        for gid in candidates
        if buckets[gid].derivation == Derivation.WINDOW
        and not any(
            h in hosts and buckets[h].grain_components == buckets[gid].grain_components
            for h in group_graph.predecessors(gid)
        )
    )


def _row_scalar_hosts(
    row_inputs: set[str],
    candidates: list[str],
    buckets: dict[str, GroupBucket],
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
) -> tuple[str, ...]:
    """A shown scalar evaluated over the region's rows, beside the value the
    atom tests: FINAL reads it by the select's keys, which name no row."""
    return tuple(
        gid
        for gid in candidates
        if tests_beside_grouping(group_graph, group_edges, buckets, gid)
        and any(
            pred in buckets
            and row_inputs & set(buckets[pred].primary_members)
            and edge_kind(group_edges, pred, gid) == EdgeKind.CONSTRAINT
            for pred in group_graph.predecessors(gid)
        )
    )


def _aggregates_read_by(
    scalars: tuple[str, ...], candidates: list[str], scope: _PlacementScope
) -> tuple[str, ...]:
    return tuple(
        gid
        for gid in candidates
        if _emits_group_by(gid, scope.buckets)
        and any(
            edge_kind(scope.group_edges, gid, scalar) == EdgeKind.LINEAGE
            for scalar in scalars
        )
    )


def _totals_past_hosts(
    row_inputs: set[str],
    hosts: tuple[str, ...],
    candidates: list[str],
    scope: _PlacementScope,
) -> tuple[str, ...]:
    """Where the totals reading rows no host filtered test the atom: FINAL can
    drop a row and not what one row already sums. A total of aggregates tests it
    on their groups, where the atom keeps or drops each whole, else each of them
    on its own input."""
    tested = [scope.keyspace.keys_of(address) for address in row_inputs]
    out: list[str] = []
    for gid in candidates:
        if (
            gid not in scope.main_lineage
            or not _emits_group_by(gid, scope.buckets)
            or not _is_global(scope.buckets[gid])
            or _rows_filtered_by(gid, hosts, scope, {})
        ):
            continue
        finer = [
            p
            for p in candidates
            if _emits_group_by(p, scope.buckets)
            and edge_kind(scope.group_edges, p, gid) == EdgeKind.LINEAGE
            and not all(
                keys and keys <= scope.buckets[p].grain_components for keys in tested
            )
        ]
        out.extend(finer or [gid])
    return tuple(dict.fromkeys(out))


def _region_domain_placement(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    scope: _PlacementScope,
) -> ConditionPlacement:
    buckets = scope.buckets
    group_graph = scope.group_graph
    # an atom over aggregates BY the span (`count(return_id) by
    # item_sk = 0`) is a per-member value. Applied on the input of
    # a sibling aggregate keyed by the span it would drop the
    # member's rows there, and the domain pads the member back
    # (`count(sale_id) by item_sk`): that pair unites at FINAL. A
    # host grouped by something else (`count(customer_id) by
    # status`, or by a region of the members tested) still takes it on its
    # input rows, member by member.
    # So does a ROLLUP pass keyed by the span: nothing pads a
    # member back above it, and FINAL would test its subtotal rows.
    hosts = _region_domain_grouping_hosts(
        candidates, buckets, group_graph, scope.group_edges
    )
    # an aggregate the atom's own value reads is decided before the atom
    # (`order_status` of `min(amount) by user_id`): it never filters its
    # input
    read = _lineage_closure(row_inputs, scope.environment)
    hosts = tuple(h for h in hosts if not read & set(buckets[h].primary_members))
    hosts += _window_hosts(candidates, hosts, buckets, group_graph)
    scalars = _row_scalar_hosts(
        row_inputs, candidates, buckets, group_graph, scope.group_edges
    )
    # a row the atom rejects is no member without one: where the atom keeps the
    # second and the scalar holds none, it hands FINAL both, beside the value
    # tested
    carried_by = (
        ()
        if row_inputs <= gather_non_null_proofs(atom)
        else tuple(
            s
            for s in scalars
            if not _reads_region_domain(s, buckets, group_graph, scope.group_edges)
        )
    )
    hosts += tuple(s for s in scalars if s not in carried_by)
    hosts += _aggregates_read_by(carried_by, candidates, scope)
    if _over_aggregates_by_span(row_inputs, buckets, scope.keyspace, scope.environment):
        hosts = tuple(
            h
            for h in hosts
            if buckets[h].nulls_grouping_keys
            or not _keeps_groups_whole(buckets[h], row_inputs, scope)
        )
    hosts += _totals_past_hosts(row_inputs, hosts, candidates, scope)
    return ConditionPlacement(
        atom=atom,
        group_ids=((*hosts, FINAL_NODE_ID) if carried_by or not hosts else hosts),
        reason=PlacementReason.FINAL_SPAN_DOMAIN,
        carried_by=carried_by,
    )
