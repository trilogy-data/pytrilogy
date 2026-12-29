"""An atom placed on a region domain: its grouping hosts and the rows and
outputs beside them."""

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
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
    candidates: list[str], buckets: dict[str, GroupBucket]
) -> tuple[str, ...]:
    """The select-phase windows over the rows: the WHERE keeps their rows
    before they rank them (a pre-window input filter), as it does where
    nothing pads. FINAL still tests the region's rows."""
    return tuple(
        gid for gid in candidates if buckets[gid].derivation == Derivation.WINDOW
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


def _outputs_beside_hosts(
    hosts: tuple[str, ...],
    buckets: dict[str, GroupBucket],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """Whether the statement outputs a row value no grouping host emits
    (`customer_id` beside `count(customer_id) by status`). FINAL reads it off
    the united row stream, unfiltered by the hosts' input atom, so the atom
    is applied there too. A lookup a host's grain determines (`state` of
    `user_id` beside `count(line_id)` by `user_id, product_id`) adds no row:
    restated at FINAL the atom would read its other columns off a side that
    pads the host's padded rows (`NullReject.final_restate_reads_padding`)."""
    emitted: set[str] = set()
    for gid in hosts:
        emitted |= set(buckets[gid].grain_components) | set(
            buckets[gid].primary_members
        )
    beside = {c.address for c in mandatory_list} - emitted
    return bool(beside) and not any(
        build_fd_determines_all(environment, buckets[gid].grain_components, beside)
        for gid in hosts
    )


def _domain_rows_beside_hosts(
    hosts: tuple[str, ...],
    buckets: dict[str, GroupBucket],
    group_graph: nx.DiGraph,
    mandatory_list: list[BuildConcept],
) -> bool:
    """Whether a region domain no host reads holds an output: FINAL unites its
    rows (the customers beside `max(target) by customer_id`, fed by the
    buckets) with the hosts' filtered ones, so the atom is applied there too."""
    outputs = {c.address for c in mandatory_list}
    feeding = {pred for gid in hosts for pred in group_graph.predecessors(gid)}
    return any(
        bucket.extent_spans
        and gid not in feeding
        and outputs & set(bucket.primary_members)
        for gid, bucket in buckets.items()
    )


def _region_domain_placement(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    scope: _PlacementScope,
) -> ConditionPlacement:
    buckets = scope.buckets
    group_graph = scope.group_graph
    mandatory_list = scope.mandatory_list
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
    hosts += _window_hosts(candidates, buckets)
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
        group_ids=(
            hosts + (FINAL_NODE_ID,)
            if hosts
            and (
                carried_by
                or _outputs_beside_hosts(
                    hosts, buckets, mandatory_list, scope.environment
                )
                or _domain_rows_beside_hosts(
                    hosts, buckets, group_graph, mandatory_list
                )
            )
            else hosts or (FINAL_NODE_ID,)
        ),
        reason=PlacementReason.FINAL_SPAN_DOMAIN,
        carried_by=carried_by,
    )
