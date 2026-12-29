"""The narrowings of an atom's hosts: cross-grain, unbarred, within a
producer's closure, joined rows and the disconnected gate."""

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Granularity
from trilogy.core.exceptions import DisconnectedConceptsException
from trilogy.core.models.build.condition_null_proofs import padding_disjuncts
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.processing.discovery_utility import (
    _output_is_rootless,
    tests_stored_scalars,
)
from trilogy.core.processing.node_generators.presence_probe import is_presence_probe

from .constants import DepthLabel, EdgeKind
from .edges import edges_of_kind
from .joined_rows import joined_rows_group
from .models import GroupBucket, JoinedRows
from .placement_base import (
    _EMITS_GROUP_BY,
    ConditionPlacement,
    PlacementReason,
    _is_global,
    _PlacementScope,
    _producer_groups,
)
from .placement_relation_hosts import _at_final, _never_padded_side, _relation_side_keys


def _producer_closures(
    row_inputs: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    group_outputs: dict[str, set[str]],
) -> list[set[str]]:
    closures: list[set[str]] = []
    for addr in row_inputs:
        producers = [
            gid
            for gid, b in buckets.items()
            if b.depth_label == DepthLabel.D0 and addr in group_outputs[gid]
        ]
        if not producers:
            continue
        reach: set[str] = set(producers)
        for producer in producers:
            reach |= nx.descendants(group_graph, producer)
        closures.append(reach)
    return closures


def _aggregate_outputs(
    row_inputs: set[str],
    buckets: dict[str, GroupBucket],
) -> set[str]:
    return {
        addr
        for addr in row_inputs
        if any(
            b.derivation in _EMITS_GROUP_BY and addr in set(b.primary_members)
            for b in buckets.values()
        )
    }


def _routes_to_final_for_cross_grain_aggregates(
    agg_outputs: set[str],
    buckets: dict[str, GroupBucket],
) -> bool:
    if not agg_outputs:
        return False
    agg_grains = {
        frozenset(b.grain_components)
        for b in buckets.values()
        if b.derivation in _EMITS_GROUP_BY and set(b.primary_members) & agg_outputs
    }
    return len(agg_grains) > 1


def _reads_every_producer(
    gid: str, producers: set[str], scope: "_PlacementScope"
) -> bool:
    """`gid` reads each producer's value: by lineage, or as its own constraint
    feeder. A feeder joined onto a group upstream is not passed on, so a host
    reaching it only through that group never sees its value."""
    feeders = {
        u for u, v in edges_of_kind(scope.group_edges, EdgeKind.CONSTRAINT) if v == gid
    }
    reach = (
        nx.ancestors(scope.lineage_only, gid) if gid in scope.lineage_only else set()
    )
    return all(p in reach or p in feeders for p in producers)


def _on_kept_side(atom: BoolExpr, row_inputs: set[str], scope: _PlacementScope) -> bool:
    """An atom over a never-padded side's own columns filters that rowset,
    which the joined rows read (`_never_padded_side`). Only a side keyed by
    the join key: a filter of a finer side's rows drops no partner, and
    FINAL reads the partner's own rows back. Not an atom holding on NULL,
    which those rows pass."""
    if not padding_disjuncts(atom) or row_inputs & scope.scoped_join_member_addresses:
        return False
    return any(
        b.derivation == Derivation.ROWSET
        and row_inputs <= set(b.primary_members)
        and _never_padded_side(gid, scope)
        and b.grain_components <= _relation_side_keys(gid, b, scope)
        for gid, b in scope.buckets.items()
    )


def _row_ancestors(gid: str, scope: _PlacementScope) -> set[str]:
    """The groups `gid`'s rows come through: its ancestors, less those it
    reaches only across a set it reads (`Filters.gate_on_a_set_filters_no_row`)."""
    rows = nx.DiGraph()
    rows.add_nodes_from(scope.group_graph.nodes)
    rows.add_edges_from(
        (u, v)
        for u, v in scope.group_graph.edges
        if scope.group_edges[(u, v)].kind != EdgeKind.EXISTENCE
    )
    return nx.ancestors(rows, gid)


def _gated_totals(
    atom: BoolExpr, candidates: list[str], scope: _PlacementScope
) -> list[str]:
    """The totals that read a gate of one-row values, where they are all that is
    shown: each is one row whatever the gate keeps, so it aggregates none."""
    if not tests_stored_scalars(atom, scope.read_only):
        return []
    totals = {
        reader
        for gid in candidates
        for reader in {gid, *scope.group_graph.successors(gid)} & scope.main_lineage
        if reader in scope.buckets
        and scope.buckets[reader].derivation == Derivation.AGGREGATE
        and _is_global(scope.buckets[reader])
    }
    held = {m for gid in totals for m in scope.buckets[gid].primary_members}
    shown = {c.address for c in scope.mandatory_list}
    return sorted(totals) if shown <= held else []


def _disconnected_gate(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    scope: _PlacementScope,
) -> list[ConditionPlacement] | None:
    """FINAL for a gate only groups disconnected from rootless outputs
    produce; a typed error for one beside real datasource outputs."""
    main_lineage = scope.main_lineage
    mandatory_list = scope.mandatory_list
    # A gate whose row inputs are only producible by groups disconnected
    # from the mandatory outputs (e.g. `where x = 1` beside a rootless
    # `unnest([...])`/constant output) has no covering contributor to host
    # it: its own root group is pruned from FINAL assembly, silently
    # dropping the filter. Route it to FINAL, which cross-joins the gate's
    # scan (the FINAL merge dedups to the output grain, so the gate acts as
    # a 0/1-row EXISTS gate). Restricted to rootless outputs: a disconnected
    # filter beside a real datasource output is a missing join and already
    # raised at the connectivity pre-gate, so it never reaches here.
    if totals := _gated_totals(atom, candidates, scope):
        return [
            ConditionPlacement(atom, tuple(totals), PlacementReason.DISCONNECTED_GATE)
        ]
    if (
        mandatory_list
        and candidates
        and (
            _output_is_rootless(mandatory_list)
            or all(c.granularity == Granularity.SINGLE_ROW for c in atom.row_arguments)
        )
        and all(gid not in main_lineage for gid in candidates)
    ):
        return [_at_final(atom, PlacementReason.DISCONNECTED_GATE)]
    # A row atom whose EVERY candidate host lies outside the main
    # lineage (with real datasource outputs; the rootless case became
    # a FINAL EXISTS gate above) has no host FINAL assembly will keep:
    # the condition-only group covers no mandatory output, so it is
    # pruned and the WHERE silently vanishes (`where year = 2001` over
    # rowset outputs that never expose year). No join relates the
    # gate's rows to the outputs; rowset islanding diagnoses the same
    # shape as disconnected, so raise the same typed error.
    if (
        mandatory_list
        and candidates
        and not atom.existence_arguments
        and all(gid not in main_lineage for gid in candidates)
    ):
        input_addrs = sorted(row_inputs)
        output_addrs = sorted({c.address for c in mandatory_list})
        raise DisconnectedConceptsException(
            f"WHERE input(s) {input_addrs} cannot be related to the "
            f"query outputs {output_addrs}: no join or merge connects "
            "the filter's source to any output-producing source. Add a "
            "join/merge relating them, or select a concept from the "
            "filter's model.",
            subgraphs=[output_addrs, input_addrs],
        )
    return None


def _joined_rows_placement(
    atom: BoolExpr, row_inputs: set[str], scope: _PlacementScope
) -> list[ConditionPlacement] | None:
    host = joined_rows_group(scope.buckets)
    # a presence probe reads its side's own key, which joined rows read
    # through the padded join coalesce away (`Rowsets.presence_probe_reads_own_side`)
    probe_lost = any(is_presence_probe(a) for a in row_inputs) and (
        joined_rows_group(scope.buckets, JoinedRows.PADDED) is not None
    )
    if (
        host is not None
        and row_inputs <= scope.reachable_input(host)
        and not probe_lost
        and not _on_kept_side(atom, row_inputs, scope)
    ):
        return [ConditionPlacement(atom, (host,), PlacementReason.JOINED_ROWS)]
    return None


def _within_producer_closures(
    atom: BoolExpr, row_inputs: set[str], candidates: list[str], scope: _PlacementScope
) -> tuple[list[str], list[ConditionPlacement] | None]:
    """The candidates inside every producer's closure, less set producers
    for a membership, or FINAL where only set producers remain."""
    closures = _producer_closures(
        row_inputs, scope.group_graph, scope.buckets, scope.group_outputs
    )
    restricted = [gid for gid in candidates if all(gid in reach for reach in closures)]
    # A self-contained membership whose ONLY hosts are membership-set
    # producers (output and set share one scan, so the set's producer is
    # the sole candidate) has nowhere neutral to land: placing it on a
    # producer is self-referential. Route to FINAL, where each set is a
    # subselect feeder. Memberships with a real consumer candidate (`x
    # in <set>` over a separate output aggregate) are untouched.
    if atom.existence_arguments and restricted:
        neutral = [g for g in restricted if g not in scope.existence_set_producers]
        if not neutral:
            return restricted, [_at_final(atom, PlacementReason.FINAL_RECONVERGENCE)]
        restricted = neutral
    return restricted, None


def _cross_grain_hosts(
    row_inputs: set[str], restricted: list[str], scope: _PlacementScope
) -> list[str] | None:
    """The hosts left for a gate over aggregates of several grains, or None
    for a gate that is not one."""
    agg_outputs = _aggregate_outputs(row_inputs, scope.buckets)
    if not _routes_to_final_for_cross_grain_aggregates(agg_outputs, scope.buckets):
        return None
    # A gate over aggregates of several grains filters the rows every
    # selected aggregate and window reads (`sum(x) by *` included): host
    # it on the row stream that joins its inputs, never on a group that
    # produces one of them. FINAL only when no such host exists.
    # a group producing a row column the atom reads beside them (the
    # `height` of `height > 3 or ...`) is the row stream itself
    producers = set(_producer_groups(agg_outputs, scope.buckets, scope.group_outputs))
    return [
        gid
        for gid in restricted
        if gid not in producers and _reads_every_producer(gid, producers, scope)
    ]


def _unbarred_hosts(
    row_inputs: set[str], restricted: list[str], scope: _PlacementScope
) -> list[str]:
    # Drop hosts sitting downstream of a d0 row-shape barrier the
    # atom's own producers don't already consume: conditions cannot be
    # pushed past row-shape changes. A cross-boundary atom (an OR of
    # two boundaries' presence probes) can end up with only such hosts;
    # its correct home is then FINAL, above every barrier.
    if not restricted:
        return restricted
    group_graph = scope.group_graph
    producer_groups = _producer_groups(row_inputs, scope.buckets, scope.group_outputs)
    consumed_barriers: set[str] = set(producer_groups)
    for producer in producer_groups:
        consumed_barriers |= nx.ancestors(group_graph, producer)
    # only a barrier the atom's rows flow through: a side input joined
    # in beside them (a `subset join`ed rowset) reshapes nothing it reads,
    # nor does a set the host reads by subselect
    return [
        gid
        for gid in restricted
        if not any(
            nx.ancestors(group_graph, barrier) & consumed_barriers
            for barrier in (scope.d0_group_ids & _row_ancestors(gid, scope))
            - consumed_barriers
        )
    ]
