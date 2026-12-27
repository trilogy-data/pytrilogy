"""An atom's upstream-most placements: the hosts reading unfiltered rows and
the set gates FINAL pairs."""

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_utility import membership_set_addresses
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines_all,
    strict_fd_closure,
    strict_fd_determines_all,
)
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.processing.condition_absence import args_holding_on_absent

from .constants import FINAL_NODE_ID, IN_SET_PLAN, EdgeKind
from .edges import edge_kind
from .group_graph_base import tests_beside_grouping
from .models import pairing_keys
from .placement_base import (
    _EMITS_GROUP_BY,
    ConditionPlacement,
    PlacementReason,
    _aggregate_keys,
    _emits_group_by,
    _is_global,
    _PlacementScope,
    _row_columns,
    _rows_filtered_by,
)
from .placement_elected_hosts import _upstream_most
from .placement_exposing import _uncovered_exposing_output_contributor
from .placement_relation_hosts import (
    _at_final,
    _reads_stored_aggregate,
    _window_over_rows,
)


def _set_keyed_by_its_groups(gid: str, scope: "_PlacementScope") -> bool:
    """A set whose condition needs a group of an aggregate whose keys
    determine its value (`tree_form ? max(height) by city, tree_form > 2`):
    the group forms only where a gated row holds that value, so a value read
    off an ungated row is one a gated row also has. Not where the keys miss
    the value: B's broadleaf passed by its city's count, which no gated
    broadleaf formed (`Filters.set_rows_pass_an_or_gate`)."""
    env = scope.environment
    sets = [
        (lineage.where.conditional, content.address)
        for member in scope.buckets[gid].primary_members
        if isinstance(lineage := env.concepts[member].lineage, BuildFilterItem)
        and isinstance(content := lineage.content, BuildConcept)
    ]
    return any(
        arg.is_aggregate
        and arg.address not in args_holding_on_absent(condition)
        and arg.grain is not None
        and (keys := set(pairing_keys(arg.grain.components)))
        and build_fd_determines_all(env, keys, {value})
        for condition, value in sets
        for arg in condition.row_arguments
    )


def _joins_gated_rows(
    gid: str, hosts: tuple[str, ...], atom: BoolExpr | None, scope: "_PlacementScope"
) -> bool:
    """A scalar joins a relation a host filtered, one row or one whole group of
    which the gate keeps or drops: what it rejects has no row to join."""
    if atom is None or any(atom.existence_arguments):
        return False
    memo: dict[str, bool] = {}
    return any(
        h in scope.buckets
        and edge_kind(scope.group_edges, h, gid) == EdgeKind.LINEAGE
        and _rows_filtered_by(h, hosts, scope, memo)
        and (_same_rows(gid, h, scope) or _decides(h, atom, scope))
        for h in scope.group_graph.predecessors(gid)
    )


def _same_rows(gid: str, window: str, scope: "_PlacementScope") -> bool:
    bucket = scope.buckets[window]
    return (
        bucket.derivation == Derivation.WINDOW
        and bool(bucket.grain_components)
        and bucket.grain_components == scope.buckets[gid].grain_components
    )


def _decides(gid: str, atom: BoolExpr, scope: "_PlacementScope") -> bool:
    """Every row of a group of the aggregate `gid` gets one answer of `atom`."""
    bucket = scope.buckets[gid]
    return (
        _emits_group_by(gid, scope.buckets)
        and not _is_global(bucket)
        and all(
            c.is_aggregate or c.derivation == Derivation.ROOT
            for c in atom.row_arguments
        )
        and build_fd_determines_all(
            scope.environment,
            bucket.grain_components,
            _aggregate_keys(atom) | _row_columns(atom),
        )
    )


def _hosts_reading_unfiltered_rows(
    chosen: tuple[str, ...],
    candidates: list[str],
    scope: "_PlacementScope",
    windows: bool = False,
    atom: BoolExpr | None = None,
) -> tuple[str, ...]:
    """Aggregates below a GROUP BY host that read rows the host never filtered.

    A host's aggregate value joined beside another row stream (a filtered
    aggregate's condition `sum(x) by *` beside the root rows it is evaluated on)
    filters only the rows that value is computed from; the consumer aggregates
    the other stream, so it hosts the atom itself. So does a window numbering
    rows, below the host or beside it (`windows`;
    `Filters.window_counts_ungated_rows`, `Filters.window_beside_host_counts_ungated_rows`),
    unless the atom reads a set, which a window's input filter cannot render
    (240967)."""
    buckets = scope.buckets
    host_graph = scope.host_graph
    if not any(_emits_group_by(gid, buckets) for gid in chosen):
        return ()
    below = set().union(*(nx.descendants(host_graph, gid) for gid in chosen))
    pool = [
        gid
        for gid in candidates
        if gid in scope.main_lineage
        and (
            gid in below
            and (
                buckets[gid].derivation in _EMITS_GROUP_BY
                or tests_beside_grouping(
                    scope.group_graph, scope.group_edges, buckets, gid
                )
            )
            or (windows or _reads_stored_aggregate(gid, scope))
            and _window_over_rows(gid, scope)
        )
    ]
    # a set's own rows pass the gate too, once the groups they read are hosted
    set_filters = (
        [
            gid
            for gid in below
            if gid in scope.main_lineage
            and buckets[gid].derivation == Derivation.FILTER
            and (gid in candidates or not _set_keyed_by_its_groups(gid, scope))
        ]
        if IN_SET_PLAN.get()
        else []
    )
    # a set is no input filter of a window: the rows it numbers are gated on
    # the scan it reads (`Filters.window_numbers_rows_a_set_gate_rejects`)
    if not windows:
        set_filters += [
            gid
            for gid in buckets
            if gid in scope.main_lineage
            and gid not in pool
            and _window_over_rows(gid, scope)
        ]
    hosts = tuple(chosen)
    # an added host filters only what reads through it: re-check the rest
    while True:
        memo: dict[str, bool] = {}
        extra = [
            gid
            for gid in pool
            if not _rows_filtered_by(gid, hosts, scope, memo)
            and not (
                buckets[gid].derivation == Derivation.BASIC
                and _joins_gated_rows(gid, hosts, atom, scope)
            )
        ]
        if not extra:
            # gated on the row scan they read, which joins the atom's
            # aggregates as columns
            extra = [
                root
                for gid in set_filters
                if not _rows_filtered_by(gid, hosts, scope, memo)
                and not _pairs_on_gated_group(gid, hosts, atom, scope)
                for root in _row_scans(gid, scope) or [gid]
                if root not in hosts
            ]
            set_filters = []
        if not extra:
            return hosts[len(chosen) :]
        hosts += tuple(_upstream_most(extra, host_graph))


def _row_scans(gid: str, scope: "_PlacementScope") -> list[str]:
    """The scans `gid` reads; beside a scan of rows, a dimension peel holds
    entities the gate reads nothing of."""
    scans = [
        p
        for p in scope.host_graph.predecessors(gid)
        if p in scope.buckets and scope.buckets[p].derivation == Derivation.ROOT
    ]
    return [p for p in scans if not scope.buckets[p].anchor_keys] or scans


def _final_pairs_set_gates(atom: BoolExpr, scope: "_PlacementScope") -> bool:
    """Whether FINAL can re-apply a membership atom: each aggregate it reads
    beside the set pairs on keys a select-phase contributor holds, or looks
    up off a held key (`max(height) by tree_form` beside rows holding
    `species`). A key only the rows' identity determines (`city` of `tree_id`)
    is no column the contributor planned, and a gate that holds on an absent
    group is carried on a side holding its keys outright: else FINAL would
    pair the gate on nothing."""
    held = {c.address for c in scope.mandatory_list}
    for gid in scope.group_graph.predecessors(FINAL_NODE_ID):
        if gid not in scope.nested_ids and (b := scope.buckets.get(gid)) is not None:
            held |= set(b.primary_members) | scope.carried[gid]
    environment = scope.environment
    identities = {k for k in held if strict_fd_determines_all(environment, {k}, held)}
    looked_up = strict_fd_closure(environment, held - identities) | held
    absent = args_holding_on_absent(atom)
    return all(
        set(pairing_keys(c.grain.components))
        <= (held if c.address in absent else looked_up)
        for c in atom.row_arguments
        if c.is_aggregate and c.address not in held
    )


def _pairs_on_gated_group(
    gid: str, chosen: tuple[str, ...], atom: BoolExpr | None, scope: "_PlacementScope"
) -> bool:
    """A set's filter reads its condition's aggregates off one group whose
    rows passed a host and whose grain decides what it shows
    (`species ? sum(height) by species < 6`): its rows passed too. Read off
    two (`sum(height) by tree_form - min(height) by species`), or off a group
    finer than none of its rows (`species ? sum(height) by city = 2`), its
    rows are the ungated scan's (`Filters.set_rows_pass_a_row_gate`). So are
    they paired on a gated group whose grain decides the gate itself (`max(height)
    by city, tree_form > 3` beside the `city, tree_form` maxima): a kept group
    keeps every row of it."""
    buckets, environment = scope.buckets, scope.environment
    lineages = [
        lineage
        for m in buckets[gid].primary_members
        if isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
    ]
    reads = {
        c.address
        for lineage in lineages
        for c in lineage.where.row_arguments
        if c.is_aggregate
    }
    shown = {
        c.address
        for lineage in lineages
        for c in [lineage.content]
        if isinstance(c, BuildConcept)
    }
    gate_keys = (
        _aggregate_keys(atom) if atom is not None and not _row_columns(atom) else None
    )
    memo: dict[str, bool] = {}
    for h in scope.group_graph.predecessors(gid):
        if not (
            h in buckets
            and reads & set(buckets[h].primary_members)
            and _emits_group_by(h, buckets)
            and not _is_global(buckets[h])
            and _rows_filtered_by(h, chosen, scope, memo)
        ):
            continue
        grain = buckets[h].grain_components
        if (
            reads <= set(buckets[h].primary_members)
            and build_fd_determines_all(environment, grain, shown)
        ) or (
            gate_keys is not None
            and build_fd_determines_all(environment, grain, gate_keys)
        ):
            return True
    return False


def _upstream_most_placements(
    atom: BoolExpr,
    chosen_groups: tuple[str, ...],
    unbarred: list[str],
    scope: _PlacementScope,
) -> list[ConditionPlacement]:
    chosen_groups += _hosts_reading_unfiltered_rows(
        chosen_groups,
        unbarred,
        scope,
        windows=not any(atom.existence_arguments),
        atom=atom,
    )
    out = [
        ConditionPlacement(
            atom=atom,
            group_ids=chosen_groups,
            reason=PlacementReason.UPSTREAM_MOST,
        )
    ]
    if (
        scope.mandatory_list
        and (not membership_set_addresses(atom) or _final_pairs_set_gates(atom, scope))
        and _uncovered_exposing_output_contributor(chosen_groups, atom, scope)
    ):
        out.append(_at_final(atom, PlacementReason.FINAL_UNCOVERED_CONTRIBUTOR))
    return out
