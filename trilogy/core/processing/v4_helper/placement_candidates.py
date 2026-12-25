"""An atom's candidate groups, and the entity peels beside a row stream."""

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Granularity
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines_all

from .models import GroupBucket, RootReason
from .placement_base import _PlacementScope


def _candidate_groups(
    atom: BoolExpr, row_inputs: set[str], scope: "_PlacementScope"
) -> list[str]:
    buckets = scope.buckets
    group_members = scope.group_members
    # No group feeding a RECURSIVE group hosts a row atom: filtering the edge
    # set changes reachability (the walk seeds from and steps through the same
    # rows). The recursion itself applies the atom to its finished walk.
    recursion_inputs = {
        anc
        for gid, bucket in buckets.items()
        if bucket.derivation == Derivation.RECURSIVE
        for anc in nx.ancestors(scope.lineage_ancestors_graph, gid)
    }
    candidates = [
        gid
        for gid in group_members
        if gid not in scope.d1_root_ids
        and gid not in recursion_inputs
        and row_inputs <= scope.reachable_input(gid)
    ]
    if not candidates:
        # No single group (with its ancestors) covers every input, but each
        # input may still be produced by SOME group (a rowset output compared
        # against a bare aggregate co-grained over that same rowset): the
        # branches only reconverge at FINAL, so return empty and let the
        # caller route the atom there. Raise only for an input no group
        # produces at all; that predicate would otherwise be silently dropped.
        produced = set().union(*group_members.values()) if group_members else set()
        missing = row_inputs - produced
        if missing:
            raise ValueError(
                f"Could not place condition atom {atom}: row inputs "
                f"{sorted(missing)} not produced by any group."
            )
        return []
    hosts: list[str] = []
    for gid in candidates:
        bucket = buckets.get(gid)
        if bucket is None:
            hosts.append(gid)
            continue
        if bucket.derivation == Derivation.UNNEST:
            continue
        # A WINDOW group can host an atom as a pre-window input filter (the
        # strategy builder peels it into a wrapper below the window), but an
        # atom over the window's OWN output has no pre-window rendering.
        if bucket.derivation == Derivation.WINDOW and (
            row_inputs & set(bucket.primary_members)
        ):
            continue
        hosts.append(gid)
    # A stored scalar's own scan tests it: a row stream reaches it only past the
    # total a gate reads (`count(fun) by * > 6 and fun > 40`).
    if all(
        c.derivation == Derivation.ROOT and c.granularity == Granularity.SINGLE_ROW
        for c in atom.row_arguments
    ):
        holders = [gid for gid in hosts if row_inputs <= group_members[gid]]
        hosts = holders or hosts
    # A constant has no rows of its own to filter: hosting the atom, it
    # would read the atom's inputs off its parents, past any aggregate
    # between them and the rows (`height` under `sum(height) by city`). A
    # gate's aggregate it does read.
    rowed = [
        gid
        for gid in hosts
        if gid not in buckets or buckets[gid].derivation != Derivation.CONSTANT
    ]
    gated = all(c.derivation != Derivation.ROOT for c in atom.row_arguments)
    return rowed or (hosts if gated else [])


def _entity_peels_beside_row_stream(
    candidates: list[str],
    buckets: dict[str, GroupBucket],
    group_members: dict[str, set[str]],
    main_lineage: set[str],
    row_inputs: set[str],
    environment: BuildEnvironment,
) -> list[str]:
    """Entity peels that can host a row atom held only by a row stream FINAL
    never merges, and aggregate peels the atom is a function of beside one
    it does. The stream carries no output, so an atom elected onto it
    alone is dropped; a peel re-plans its rows from the datasources and,
    joined through the stream's copy of its key, keeps only the entities with
    a qualifying row."""
    streams = [
        gid
        for gid in candidates
        if gid in buckets and buckets[gid].reason is RootReason.ROW_STREAM
    ]
    if not streams:
        return []
    merged = any(gid in main_lineage for gid in streams)
    return [
        gid
        for gid in sorted(main_lineage)
        if gid not in candidates
        and gid in buckets
        and buckets[gid].anchor_keys
        and any(buckets[gid].anchor_keys <= group_members[s] for s in streams)
        and (not merged or _aggregate_peel_of(gid, buckets, row_inputs, environment))
    ]


def _aggregate_peel_of(
    gid: str,
    buckets: dict[str, GroupBucket],
    row_inputs: set[str],
    environment: BuildEnvironment,
) -> bool:
    """A peel of aggregates holds one row per group of the rows it summarizes,
    so it hosts its keys as the stream does and is joined preserved: when its
    keys determine the atom, it applies the atom itself
    (`SelectGrain.unfiltered_peel_keeps_rejected`). A peel of plain columns is
    a lookup the stream's rows gate."""
    bucket = buckets[gid]
    return any(
        (c := environment.concepts.get(a)) is not None
        and c.derivation == Derivation.AGGREGATE
        for a in bucket.primary_members
    ) and strict_fd_determines_all(environment, bucket.anchor_keys, row_inputs)


def _atom_candidates(
    atom: BoolExpr, row_inputs: set[str], scope: _PlacementScope
) -> list[str]:
    candidates = _candidate_groups(atom, row_inputs, scope)
    return candidates + _entity_peels_beside_row_stream(
        candidates,
        scope.buckets,
        scope.group_members,
        scope.main_lineage,
        row_inputs,
        scope.environment,
    )
