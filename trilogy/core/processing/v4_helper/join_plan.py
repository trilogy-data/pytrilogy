"""The FINAL merge's join plan.

Which keys identify each contributor's rows, which keys a ROOT contributor
must carry to pair with its siblings, and which pairs of contributors pair on
which keys. Computed once over the elected cover from stage-2 facts (group
attrs and the group graph), never from built nodes: assembly widens, wraps and
joins to satisfy it instead of re-deriving it from whatever the built parents
happen to project. See `docs/join_axis_audit_2026_10.md`.
"""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import replace
from functools import partial

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Granularity, Purpose
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure

from .constants import GROUPING_DERIVATIONS
from .join_plan_carries import _final_carries, _final_carry_demands, _settled_identity
from .join_plan_held import _blend_gaps, _over_own_rows, _paired_grain
from .join_plan_identity import _group_parents, merge_axes, row_identity
from .join_plan_model import (
    JoinPlan,
    PairingKind,
    _FinalSides,
    _over_groups_only,
    subset_sides,
)
from .join_plan_pairings import _final_pairings
from .models import GroupAttrs


def _single_row(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> bool:
    """Every output is one row's worth, no atom keeps rows beside them, and no
    row-preserving parent hands the group a grain: a rename of a gated global
    aggregate (`avg(x) by * ? yr = 2001` read off a filter at brand grain)
    is one value per row of that filter, whatever its outputs declare."""
    group = attrs[gid]
    if _over_own_rows(group):
        return False
    if group.derivation not in GROUPING_DERIVATIONS and any(
        attrs[parent].grain_components
        for parent in _group_parents(group_graph, attrs, gid)
        if attrs[parent].derivation not in GROUPING_DERIVATIONS
    ):
        return False
    concepts = [
        c
        for addr in group.output_concepts
        if (c := environment.concepts.get(addr)) is not None
    ]
    return bool(concepts) and all(
        c.granularity == Granularity.SINGLE_ROW for c in concepts
    )


def _delivered_keys(
    group: GroupAttrs, concepts: Sequence[BuildConcept]
) -> frozenset[str]:
    """The keys a ROOT contributor delivers: the FINAL wraps it to their grain,
    so its rows are unique on them, and a row expansion of it (an unnest
    carrying them) pairs with it there."""
    if group.derivation != Derivation.ROOT:
        return frozenset()
    return frozenset(c.address for c in concepts if c.purpose == Purpose.KEY)


def _final_sides(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    cover: dict[str, list[BuildConcept]],
    environment: BuildEnvironment,
    extras: Sequence[str],
    built: Mapping[str, frozenset[str]] | None,
    grouped: Mapping[str, frozenset[str]] | None,
) -> _FinalSides:
    supplying = tuple(cover)
    contributors = supplying + tuple(g for g in extras if g not in cover)
    return _FinalSides(
        group_graph,
        attrs,
        environment,
        supplying,
        contributors,
        {**cover, **{gid: [] for gid in contributors if gid not in cover}},
        built or {},
        grouped or {},
    )


def _final_pins(sides: _FinalSides, axes: frozenset[str]) -> dict[str, frozenset[str]]:
    return {
        gid: row_identity(
            sides.group_graph,
            sides.attrs,
            gid,
            sides.supplying,
            axes,
            sides.environment,
            {c.address for c in sides.cover[gid]},
        )
        for gid in sides.contributors
    }


def _base_identity(
    sides: _FinalSides, pins: dict[str, frozenset[str]]
) -> dict[str, frozenset[str]]:
    attrs = sides.attrs
    return {
        gid: (
            sides.grouped[gid]
            if gid in sides.grouped
            else pins[gid]
            | attrs[gid].emitted_grain
            | attrs[gid].anchor_keys
            | attrs[gid].extent_spans
            | _delivered_keys(attrs[gid], sides.cover[gid])
        )
        for gid in sides.contributors
    }


def _final_reach(
    sides: _FinalSides,
    identity: dict[str, frozenset[str]],
    carries: dict[str, frozenset[str]],
    members: frozenset[str],
) -> dict[str, frozenset[str]]:
    """Authored members a row stream's identity determines: it can be widened
    to them, so the relation pairs it, but they are no key to carry."""
    attrs = sides.attrs
    return {
        gid: carries[gid]
        | (
            members & strict_fd_closure(sides.environment, identity[gid])
            if identity[gid]
            and gid in sides.supplying
            and attrs[gid].derivation not in (*GROUPING_DERIVATIONS, Derivation.ROOT)
            else frozenset()
        )
        for gid in sides.contributors
    }


def plan_final_join(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    cover: dict[str, list[BuildConcept]],
    mandatory_list: Sequence[BuildConcept],
    environment: BuildEnvironment,
    authored: frozenset[str] = frozenset(),
    split: frozenset[str] = frozenset(),
    contracted: dict[str, frozenset[str]] | None = None,
    extras: Sequence[str] = (),
    built: Mapping[str, frozenset[str]] | None = None,
    columns: Mapping[str, frozenset[str]] | None = None,
    grouped: Mapping[str, frozenset[str]] | None = None,
) -> JoinPlan:
    """The plan for merging `cover` (contributor -> the outputs it supplies).
    A `split` contributor is joined as several projections of its own rows,
    which pair on anything they both hold: that is the one relation, never a
    key to carry. `contracted` are the keys a consumer's input contracts ask
    each contributor to carry (a per-group merge's `preserve_keys`), each
    already narrowed to what that contributor can carry (`carryable`). `extras`
    join beside the cover supplying nothing (bridges, filter-argument
    producers): they pair, but fix no grain and ask no ROOT to carry a key.
    `built` are the columns of the filters already built: a filter claims
    the select's grain, and holds only what its node's columns determine.
    `columns` are those columns of a merge's filter sides, read to key their
    pairings only: a side's carries stay what it can be widened to
    (`_keyed_on_held`). `grouped` are the keys of the filters built off one
    group's rows alone: those rows are the group's, not the select's."""
    sides = _final_sides(group_graph, attrs, cover, environment, extras, built, grouped)
    supplying, contributors = sides.supplying, sides.contributors
    axes = merge_axes(supplying, attrs, mandatory_list, authored) | frozenset().union(
        *(_paired_grain(attrs[gid]) for gid in supplying)
    )
    pins = _final_pins(sides, axes)
    identity = _base_identity(sides, pins)
    carry_demands = _final_carry_demands(sides, pins, axes, identity, contracted)
    identity = _settled_identity(sides, identity, carry_demands, contracted)
    members = environment.all_scoped_join_group_members()
    carries = _final_carries(sides, identity, carry_demands, members)
    reach = _final_reach(sides, identity, carries, members)
    scalars = frozenset(
        gid for gid in contributors if _single_row(group_graph, attrs, gid, environment)
    )
    pairings = _final_pairings(sides, identity, carries, reach, scalars, pins, columns)
    plan = JoinPlan(
        contributors,
        pins,
        identity,
        carry_demands,
        pairings,
        scalars,
        carries,
        frozenset(environment.domain_graph.coalescing_relation_members()),
        frozenset(supplying),
        subset_sides=subset_sides(carries, environment),
        over_groups=frozenset(
            gid for gid in supplying if _over_groups_only(group_graph, attrs, gid)
        ),
    )
    return _without_bridged_blends(plan, attrs, environment).with_split(split)


def elect_bridges(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    cover: dict[str, list[BuildConcept]],
    candidates: Sequence[str],
    mandatory_list: Sequence[BuildConcept],
    environment: BuildEnvironment,
    authored: frozenset[str] = frozenset(),
    split: frozenset[str] = frozenset(),
    contracted: dict[str, frozenset[str]] | None = None,
    reader_grain: frozenset[str] = frozenset(),
    built: Mapping[str, frozenset[str]] | None = None,
    grouped: Mapping[str, frozenset[str]] | None = None,
) -> JoinPlan:
    """The plan over `cover` with the groups outside it that join its islands
    as extras, in the order they join: each, planned beside the cover as a
    side supplying nothing, leaves fewer islands (`select id, min(x) by id,
    min(y) by cell` is bridged by the row stream holding both keys).
    `candidates` in preference order."""

    plan = partial(
        plan_final_join,
        group_graph,
        attrs,
        cover,
        mandatory_list,
        environment,
        authored,
        split,
        contracted,
        built=built,
        grouped=grouped,
    )
    bridges: list[str] = []
    current = plan(extras=bridges)
    while True:
        islands = len(current.islands())
        blends = _underkeyed_blends(current, attrs, environment, reader_grain)
        if islands <= 1 and not blends:
            return current
        # a bridge every pairing of which is keyed: shared columns that
        # identify neither side multiply both, so none is elected and the
        # keyless-join guard names the gap
        free = [gid for gid in candidates if gid not in cover and gid not in bridges]
        elected = next(
            (
                (added, trial)
                for added in [*((gid,) for gid in free), *_bridge_pairs(free)]
                if (
                    len((trial := plan(extras=[*bridges, *added])).islands()),
                    _underkeyed_blends(trial, attrs, environment, reader_grain),
                )
                < (islands, blends)
                and all(
                    p.kind != PairingKind.BLEND
                    for p in trial.pairings
                    if {p.left, p.right} & set(added)
                )
            ),
            None,
        )
        if elected is None:
            return current
        added, trial = elected
        keying = current.keying | (
            set(added) if len(trial.islands()) == islands else frozenset()
        )
        current = replace(trial, keying=frozenset(keying))
        bridges.extend(added)


def _bridge_pairs(free: Sequence[str]) -> Iterator[tuple[str, str]]:
    """Two groups that bridge only together (the row stream holding `city,
    species` and a value by species holding `fc`, between groups by `city`
    and by `fc`): tried once no single group joins an island."""
    for i, left in enumerate(free):
        for right in free[i + 1 :]:
            yield left, right


def _underkeyed_blends(
    plan: JoinPlan,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    reader_grain: frozenset[str] = frozenset(),
) -> int:
    """Pairings of two grouped suppliers on fewer keys than one's grain
    determines of the other's (`count(id)` by city, species beside `max(x) by
    city, tree_form`, paired on city alone): the merge needs a side holding
    the determined key too (`SelectGrain.by_property_without_its_key_misjoins`)."""
    return sum(
        not bridged
        for _, bridged in _blend_gaps(plan, attrs, environment, reader_grain)
    )


def _without_bridged_blends(
    plan: JoinPlan, attrs: dict[str, GroupAttrs], environment: BuildEnvironment
) -> JoinPlan:
    """A blend a bridge pairs on both sides' identities is joined through the
    bridge: its shared keys alone pair every row that shares them, a filtered
    value's NULL rows included (`Filters.bridged_blend_pairs_through_bridge`)."""
    bridged = {p for p, through in _blend_gaps(plan, attrs, environment) if through}
    if not bridged:
        return plan
    return replace(plan, pairings=tuple(p for p in plan.pairings if p not in bridged))
