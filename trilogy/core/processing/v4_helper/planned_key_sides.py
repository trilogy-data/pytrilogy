"""A planned join's sides: the groups, columns and region reads each holds."""

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.exceptions import UnbuiltGroupException
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.nodes import MergeNode, StrategyNode

from .constants import GROUPING_DERIVATIONS
from .join_plan_model import JoinPlan
from .models import GroupAttrs
from .planned_join_keys import _carry_join_keys
from .planned_key_widening import _widen_scan_chain
from .strategy_common import _concept_at, _concepts_at


def _join_key_concepts(
    parents: list[StrategyNode], environment: BuildEnvironment, addresses: set[str]
) -> list[BuildConcept]:
    sibling_outputs: dict[str, BuildConcept] = {}
    for parent in parents:
        for concept in parent.output_concepts:
            sibling_outputs.setdefault(concept.address, concept)
    out: list[BuildConcept] = []
    for address in sorted(addresses):
        join_key = sibling_outputs.get(address) or _concept_at(environment, address)
        if join_key is not None:
            out.append(join_key)
    return out


def _gates_alone(group: GroupAttrs) -> bool:
    """A WHERE aggregate's own group: its rows are every row's groups."""
    return group.is_condition and group.derivation in GROUPING_DERIVATIONS


def _side_columns(
    side: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> set[str]:
    """What a merge side holds, as stated (`_held_columns`), and what the
    plan widens it to carry (`_carry_planned_keys`)."""
    groups = _held_groups(side, origin, absorbed)
    owed = set().union(*(plan.owed_by(gid) for gid in groups))
    return owed | _held_columns(side, origin, rendered, narrowed, absorbed)


def _held_groups(
    side: StrategyNode,
    origin: dict[int, str],
    absorbed: Mapping[int, list[StrategyNode]],
) -> frozenset[str]:
    return frozenset().union(
        *(side_members(n, origin) or () for n in (side, *absorbed.get(id(side), [])))
    )


def _held_columns(
    side: StrategyNode,
    origin: dict[int, str],
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> set[str]:
    """What a merge side holds before any planned widening, as stated: what
    its groups render, a sibling folded into it included, or what the
    consumer's input contract projected it to."""
    if id(side) in narrowed:
        return set(narrowed[id(side)])
    groups = _held_groups(side, origin, absorbed)
    return set().union(*(rendered.get(gid, frozenset()) for gid in groups))


def _side_cover(
    attrs: dict[str, GroupAttrs],
    sides: Iterable[str],
    wanted: set[str],
    environment: BuildEnvironment,
) -> dict[str, list[BuildConcept]]:
    """What each side of a merge outputs of `wanted`."""
    return {
        side: _concepts_at(
            environment, (a for a in attrs[side].output_concepts if a in wanted)
        )
        for side in sides
    }


def _join_elected_bridges(
    parents: list[StrategyNode],
    bridges: Sequence[tuple[StrategyNode, frozenset[str]]],
    environment: BuildEnvironment,
    keying: frozenset[int] = frozenset(),
) -> list[StrategyNode]:
    """Join the bridges the join plan elected (`join_plan.elect_bridges`),
    each with the keys the plan pairs it on, so the merge below joins on an
    axis instead of `ON 1=1`.

    `select id, min(x) by id, min(y) by cell` leaves two aggregates, one keyed
    on `id` and one on `cell`: the row stream holding both keys bridges them.

    Each bridge joins two of the plan's islands, or keys a pairing
    (`JoinPlan.keying`): the plan states which, so no built side is read. A
    keying bridge also reaches below for a key it holds, which is what it
    exists to hold; an island bridge, for one it does not."""
    if len(parents) < 2:
        return parents
    parents = list(parents)
    for bridge, keys in bridges:
        if any(bridge is parent for parent in parents):
            continue
        if keys:
            concepts = _join_key_concepts([bridge], environment, set(keys))
            _carry_join_keys([bridge], concepts, environment)
            held = {o.address for o in bridge.output_concepts}
            for concept in concepts:
                # an island bridge joins on nothing without its keys
                if concept.derivation == Derivation.ROOT and (
                    id(bridge) in keying or concept.address not in held
                ):
                    _widen_scan_chain(bridge, concept, environment=environment)
        parents.append(bridge)
    return parents


def _planned_side(built: dict[str, StrategyNode], gid: str) -> StrategyNode:
    """The node of a side a join plan elected. A planned group may build
    nothing (a FINAL-only group whose outputs another group delivers, a
    disconnected scan); electing it is a plan that cannot be assembled."""
    if (node := built.get(gid)) is None:
        raise UnbuiltGroupException(
            f"[v4] join plan elected group {gid}, which built nothing."
        )
    return node


def _group_region_reads(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str
) -> frozenset[str]:
    """The region domains `gid` reads, as `region_reads` finds them on its
    built node: a rowset boundary's body reads are the body's."""
    out: set[str] = set()
    stack, seen = [gid], set()
    while stack:
        g = stack.pop()
        if g in seen or g not in attrs:
            continue
        seen.add(g)
        out |= attrs[g].extent_spans
        if attrs[g].derivation == Derivation.ROWSET and g != gid:
            continue
        stack.extend(group_graph.predecessors(g))
    return frozenset(out)


def _region_reads_by_side(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    parents: Sequence[StrategyNode],
    origin: dict[int, str],
) -> dict[int, frozenset[str]]:
    """The region domains each side reads, off the groups it holds
    (`side_members`): a merge assembled below the consumer reads its sides'."""
    reads: dict[int, frozenset[str]] = {}
    for parent in parents:
        if (members := side_members(parent, origin)) is None:
            raise ValueError(
                f"[v4] {type(parent).__name__} parent maps to no planned group; "
                "its region reads are unplanned."
            )
        reads[id(parent)] = frozenset().union(
            *(_group_region_reads(group_graph, attrs, gid) for gid in members)
        )
    return reads


def _planned_region_reads(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    parents: Sequence[StrategyNode],
    origin: dict[int, str],
) -> list[frozenset[str]]:
    """Each of `parents`' region reads, off the group the plan built it for."""
    reads = []
    for parent in parents:
        if (gid := _origin_group(parent, origin)) is None:
            raise ValueError(
                f"[v4] {type(parent).__name__} parent maps to no planned group; "
                "its region reads are unplanned."
            )
        reads.append(_group_region_reads(group_graph, attrs, gid))
    return reads


def _planned_join(
    plan: JoinPlan, sides: dict[int, frozenset[str] | None]
) -> dict[str, Any]:
    """A MergeNode's join plan under `plan`, already read over its sides:
    which two sides pair on which keys."""
    return {
        "planned_pairs": PlannedPairs(
            {key: side for key, side in sides.items() if side is not None},
            plan.pair_keys(),
            order=plan.precedence,
        ),
    }


def _origin_singleton(
    node: StrategyNode, origin: dict[int, str]
) -> frozenset[str] | None:
    gid = _origin_group(node, origin)
    return frozenset({gid}) if gid is not None else None


class SideOrigins(dict[int, str]):
    """The group each of a merge's sides came from, by the side's id, and the
    groups of a side a whole merge below folded into: it holds the rows of
    each, as that merge would have."""

    def __init__(self, groups: Mapping[int, str]):
        super().__init__(groups)
        self.folded: dict[int, frozenset[str]] = {}


def _wrapped_side(node: StrategyNode, origin: dict[int, str]) -> StrategyNode:
    """`node` less the single-parent wraps assembly puts over a contributor."""
    while id(node) not in origin and len(node.parents) == 1:
        node = node.parents[0]
    return node


def _folded_groups(side: StrategyNode, origin: dict[int, str]) -> frozenset[str] | None:
    return origin.folded.get(id(side)) if isinstance(origin, SideOrigins) else None


def _origin_group(node: StrategyNode, origin: dict[int, str]) -> str | None:
    """The one group `node` came from."""
    side = _wrapped_side(node, origin)
    return None if _folded_groups(side, origin) else origin.get(id(side))


def side_members(node: StrategyNode, origin: dict[int, str]) -> frozenset[str] | None:
    """The planned groups whose rows `node` holds: its own group, or, for a
    merge assembled below the consumer, the groups of every side it joins.
    None when some rows are no group's."""
    if folded := _folded_groups(_wrapped_side(node, origin), origin):
        return folded
    gid = _origin_group(node, origin)
    if gid is not None:
        return frozenset({gid})
    if not isinstance(node, MergeNode):
        return None
    members: set[str] = set()
    for parent in node.parents:
        if (held := side_members(parent, origin)) is None:
            return None
        members |= held
    return frozenset(members)


def side_groups(parents: list[StrategyNode], origin: dict[int, str]) -> list[str]:
    """The group each of `parents` came from; a contributor split into several
    wraps appears once per wrap."""
    return [
        gid for parent in parents if (gid := _origin_group(parent, origin)) is not None
    ]
