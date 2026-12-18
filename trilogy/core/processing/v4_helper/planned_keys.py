"""A merge side's planned keys: what each side holds and which group it
came from, the keys its pairings ask it to carry, the widening of a
projection chain to carry them, the elected bridges and the region
domains each side reads."""

from collections.abc import Sequence
from datetime import date, datetime

from trilogy.core import graph as nx
from trilogy.core.enums import ComparisonOperator, Derivation, JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BoolExpr, BuildComparison
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.execute.joins import Join
from trilogy.core.processing.nodes import (
    FilterNode,
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
    WindowNode,
)

from .constants import GROUPING_DERIVATIONS
from .join_plan_model import JoinPlan
from .models import GroupAttrs
from .placement_base import feeder_conditions_implied
from .planned_join_keys import _carry_join_keys
from .planned_key_sides import (
    _group_region_reads,
    _join_key_concepts,
    _origin_singleton,
)
from .planned_key_widening import _row_source_parents, _widen_scan_chain
from .strategy_common import _renamed_addresses


def _may_cover(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    pgid: str,
    other: str,
    row_feeder: bool = True,
) -> bool:
    """Whether parent `other` may stand in for parent `pgid` of consumer `gid`
    when it provides everything `pgid` would. Either `other` is a lineage
    descendant of `pgid`, or `pgid` is a row feeder whose contribution a
    GROUPING sibling at this grouping consumer's grain already carries: the
    consumer reuses the sibling's grouped rows. The sibling must apply every
    row-reducing condition the feeder's subtree does, since `provides` counts
    columns, not rows. A region's rows are covered by nothing that does not
    hold them."""
    covers_as_grouping_sibling = (
        row_feeder
        and attrs[gid].derivation in GROUPING_DERIVATIONS
        and attrs[pgid].derivation not in GROUPING_DERIVATIONS
        and attrs[other].derivation in GROUPING_DERIVATIONS
        and feeder_conditions_implied(group_graph, attrs, pgid, other)
    )
    if not (covers_as_grouping_sibling or pgid in nx.ancestors(group_graph, other)):
        return False
    return _group_region_reads(group_graph, attrs, pgid) <= _group_region_reads(
        group_graph, attrs, other
    )


def _equality_pinned_addresses(condition: BoolExpr | None) -> set[str]:
    """Addresses a conjunctive condition pins to a single literal
    (`channel = 'STORE'`). A pinned column is single-valued and non-null on
    every row that passes, so it cannot contribute distinct rows to a grain
    that omits it."""
    if condition is None:
        return set()
    pinned: set[str] = set()
    for atom in decompose_condition(condition):
        if (
            not isinstance(atom, BuildComparison)
            or atom.operator != ComparisonOperator.EQ
        ):
            continue
        for concept_side, literal_side in (
            (atom.left, atom.right),
            (atom.right, atom.left),
        ):
            if isinstance(concept_side, BuildConcept) and isinstance(
                literal_side, (str, int, float, bool, date, datetime)
            ):
                pinned.add(concept_side.address)
    return pinned


def _subtree_pinned_addresses(
    node: StrategyNode, seen: set[int] | None = None
) -> set[str]:
    """Literal-pinned addresses that hold on every row `node` emits.

    A pin keeps holding downstream through row-preserving or row-reducing
    shapes (select/filter/group/window) and through joins for children on a
    preserved side (each output row embeds one of their rows). It does NOT
    survive a union (other arms are unpinned) or null-extension (an outer
    join's non-preserved side), so those pins are dropped. At a join, a
    child's pin counts only when every sibling exposing the same address
    also pins it non-extended; otherwise the merged column may bind to the
    unpinned (or NULL-padded) source."""
    seen = seen or set()
    if id(node) in seen:
        return set()
    seen.add(id(node))
    pinned = _equality_pinned_addresses(node.conditions)
    if not isinstance(node, (SelectNode, GroupNode, FilterNode, WindowNode, MergeNode)):
        return pinned
    if isinstance(node, MergeNode):
        extended: set[str] = set()
        # A RIGHT_OUTER/FULL with an implicit (None) left side extends the
        # whole accumulated left, so treat every child but the named right
        # side as extended (a superset of the true accumulation: safe).
        implicit_left_rights: list[str] = []
        for join in node.resolve().joins:
            if not isinstance(join, Join):
                continue
            if join.join_type in (JoinType.LEFT_OUTER, JoinType.FULL):
                extended.add(join.right.identifier)
            if join.join_type in (JoinType.RIGHT_OUTER, JoinType.FULL):
                if join.left is None:
                    implicit_left_rights.append(join.right.identifier)
                else:
                    extended.add(join.left.identifier)
        child_pins: list[set[str]] = []
        child_outputs: list[set[str]] = []
        for parent in _row_source_parents(node):
            identifier = parent.resolve().identifier
            null_extended = identifier in extended or any(
                identifier != right for right in implicit_left_rights
            )
            child_pins.append(
                set() if null_extended else _subtree_pinned_addresses(parent, seen)
            )
            child_outputs.append({c.address for c in parent.output_concepts})
        for i, pins in enumerate(child_pins):
            for addr in pins:
                if all(
                    addr not in outputs or addr in child_pins[j]
                    for j, outputs in enumerate(child_outputs)
                    if j != i
                ):
                    pinned.add(addr)
        return pinned
    for parent in _row_source_parents(node):
        pinned |= _subtree_pinned_addresses(parent, seen)
    return pinned


def _owed_keys(
    parent: StrategyNode, keys: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """The planned keys `parent` must be widened to: an alias of a column it
    holds is the same column (`team_id` beside `game_tall_team_id`). Only a
    rename: a merged or related name can differ in rows or NULLs."""
    held = {o.address for o in parent.output_concepts}
    return frozenset(
        k
        for k in keys
        if k in held
        or not (
            (c := environment.concepts.get(k)) is not None
            and (renamed := _renamed_addresses(c)) is not None
            and renamed <= held
        )
    )


def _carry_planned_keys(
    parents: list[StrategyNode],
    origin: dict[int, str],
    plan: JoinPlan,
    environment: BuildEnvironment,
    sides: Sequence[frozenset[str]] | None = None,
) -> None:
    """Widen each parent with the keys its own side of its planned pairings
    holds and its consumer's contract asks it to carry. An expression relation member two parents pair on is a
    planned key, so it is carried with them. `sides` are the groups each
    parent holds; a side merged below owes what its groups pair on here."""
    if len(parents) <= 1:
        return
    if sides is None:
        sides = [_origin_singleton(p, origin) or frozenset() for p in parents]
    crossing = plan.across(sides)
    for parent, members in zip(parents, sides):
        owed = (
            plan.owed_by(next(iter(members)))
            if len(members) == 1
            else frozenset().union(*(crossing.owed_by(gid) for gid in members))
        )
        if not (keys := _owed_keys(parent, owed, environment)):
            continue
        concepts = _join_key_concepts(parents, environment, set(keys))
        # a gate that hid the key it was joined on still holds the column
        hidden = [
            c
            for c in parent.output_concepts
            if c.address in keys and c.address in parent.hidden_concepts
        ]
        if hidden:
            parent.unhide_output_concepts(hidden)
        _carry_join_keys([parent], concepts, environment)
        # a merge whose scans were built without a stored key reads it off the
        # scan; a derived key re-derived below would mean another relation's
        held = {o.address for o in parent.output_concepts}
        for concept in concepts:
            if (
                concept.address not in held
                and concept.derivation == Derivation.ROOT
                and not parent.force_group
            ):
                _widen_scan_chain(parent, concept, environment=environment)
