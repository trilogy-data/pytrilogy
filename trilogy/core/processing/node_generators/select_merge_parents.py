"""A select merge over its parents: condition routing and grouping."""

from collections.abc import Sequence
from typing import NamedTuple

from trilogy.constants import logger
from trilogy.core.enums import JoinType
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.condition_utility import combine_condition_atoms
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import merge_rollup_concepts
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.node_generators.select_graph_sources import (
    SourcedScans,
    _condition_can_apply_after_node_merge,
    _node_condition_atoms,
)
from trilogy.core.processing.node_generators.select_pruned_graph import LOGGER_PREFIX
from trilogy.core.processing.nodes import MergeNode, StrategyNode
from trilogy.core.processing.utility import padding


def _joint_plan(searches: Sequence[SourcedScans]) -> PlannedPairs:
    """Separate searches' scans in one merge: scans of one search pair as it
    planned, scans of two searches on nothing."""
    sides: dict[int, frozenset[str]] = {}
    keys: dict[frozenset[str], frozenset[str]] = {}
    for index, search in enumerate(searches):
        tag = f"{index}:"
        sides.update(
            {
                key: frozenset(tag + name for name in side)
                for key, side in search.plan.sides.items()
            }
        )
        keys.update(
            {
                frozenset(tag + name for name in pair): pairs
                for pair, pairs in search.plan.keys.items()
            }
        )
    order = tuple(
        f"{index}:{name}"
        for index, search in enumerate(searches)
        for name in search.plan.order
    )
    return PlannedPairs(sides, keys, order=order)


def _parents_apply_condition_atoms(
    parents: list[StrategyNode],
    conditions: BuildWhereClause,
) -> bool:
    if not parents:
        return False
    parent_atoms = [_node_condition_atoms(parent) for parent in parents]
    for atom in decompose_condition(conditions.conditional):
        if any(arg for group in atom.existence_arguments for arg in group):
            return False
        if not all(atom in atoms for atoms in parent_atoms):
            return False
    return True


def _condition_remaining_after_parents(
    parents: list[StrategyNode],
    conditions: BuildWhereClause,
) -> BoolExpr | None:
    parent_atoms = [a for parent in parents for a in _node_condition_atoms(parent)]
    return combine_condition_atoms(
        [
            atom
            for atom in decompose_condition(conditions.conditional)
            if atom not in parent_atoms
        ]
    )


def _merge_condition_routing(
    parents: list[StrategyNode],
    output_concepts: list[BuildConcept],
    conditions: BuildWhereClause | None,
) -> tuple[BoolExpr | None, BoolExpr | None, JoinType | None]:
    if conditions is None:
        return None, None, None
    condition = conditions.conditional
    if all(
        x.preexisting_conditions and x.preexisting_conditions == condition
        for x in parents
    ):
        return condition, None, None
    if _parents_apply_condition_atoms(parents, conditions):
        merge_condition = (
            condition
            if _condition_can_apply_after_node_merge(parents, condition)
            else None
        )
        return condition, merge_condition, None
    remaining_conditions = _condition_remaining_after_parents(parents, conditions)
    if remaining_conditions and _condition_can_apply_after_node_merge(
        parents, remaining_conditions
    ):
        return condition, remaining_conditions, None
    if remaining_conditions is None:
        output_addrs = {c.address for c in output_concepts}
        for parent in parents:
            if parent.preexisting_conditions is None:
                continue
            if not (
                parent.preexisting_conditions == condition
                or condition_implies(parent.preexisting_conditions, condition)
            ):
                continue
            parent_addrs = {c.address for c in parent.usable_outputs}
            if parent_addrs and parent_addrs.issubset(output_addrs):
                return condition, None, JoinType.INNER
    return None, None, None


class _RequestSplit(NamedTuple):
    normals: list[BuildConcept]
    abstract_props: list[BuildConcept]
    constants: list[BuildConcept]


def _merge_grouping(
    parents: list[StrategyNode],
    normals: list[BuildConcept],
    rollup_targets: list[BuildConcept],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], bool | None, BuildGrain | None]:
    """The aggregates the merge rolls up, whether it must regroup, and the
    grain it regroups to."""
    # The joined rows sit at the parents' finer grain; roll up rollable
    # aggregates up to the target (force_group + rollup_concepts make the
    # renderer emit SUM and GROUP BY at the merge level).
    # The WHERE applies before the regroup, so columns only it reads are
    # no group keys.
    rollup_at_merge = merge_rollup_concepts(
        (
            (
                parent_node.grain,
                frozenset(c.address for c in parent_node.output_concepts),
            )
            for parent_node in parents
        ),
        rollup_targets,
        environment.concepts,
    )
    force_merge_group: bool | None = True if rollup_at_merge else None

    # A parent whose group was deferred past this merge contributes its
    # ungrouped, finer row grain. Left alone, the merge's grain defaults to
    # that pregrain and the deferred normalization vanishes, so force the
    # regroup back to the merge's own output grain.
    merge_grain: BuildGrain | None = None
    if any(p.group_deferred for p in parents):
        merge_grain = BuildGrain.from_concepts(normals, environment=environment)
        force_merge_group = True
    return rollup_at_merge, force_merge_group, merge_grain


def _merge_over_parents(
    parents: list[StrategyNode],
    searches: list[SourcedScans],
    split: _RequestSplit,
    all_concepts: list[BuildConcept],
    outputs: list[BuildConcept] | None,
    environment: BuildEnvironment,
    depth: int,
    conditions: BuildWhereClause | None,
) -> MergeNode:
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} Multiple parent DS nodes resolved - {[type(x) for x in parents]}, wrapping in merge"
    )
    preexisting_conditions, merge_conditions, force_join_type = (
        _merge_condition_routing(parents, all_concepts, conditions)
    )
    rollup_targets = outputs or all_concepts
    rollup_at_merge, force_merge_group, merge_grain = _merge_grouping(
        parents, split.normals, rollup_targets, environment
    )
    return MergeNode(
        output_concepts=list(rollup_targets if rollup_at_merge else all_concepts),
        input_concepts=split.normals
        + split.abstract_props
        + (list(merge_conditions.row_arguments) if merge_conditions else []),
        environment=environment,
        depth=depth,
        parents=parents,
        conditions=merge_conditions,
        preexisting_conditions=preexisting_conditions,
        force_join_type=force_join_type,
        force_group=force_merge_group,
        rollup_concepts=rollup_at_merge or None,
        grain=merge_grain,
        planned_pairs=_joint_plan(searches),
    )
