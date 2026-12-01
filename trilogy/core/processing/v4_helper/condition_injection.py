"""Shared v4 helpers for fixed-point condition injection."""

from dataclasses import dataclass, field

from trilogy.core.enums import JoinType
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    BuildGrain,
    BuildWhereClause,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.processing.condition_utility import (
    and_optional,
    combine_condition_atoms,
    decompose_condition,
    gather_non_null_proofs,
    gather_or_groups,
)
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.nodes import MergeNode, SelectNode, StrategyNode
from trilogy.core.processing.nodes.base_node import region_reads
from trilogy.utility import UniqueList, unique


@dataclass
class ConditionSources:
    row_concepts: list[BuildConcept] = field(default_factory=list)
    row_parents: list[StrategyNode] = field(default_factory=list)
    existence_concepts: list[BuildConcept] = field(default_factory=list)
    existence_parents: list[StrategyNode] = field(default_factory=list)


def has_existence_args(atom: BoolExpr) -> bool:
    return any(arg for group in atom.existence_arguments for arg in group)


def split_existence_atoms(
    conditions: BuildWhereClause | None,
) -> tuple[BuildWhereClause | None, BuildWhereClause | None]:
    if conditions is None:
        return None, None
    row_atoms: list[BoolExpr] = []
    existence_atoms: list[BoolExpr] = []
    for atom in decompose_condition(conditions.conditional):
        if has_existence_args(atom):
            existence_atoms.append(atom)
        else:
            row_atoms.append(atom)
    return _where_of(row_atoms), _where_of(existence_atoms)


def _where_of(atoms: list[BoolExpr]) -> BuildWhereClause | None:
    combined = combine_condition_atoms(atoms)
    return BuildWhereClause(conditional=combined) if combined is not None else None


def condition_row_args(conditions: BuildWhereClause | None) -> UniqueList[BuildConcept]:
    if conditions is None:
        return UniqueList()
    return unique(list(conditions.row_arguments), "address")


def rejects_absent_feeders(
    condition: BoolExpr, node: StrategyNode, feeders: list[StrategyNode]
) -> bool:
    """Whether `condition` is false on a row any feeder has no match for: it
    null-rejects something only that feeder supplies. A COUNT counts 0 there,
    not NULL, so it rejects nothing."""
    held = {o.address for o in node.output_concepts}
    proofs = gather_non_null_proofs(condition)
    or_groups = gather_or_groups(condition)
    for feeder in feeders:
        own = {
            o.address
            for o in feeder.output_concepts
            if o.address not in held and not o.zero_on_empty
        }
        if not own & proofs and not any(
            all(disjunct & own for disjunct in group) for group in or_groups
        ):
            return False
    return True


def completed_by_feeders(node: StrategyNode, feeders: list[StrategyNode]) -> set[str]:
    """The keys `node` binds `~` that some feeder carries complete."""
    partial = {c.address for c in node.partial_concepts}
    return set().union(
        *(
            partial
            & {o.address for o in f.output_concepts}
            - {c.address for c in f.partial_concepts}
            for f in feeders
        )
    )


def pairs_on_outer_relation(
    node: StrategyNode, feeders: list[StrategyNode], environment: BuildEnvironment
) -> bool:
    """Whether a feeder meets `node` on a `union join` axis: it is that
    relation's other side, whose rows are rows of the statement, not a filter
    input. The WHERE is then a post-join predicate over the preserved pair."""
    outer = environment.domain_graph.outer_relation_keys()
    if not outer & {o.address for o in node.output_concepts}:
        return False
    return any(outer & {o.address for o in f.output_concepts} for f in feeders)


def _condition_inputs(
    explicit: list[BuildConcept] | None, node: StrategyNode, sources: ConditionSources
) -> UniqueList[BuildConcept]:
    return unique(
        list(explicit if explicit is not None else node.usable_outputs)
        + sources.row_concepts,
        "address",
    )


def inject_condition_at_node(
    node: StrategyNode,
    condition: BuildWhereClause,
    output_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    sources: ConditionSources,
    *,
    partial_concepts: list[BuildConcept] | None = None,
    grain: BuildGrain | None = None,
    hidden_concepts: set[str] | None = None,
    input_concepts: list[BuildConcept] | None = None,
    condition_on_merge: bool = False,
    combine_existing: bool = True,
    planned_pairs: PlannedPairs | None = None,
    applied: BoolExpr | None = None,
    gates: frozenset[int] = frozenset(),
) -> StrategyNode:
    """`applied` is what the request WHERE already filtered `node` by: the
    merge must not pad that branch, or a feeder's group the scan rejected comes
    back as a row. `gates` are the feeders that are WHERE aggregates' own
    groups: they keep no row of their own."""
    if condition_on_merge:
        combined = and_optional(
            node.conditions if combine_existing else None, condition.conditional
        )
        # A node holding a region's rows beside a feeder evaluated on the
        # solid rows (`count(order_id) by customer_id = 0`): the feeder's
        # missing row IS the aggregate's value there (a COUNT the merge
        # zero-fills, a NULL sum), and the WHERE must test it, so the holder
        # stays preserved and join typing decides (the region rule).
        holds_region = bool(region_reads(node)) and any(
            not region_reads(parent) for parent in sources.row_parents
        )
        completed = completed_by_feeders(node, sources.row_parents)
        return MergeNode(
            input_concepts=_condition_inputs(input_concepts, node, sources),
            output_concepts=output_concepts,
            environment=environment,
            parents=[node, *sources.row_parents, *sources.existence_parents],
            # A condition source is a FILTER input, so this merge may only
            # REMOVE rows: preserving toward a feeder invents rows the row scan
            # never had. Forcing INNER keeps join inference from reading a
            # feeder with nullable keys (two gates on different keys are
            # cross-joined by a keyless FULL) as an enrichment to LEFT-join.
            # Genuinely nullable keys are unaffected: both sides nullable
            # already infers INNER, paired null-safely by `get_modifiers`. A
            # WHERE true where a feeder has no match (`sum(amount) by status >
            # 15 or status is null` on a padded row) keeps the row: join
            # typing decides. So does a `~` node (notes) beside a feeder keyed
            # complete: the members it lacks are rows of the statement.
            force_join_type=(
                JoinType.INNER
                if not holds_region
                and not completed
                and not pairs_on_outer_relation(node, sources.row_parents, environment)
                and rejects_absent_feeders(
                    condition.conditional, node, sources.row_parents
                )
                else None
            ),
            partial_concepts=(
                partial_concepts
                if partial_concepts is not None
                else [c for c in node.partial_concepts if c.address not in completed]
            ),
            grain=grain,
            conditions=combined,
            preexisting_conditions=(
                and_optional(applied, combined) if applied is not None else None
            ),
            hidden_concepts=hidden_concepts,
            existence_concepts=sources.existence_concepts,
            planned_pairs=planned_pairs,
            gates=gates,
        )

    base = node
    if sources.row_parents:
        merged_outputs = unique(
            list(base.output_concepts)
            + [
                output
                for parent in sources.row_parents
                for output in parent.output_concepts
            ],
            "address",
        )
        base = MergeNode(
            input_concepts=merged_outputs,
            output_concepts=merged_outputs,
            environment=environment,
            parents=[base, *sources.row_parents],
            planned_pairs=planned_pairs,
        )

    combined = and_optional(
        base.conditions if combine_existing else None, condition.conditional
    )
    input_concepts = _condition_inputs(input_concepts, base, sources)
    node_partials = (
        partial_concepts
        if partial_concepts is not None
        else list(base.partial_concepts)
    )
    if sources.existence_parents:
        return MergeNode(
            input_concepts=input_concepts,
            output_concepts=output_concepts,
            environment=environment,
            parents=[base, *sources.existence_parents],
            partial_concepts=node_partials,
            grain=grain,
            conditions=combined,
            hidden_concepts=hidden_concepts,
            existence_concepts=sources.existence_concepts,
        )
    return SelectNode(
        output_concepts=output_concepts,
        input_concepts=input_concepts,
        parents=[base],
        environment=environment,
        partial_concepts=node_partials,
        conditions=combined,
        grain=grain,
        hidden_concepts=hidden_concepts,
    )
