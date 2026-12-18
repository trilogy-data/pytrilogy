"""Shared v4 helpers for fixed-point condition injection."""

from dataclasses import dataclass, field

from trilogy.core.enums import JoinType
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_null_proofs import (
    gather_non_null_proofs,
    gather_or_groups,
)
from trilogy.core.models.build.condition_utility import and_optional, split_where
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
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
    return split_where(conditions, has_existence_args)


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


@dataclass(frozen=True)
class _Injection:
    """What one condition injection writes onto the node it wraps."""

    condition: BuildWhereClause
    output_concepts: list[BuildConcept]
    environment: BuildEnvironment
    sources: ConditionSources
    partial_concepts: list[BuildConcept] | None
    grain: BuildGrain | None
    hidden_concepts: set[str] | None
    input_concepts: list[BuildConcept] | None
    combine_existing: bool
    planned_pairs: PlannedPairs | None
    applied: BoolExpr | None
    gates: frozenset[int]

    def combined(self, node: StrategyNode) -> BoolExpr:
        return and_optional(
            node.conditions if self.combine_existing else None,
            self.condition.conditional,
        )


def _merge_join_type(
    req: _Injection, node: StrategyNode, completed: set[str]
) -> JoinType | None:
    feeders = req.sources.row_parents
    # A node holding a region's rows beside a feeder evaluated on the
    # solid rows (`count(order_id) by customer_id = 0`): the feeder's
    # missing row IS the aggregate's value there (a COUNT the merge
    # zero-fills, a NULL sum), and the WHERE must test it, so the holder
    # stays preserved and join typing decides (the region rule).
    holds_region = bool(region_reads(node)) and any(
        not region_reads(parent) for parent in feeders
    )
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
    if (
        not holds_region
        and not completed
        and not pairs_on_outer_relation(node, feeders, req.environment)
        and rejects_absent_feeders(req.condition.conditional, node, feeders)
    ):
        return JoinType.INNER
    return None


def _condition_merge(req: _Injection, node: StrategyNode) -> StrategyNode:
    """The condition applied on the merge that joins its sources to `node`."""
    combined = req.combined(node)
    sources = req.sources
    completed = completed_by_feeders(node, sources.row_parents)
    return MergeNode(
        input_concepts=_condition_inputs(req.input_concepts, node, sources),
        output_concepts=req.output_concepts,
        environment=req.environment,
        parents=[node, *sources.row_parents, *sources.existence_parents],
        force_join_type=_merge_join_type(req, node, completed),
        partial_concepts=(
            req.partial_concepts
            if req.partial_concepts is not None
            else [c for c in node.partial_concepts if c.address not in completed]
        ),
        grain=req.grain,
        conditions=combined,
        preexisting_conditions=(
            and_optional(req.applied, combined) if req.applied is not None else None
        ),
        hidden_concepts=req.hidden_concepts,
        existence_concepts=sources.existence_concepts,
        planned_pairs=req.planned_pairs,
        gates=req.gates,
    )


def _with_row_parents(req: _Injection, node: StrategyNode) -> StrategyNode:
    """`node` merged with the row sources the condition reads."""
    row_parents = req.sources.row_parents
    if not row_parents:
        return node
    merged_outputs = unique(
        list(node.output_concepts)
        + [output for parent in row_parents for output in parent.output_concepts],
        "address",
    )
    return MergeNode(
        input_concepts=merged_outputs,
        output_concepts=merged_outputs,
        environment=req.environment,
        parents=[node, *row_parents],
        planned_pairs=req.planned_pairs,
    )


def _condition_over(req: _Injection, node: StrategyNode) -> StrategyNode:
    """The condition applied above `node` joined to its row sources."""
    base = _with_row_parents(req, node)
    sources = req.sources
    combined = req.combined(base)
    input_concepts = _condition_inputs(req.input_concepts, base, sources)
    node_partials = (
        req.partial_concepts
        if req.partial_concepts is not None
        else list(base.partial_concepts)
    )
    if sources.existence_parents:
        return MergeNode(
            input_concepts=input_concepts,
            output_concepts=req.output_concepts,
            environment=req.environment,
            parents=[base, *sources.existence_parents],
            partial_concepts=node_partials,
            grain=req.grain,
            conditions=combined,
            hidden_concepts=req.hidden_concepts,
            existence_concepts=sources.existence_concepts,
        )
    return SelectNode(
        output_concepts=req.output_concepts,
        input_concepts=input_concepts,
        parents=[base],
        environment=req.environment,
        partial_concepts=node_partials,
        conditions=combined,
        grain=req.grain,
        hidden_concepts=req.hidden_concepts,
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
    req = _Injection(
        condition,
        output_concepts,
        environment,
        sources,
        partial_concepts,
        grain,
        hidden_concepts,
        input_concepts,
        combine_existing,
        planned_pairs,
        applied,
        gates,
    )
    if condition_on_merge:
        return _condition_merge(req, node)
    return _condition_over(req, node)
