from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass

from trilogy.constants import logger
from trilogy.core.enums import Derivation, Granularity
from trilogy.core.graph_models import (
    ReferenceGraph,
    datasource_has_filter_sensitive_aggregate,
    is_concept_node,
    node_address,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    CanonicalBuildConceptList,
)
from trilogy.core.models.build.condition_implication import (
    condition_implies,
    condition_meets,
)
from trilogy.core.models.build.condition_null_proofs import condition_proves_non_null
from trilogy.core.models.build.condition_utility import filter_union_children
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    _datasource_has_matching_rollup_aggregate,
    _is_rollable_aggregate,
    arm_rollup_concepts,
    filtered_at_own_grain,
    get_rollup_concepts,
    holds_every_kept_row,
    source_rollup_concepts,
)
from trilogy.core.processing.join_key_groups import is_join_key_group
from trilogy.core.processing.node_generators.select_helpers.condition_routing import (
    absence_atoms,
    datasource_conditions,
    preexisting_conditions,
    strip_atoms,
)
from trilogy.core.processing.nodes import (
    ConstantNode,
    GroupNode,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.nodes.select_node_v2 import scan_stamps
from trilogy.core.processing.nodes.union_node import UnionNode
from trilogy.core.processing.scan_partials import scan_partial_addresses
from trilogy.core.processing.utility import padding
from trilogy.utility import UniqueList, unique

LOGGER_PREFIX = "[GEN_ROOT_MERGE_NODE]"


@dataclass
class SourceNodeCandidate:
    node: StrategyNode
    force_group: bool
    group_source_count: int
    conditions_deferred: bool


def finalize_select_node(
    candidate: SourceNodeCandidate,
    environment: BuildEnvironment,
    depth: int,
    defer_group: bool = False,
) -> StrategyNode:
    if candidate.force_group is True and not defer_group:
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} source requires group before consumption."
        )
        outputs = list(candidate.node.output_concepts)
        # the CASE of an `agg(x ? c)` read off a stored `agg(x)` is rendered in
        # the group, so the scan carries `c` up to it: a scan shared with
        # another reader is a CTE of its own
        candidate.node.add_output_concepts(
            _filtered_partial_args(candidate.node, outputs)
        )
        return GroupNode(
            output_concepts=outputs,
            input_concepts=candidate.node.output_concepts,
            environment=environment,
            parents=[candidate.node],
            depth=depth + 1,
            partial_concepts=candidate.node.partial_concepts,
            nullable_concepts=candidate.node.nullable_concepts,
            preexisting_conditions=candidate.node.preexisting_conditions,
            force_group=candidate.force_group,
        )
    if candidate.force_group is True and defer_group:
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} deferring source group until "
            "single grouped source merge can resolve grain."
        )
        candidate.node.group_deferred = True
    return candidate.node


def _filtered_partial_args(
    node: StrategyNode, outputs: list[BuildConcept]
) -> UniqueList[BuildConcept]:
    if not isinstance(node, SelectNode) or node.datasource is None:
        return UniqueList()
    datasource = node.datasource
    bound = {c.address for c in datasource.output_concepts}
    return unique(
        [
            arg
            for c in outputs
            if (filtered := c.filtered_rollup) is not None
            and datasource.aggregate_column_for(c) is None
            and datasource.filtered_column_for(c) is not None
            for arg in filtered[1].row_arguments
            if arg.address in bound
        ],
        "address",
    )


def subgraph_concepts(
    subgraph: list[str],
    environment: BuildEnvironment,
    requested: Sequence[BuildConcept],
) -> UniqueList[BuildConcept]:
    """The concepts a datasource subgraph reads. The graph keys a node by
    canonical address, so two requested names for one expression (`total`
    beside `sum(amount) by order_id as explicit`) are one node: each of them
    comes back, not only the `canonical_concepts` winner. The winner itself
    comes back only when nothing requested shares its canonical: an unrequested
    name (`planted_year` declared after `plant_year`, both `year(plant_date)`)
    would otherwise join the scan's outputs and its grain."""
    by_canonical: dict[str, list[BuildConcept]] = defaultdict(list)
    for c in unique(list(requested), "address"):
        by_canonical[c.canonical_address].append(c)
    out: list[BuildConcept] = []
    for node in (n for n in subgraph if is_concept_node(n)):
        winner = environment.canonical_concepts[node_address(node)]
        out.extend(by_canonical.get(winner.canonical_address) or [winner])
    return unique(out, "address")


def create_select_node_candidate(
    ds_name: str,
    all_concepts: list[BuildConcept],
    g: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    conditions: BuildWhereClause | None = None,
) -> SourceNodeCandidate:
    if all(c.derivation == Derivation.CONSTANT for c in all_concepts):
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} All concepts {[x.address for x in all_concepts]} are constants, returning constant node"
        )
        return SourceNodeCandidate(
            node=ConstantNode(
                output_concepts=all_concepts,
                input_concepts=[],
                environment=environment,
                parents=[],
                depth=depth,
                partial_concepts=[],
                force_group=False,
                preexisting_conditions=conditions.conditional if conditions else None,
            ),
            force_group=False,
            group_source_count=0,
            conditions_deferred=False,
        )

    datasource: BuildDatasource | BuildUnionDatasource = g.datasources[ds_name]

    if isinstance(datasource, BuildDatasource):
        bcandidate, force_group = create_datasource_node(
            datasource,
            all_concepts,
            environment,
            g.scope.datasources,
            depth,
            conditions=conditions,
        )
        return SourceNodeCandidate(
            node=bcandidate,
            force_group=force_group,
            group_source_count=1 if force_group else 0,
            conditions_deferred=conditions is not None
            and (
                bcandidate.preexisting_conditions is None
                or not condition_implies(
                    bcandidate.preexisting_conditions, conditions.conditional
                )
            ),
        )
    elif isinstance(datasource, BuildUnionDatasource):
        bcandidate, force_group, group_source_count = create_union_datasource_candidate(
            datasource,
            all_concepts,
            environment,
            g.scope.datasources,
            depth,
            conditions=conditions,
        )
        return SourceNodeCandidate(
            node=bcandidate,
            force_group=force_group,
            group_source_count=group_source_count,
            conditions_deferred=conditions is not None
            and (
                bcandidate.preexisting_conditions is None
                or not condition_implies(
                    bcandidate.preexisting_conditions, conditions.conditional
                )
            ),
        )
    else:
        raise TypeError(f"Unknown datasource type {datasource}")


def create_select_node(
    ds_name: str,
    all_concepts: list[BuildConcept],
    g: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    conditions: BuildWhereClause | None = None,
    defer_group: bool = False,
) -> StrategyNode:
    candidate = create_select_node_candidate(
        ds_name,
        all_concepts,
        g,
        environment,
        depth,
        conditions,
    )
    return finalize_select_node(candidate, environment, depth, defer_group)


def _computed_from(
    address: str, available: set[str], environment: BuildEnvironment
) -> bool:
    if address in available:
        return True
    concept = environment.concepts.get(address)
    if concept is None or concept.derivation != Derivation.BASIC:
        return False
    arguments = concept.concept_arguments
    return bool(arguments) and all(
        _computed_from(argument.address, available, environment)
        for argument in arguments
    )


def _computed_axes_grain(
    grain: BuildGrain, concepts: list[BuildConcept], environment: BuildEnvironment
) -> BuildGrain:
    """An aggregate is no grain component of a scan that reads the columns its
    axis is computed from (`count(x) by plant_year::int` beside `plant_year`):
    the scan holds it as a partial at their grain, re-aggregated where the
    axis is computed."""
    rows = {c.address for c in concepts if not c.is_aggregate}
    computed = {
        c.address
        for c in concepts
        if c.is_aggregate
        and c.address in grain.components
        and c.grain.components
        and not c.grain.abstract
        and all(_computed_from(a, rows, environment) for a in c.grain.components)
    }
    if not computed:
        return grain
    return BuildGrain(components=grain.components - computed)


def scan_target_grain(
    concepts: list[BuildConcept], environment: BuildEnvironment
) -> BuildGrain:
    """A merged attribute read without its own key is the grain itself: a
    scan of it is joined on the value, so its rows must be distinct values."""
    grain = _computed_axes_grain(
        BuildGrain.from_concepts(concepts, environment=environment),
        concepts,
        environment,
    )
    addresses = {c.address for c in concepts}
    merged = {
        c.address
        for c in concepts
        if is_join_key_group(c.address, environment)
        and not (c.keys or set()) & addresses
    }
    if not merged:
        return grain
    # the merged keys still determine the rest: `count(x) by species` beside a
    # merged `species` is no grain component of its own
    return BuildGrain(components=grain.components | merged)


def datasource_regroups(
    datasource: BuildDatasource,
    concepts: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """Whether a scan of `concepts` off `datasource` is grouped to them: the
    datasource is finer than they are, or declares no grain at all."""
    datasource_grain = BuildGrain.from_concepts(
        datasource.grain.components, environment=environment
    )
    if not datasource_grain.components:
        return any(
            x.granularity != Granularity.SINGLE_ROW for x in datasource.output_concepts
        )
    target = scan_target_grain(concepts, environment)
    # `agg(x ? c)` at the table's own grain still groups: its CASE is
    # rendered where the partials are re-aggregated
    return not datasource_grain.issubset(target) or (
        datasource_grain == target and bool(filtered_at_own_grain(datasource, concepts))
    )


@dataclass(frozen=True)
class _ScanRequest:
    """One datasource scan: what it is asked for and the grains it compares."""

    datasource: BuildDatasource
    all_concepts: list[BuildConcept]
    environment: BuildEnvironment
    conditions: BuildWhereClause | None
    target_grain: BuildGrain
    datasource_grain: BuildGrain


def _grouped_rollups(
    req: _ScanRequest,
    datasources: Sequence[BuildDatasource],
    force_group: bool,
    stacked: bool,
) -> list[BuildConcept]:
    """The partials a stacked arm or a regrouped scan carries up."""
    if stacked:
        return arm_rollup_concepts(
            req.datasource,
            req.all_concepts,
            req.environment.concepts,
            list(datasources),
            req.target_grain,
            req.conditions,
        )
    if force_group and holds_every_kept_row(req.datasource, req.conditions):
        return get_rollup_concepts(
            datasource=req.datasource,
            requested_concepts=req.all_concepts,
            concepts_by_address=req.environment.concepts,
            datasources=datasources,
            target_grain=req.target_grain,
            conditions=req.conditions,
        )
    return []


def _scan_rollups(
    req: _ScanRequest, grouped: list[BuildConcept]
) -> UniqueList[BuildConcept]:
    # A spelling of a stored aggregate at a grain coarser than the table's,
    # read at the table's grain (a membership key widened the scan), is a
    # partial of itself: each row holds one finer group's share.
    datasource, datasource_grain = req.datasource, req.datasource_grain
    return unique(
        grouped
        + [
            c
            for c in req.all_concepts
            if c.is_aggregate
            and _is_rollable_aggregate(c)
            and datasource_grain.issubset(req.target_grain)
            and not datasource_grain.issubset(c.grain)
            and (
                datasource.aggregate_column_for(c) is not None
                or _datasource_has_matching_rollup_aggregate(
                    datasource, c, req.environment.concepts
                )
            )
            and holds_every_kept_row(datasource, req.conditions)
        ],
        "address",
    )


def _scan_outputs(req: _ScanRequest, rollup_addresses: set[str]) -> list[BuildConcept]:
    datasource, datasource_grain = req.datasource, req.datasource_grain
    datasource_output_addresses = {c.address for c in datasource.output_concepts}
    return [
        c
        for c in req.all_concepts
        if not c.is_aggregate
        or c.address in rollup_addresses
        or datasource_grain.issubset(c.grain)
        or (c.is_aggregate and c.address in datasource_output_addresses)
        # Same metric, different spelling: an inline alias whose grain is a
        # property of this table's grain key shares neither address nor
        # canonical with the bound column. No re-aggregation is involved; the
        # scan is already at or above the target grain.
        or (
            c.is_aggregate
            and datasource_grain.issubset(req.target_grain)
            and datasource.aggregate_column_for(c) is not None
        )
    ]


def _partial_is_full(
    datasource: BuildDatasource, conditions: BuildWhereClause | None
) -> bool:
    return bool(
        conditions
        and datasource.non_partial_for
        and condition_meets(
            conditions.conditional, datasource.non_partial_for.conditional
        )
    )


def _scan_inputs(
    req: _ScanRequest,
    rollup_addresses: set[str],
    output_addresses: set[str],
    routed_conditions: BoolExpr | None,
) -> list[BuildConcept]:
    all_inputs = [c.concept for c in req.datasource.columns]
    canonical_all = CanonicalBuildConceptList(concepts=all_inputs)
    for x in req.all_concepts:
        # A signature-matched aggregate is an input of this scan even though no
        # column carries its address or canonical; without the input entry it
        # has no source_map binding and renders as an unbound reference.
        if x not in all_inputs and (
            x in canonical_all
            or x.address in rollup_addresses
            or (x.address in output_addresses and x.is_aggregate)
        ):
            all_inputs.append(x)
    # An aggregate column the scan's own WHERE reads (`where n > 0`) stays an
    # input: dropped, the filter renders the column's lineage over rows the
    # scan never reads.
    filter_addresses = (
        {c.address for c in routed_conditions.concept_arguments}
        if routed_conditions
        else set()
    )
    return [
        c
        for c in all_inputs
        if not c.is_aggregate
        or c.address in output_addresses
        or c.address in filter_addresses
    ]


def _proven_non_null(routed_conditions: BoolExpr | None) -> set[str]:
    # A column the scan's own applied WHERE proves non-null is not nullable in
    # this node's output and must not carry NULLABLE downstream; otherwise the
    # join scorer picks a null-safe OUTER join. Gate on routed_conditions: only
    # filters actually pushed into this scan. See
    # StrategyNode._refine_nullable_for_conditions for the consumer caveat.
    return condition_proves_non_null(routed_conditions) if routed_conditions else set()


def _satisfies_conditions(
    datasource: BuildDatasource, conditions: BuildWhereClause | None
) -> bool:
    return not datasource_has_filter_sensitive_aggregate(
        datasource, conditions
    ) and all(
        x.granularity == Granularity.SINGLE_ROW for x in datasource.output_concepts
    )


def create_datasource_node(
    datasource: BuildDatasource,
    all_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    depth: int,
    conditions: BuildWhereClause | None = None,
    injected_conditions: BoolExpr | None = None,
    stacked: bool = False,
) -> tuple[StrategyNode, bool]:
    """`stacked`: the scan is one arm of a covering union, which holds the
    rows the arm alone lacks."""
    req = _ScanRequest(
        datasource,
        all_concepts,
        environment,
        conditions,
        scan_target_grain(all_concepts, environment),
        BuildGrain.from_concepts(datasource.grain.components, environment=environment),
    )
    force_group = datasource_regroups(datasource, all_concepts, environment)
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX}_DS_NODE Select node of grain "
        f"{datasource.grain} for target grain {req.target_grain}: "
        f"{'wrapped in group' if force_group else 'no group required'}"
    )
    rollup_concepts = _scan_rollups(
        req, _grouped_rollups(req, datasources, force_group, stacked)
    )
    rollup_addresses = {c.address for c in rollup_concepts}
    output_concepts = _scan_outputs(req, rollup_addresses)
    output_addresses = {c.address for c in output_concepts}
    partial_is_full = _partial_is_full(datasource, conditions)
    routed_conditions = datasource_conditions(
        datasource, conditions, injected_conditions, partial_is_full
    )
    proven_non_null = _proven_non_null(routed_conditions)
    all_inputs = _scan_inputs(
        req, rollup_addresses, output_addresses, routed_conditions
    )
    satisfies_conditions = _satisfies_conditions(datasource, conditions)
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} creating select node for datasource {datasource.name} with conditions {routed_conditions}, "
        f"partial_is_full {partial_is_full}, satisfies_conditions {satisfies_conditions}, "
        f"force_group {force_group}"
    )
    partials, nullables = scan_stamps(
        datasource, output_concepts, partial_is_full, set(proven_non_null)
    )
    rval = SelectNode(
        input_concepts=all_inputs,
        output_concepts=sorted(output_concepts, key=lambda x: x.address),
        environment=environment,
        parents=[],
        depth=depth,
        partial_concepts=partials,
        rollup_concepts=rollup_concepts,
        nullable_concepts=nullables,
        partial_is_full=partial_is_full,
        non_null_proofs=set(proven_non_null),
        datasource=datasource,
        grain=datasource.grain,
        conditions=routed_conditions,
        preexisting_conditions=preexisting_conditions(
            datasource, conditions, partial_is_full, satisfies_conditions
        ),
    )
    return rval, force_group


def _effective_union_children(
    datasource: BuildUnionDatasource,
    conditions: BuildWhereClause | None,
    depth: int,
) -> list[tuple[BuildDatasource, BoolExpr | None]]:
    """The arms the conditions can reach, each with the condition it is
    injected with."""
    if not conditions:
        return [(child, None) for child in datasource.children]
    qcond = conditions.conditional
    non_partial_map = {
        child.name: child.non_partial_for for child in datasource.children
    }
    kept = filter_union_children(non_partial_map, qcond)
    for child in datasource.children:
        if child.name not in kept:
            logger.info(
                f"{padding(depth)}{LOGGER_PREFIX} dropping {child.name}: "
                f"non_partial_for {child.non_partial_for!r} mutually exclusive with {qcond!r}"
            )
    effective = [
        (child, kept[child.name]) for child in datasource.children if child.name in kept
    ]
    if len(effective) < len(datasource.children):
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} reduced union from {len(datasource.children)} "
            f"to {len(effective)} branch(es)"
        )
    return effective


def _union_arms(
    effective: list[tuple[BuildDatasource, BoolExpr | None]],
    all_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    depth: int,
) -> tuple[list[StrategyNode], bool, list[BoolExpr]]:
    """Each arm's scan, whether any regroups, and the absence atoms no arm
    can apply (`flag is null` on a column an arm never NULLs is a
    merge-level test, so the union must not claim it)."""
    force_group = False
    parents: list[StrategyNode] = []
    unclaimed: list[BoolExpr] = []
    for child, injected_cond in effective:
        if injected_cond is not None:
            unclaimed.extend(absence_atoms(child, injected_cond))
        subnode, fg = create_datasource_node(
            child,
            all_concepts,
            environment,
            datasources,
            depth + 1,
            injected_conditions=injected_cond,
            stacked=True,
        )
        parents.append(subnode)
        force_group = force_group or fg
    return parents, force_group, unclaimed


def create_union_datasource_candidate(
    datasource: BuildUnionDatasource,
    all_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    depth: int,
    conditions: BuildWhereClause | None = None,
) -> tuple[UnionNode, bool, int]:
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} generating union node parents with condition {conditions}"
    )
    effective = _effective_union_children(datasource, conditions, depth)
    parents, force_group, unclaimed = _union_arms(
        effective, all_concepts, environment, datasources, depth
    )
    # Stamped over the condition-filtered branches, not the full child list:
    # a dropped branch can't contribute (or heal) partiality.
    effective_union = BuildUnionDatasource(
        children=[child for child, _ in effective],
        non_partial_for=datasource.non_partial_for,
    )
    partial = scan_partial_addresses(
        effective_union,
        all_concepts,
        {c.concept.address for c in effective_union.columns},
    )
    union_preexisting = (
        strip_atoms(conditions.conditional, unclaimed) if conditions else None
    )
    # Arms already at the stack's grain scan their stored partials as-is; the
    # stack still sums them across arms.
    stack_rollups = source_rollup_concepts(
        datasource=effective_union,
        requested_concepts=all_concepts,
        concepts_by_address=environment.concepts,
        datasources=datasources,
        target_grain=scan_target_grain(all_concepts, environment),
    )
    force_group = force_group or bool(stack_rollups)
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} returning union node with {len(parents)} branch(es)"
    )
    union = UnionNode(
        output_concepts=all_concepts,
        input_concepts=all_concepts,
        environment=environment,
        parents=parents,
        depth=depth,
        partial_concepts=[c for c in all_concepts if c.address in partial],
        preexisting_conditions=union_preexisting,
        grain=BuildGrain.from_concepts(
            effective_union.grain.components, environment=environment
        ),
    )
    union.rollup_concepts = stack_rollups
    return union, force_group, int(force_group)
