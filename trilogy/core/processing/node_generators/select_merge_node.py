from trilogy.constants import logger
from trilogy.core.enums import Derivation, Granularity, Purpose
from trilogy.core.graph_models import ReferenceGraph, SearchCriteria
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.discovery_validation import (
    ValidationResult,
    validate_stack,
)
from trilogy.core.processing.join_key_groups import coalescing_axis_group
from trilogy.core.processing.node_generators.select_graph_sources import (
    _source_concepts_via_graph,
)
from trilogy.core.processing.node_generators.select_helpers.condition_routing import (
    absence_atoms,
)
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    create_datasource_node,
    create_select_node,
)
from trilogy.core.processing.node_generators.select_helpers.source_scoring import (
    get_graph_partial_nodes,
    get_materialization_score,
    resolve_subgraphs,
    score_datasource_node,
)
from trilogy.core.processing.node_generators.select_merge_parents import (
    _condition_remaining_after_parents,
    _joint_plan,
    _merge_condition_routing,
    _merge_over_parents,
    _RequestSplit,
)
from trilogy.core.processing.node_generators.select_pruned_graph import (
    LOGGER_PREFIX,
    create_pruned_concept_graph,
)
from trilogy.core.processing.node_generators.select_root_searches import _root_searches
from trilogy.core.processing.nodes import (
    ConstantNode,
    MergeNode,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.utility import padding
from trilogy.utility import unique

__all__ = [
    "SearchCriteria",
    "create_datasource_node",
    "create_pruned_concept_graph",
    "create_select_node",
    "gen_select_merge_node",
    "get_graph_partial_nodes",
    "get_materialization_score",
    "resolve_subgraphs",
    "score_datasource_node",
]


def _lone_scan(node: StrategyNode) -> SelectNode | None:
    """The datasource scan under a chain of sole-parent wrappers (a
    force-grouped scan), or None when the node is not one scan."""
    while not isinstance(node, SelectNode):
        if len(node.parents) != 1:
            return None
        node = node.parents[0]
    return node


def _split_request(
    all_concepts: list[BuildConcept], environment: BuildEnvironment
) -> _RequestSplit:
    abstract_props = [
        c
        for c in all_concepts
        if c.grain.abstract
        and c.purpose == Purpose.PROPERTY
        and c.granularity == Granularity.SINGLE_ROW
        and c.address in environment.materialized_concepts
    ]
    constants = [c for c in all_concepts if c.derivation == Derivation.CONSTANT]
    excluded = {c.address for c in abstract_props} | {c.address for c in constants}
    normals = [c for c in all_concepts if c.address not in excluded]
    return _RequestSplit(normals, abstract_props, constants)


def _is_bare_coalescing_axis(
    split: _RequestSplit, environment: BuildEnvironment
) -> bool:
    # A request that is EXACTLY a coalescing (`full`/`union`) axis is a query
    # about the unified domain; datasource scoring here would project one
    # member's table as the axis. Decline it so the discovery loop's ROOT
    # dispatch assembles every member side (gen_coalescing_axis_node) and
    # applies conditions post-merge. Any other output in the request means
    # the author is querying a side; those stay on this path.
    return (
        len(split.normals) == 1
        and not split.abstract_props
        and not split.constants
        and split.normals[0].derivation == Derivation.ROOT
        and coalescing_axis_group(split.normals[0].address, environment) is not None
    )


def _abstract_only_node(
    abstract_props: list[BuildConcept],
    g: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    accept_partial: bool,
    conditions: BuildWhereClause | None,
) -> StrategyNode | None:
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} only abstract-grain property inputs ({abstract_props}), sourcing each independently"
    )
    abstract_searches = [
        _source_concepts_via_graph(
            [p], g, environment, depth + 1, accept_partial, conditions
        )
        for p in abstract_props
    ]
    abstract_nodes = [n for search in abstract_searches for n in search.nodes]
    if len(abstract_nodes) < len(abstract_props):
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} not all abstract properties could be sourced, cannot generate select node."
        )
        return None
    if not abstract_nodes:
        return None
    if len(abstract_nodes) == 1:
        return abstract_nodes[0]
    preexisting, merge_condition, _ = _merge_condition_routing(
        abstract_nodes, abstract_props, conditions
    )
    return MergeNode(
        output_concepts=abstract_props,
        input_concepts=abstract_props,
        environment=environment,
        depth=depth,
        parents=abstract_nodes,
        conditions=merge_condition,
        preexisting_conditions=preexisting,
        planned_pairs=_joint_plan(abstract_searches),
    )


def _constant_only_node(
    constants: list[BuildConcept],
    environment: BuildEnvironment,
    depth: int,
    conditions: BuildWhereClause | None,
) -> StrategyNode | None:
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} only constant inputs to discovery ({constants}), returning constant node directly"
    )
    for x in constants:
        logger.info(f"{padding(depth)}{LOGGER_PREFIX} {x} {x.lineage} {x.derivation}")
    if conditions:
        if not all(
            x.derivation == Derivation.CONSTANT for x in conditions.row_arguments
        ):
            logger.info(
                f"{padding(depth)}{LOGGER_PREFIX} conditions being passed in to constant node {conditions}, but not all concepts are constants, cannot generate select node."
            )
            return None
        else:
            constants += conditions.row_arguments

    return ConstantNode(
        output_concepts=constants,
        input_concepts=[],
        environment=environment,
        parents=[],
        depth=depth,
        partial_concepts=[],
        force_group=False,
        conditions=conditions.conditional if conditions else None,
    )


def _lone_scan_leaves_absence(
    parents: list[StrategyNode], conditions: BuildWhereClause | None
) -> bool:
    # a lone scan that routed an absence atom off its rows (`status is null`
    # on a scan bound `~`, a merge-level test: `absence_atoms`) was not
    # extended here, so nothing above re-applies it; the merge over it
    # carries the remainder as the multi-parent path does. A tautology the
    # scan dropped, or an atom over what it does not hold, is not that.
    scan = _lone_scan(parents[0]) if len(parents) == 1 else None
    return (
        conditions is not None
        and scan is not None
        and scan.datasource is not None
        and (remaining := _condition_remaining_after_parents(parents, conditions))
        is not None
        and bool(absence_atoms(scan.datasource, remaining))
    )


def _candidate_validates(
    candidate: StrategyNode,
    all_concepts: list[BuildConcept],
    conditions: BuildWhereClause,
    environment: BuildEnvironment,
    depth: int,
    accept_partial: bool,
) -> bool:
    validate_targets = list(all_concepts)
    completion_mandatory = unique(
        validate_targets + list(conditions.row_arguments), "address"
    )
    complete, _, _, _ = validate_stack(
        environment,
        [candidate],
        validate_targets,
        completion_mandatory,
        conditions=conditions,
        accept_partial=accept_partial,
    )
    if complete != ValidationResult.COMPLETE:
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} candidate validation state was {complete}; returning None"
        )
        return False
    return True


def gen_select_merge_node(
    all_concepts: list[BuildConcept],
    g: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    accept_partial: bool = False,
    conditions: BuildWhereClause | None = None,
    outputs: list[BuildConcept] | None = None,
) -> StrategyNode | None:
    split = _split_request(all_concepts, environment)
    normals, abstract_props, constants = split
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} generating select merge node for normals: {normals}, abstract_props: {abstract_props}, constants: {constants}, conditions: {conditions}"
    )
    if _is_bare_coalescing_axis(split, environment):
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} bare coalescing axis request;"
            " declining direct select so the loop assembles all member sides"
        )
        return None
    if not normals and not constants and abstract_props:
        return _abstract_only_node(
            abstract_props, g, environment, depth, accept_partial, conditions
        )
    if not normals and not abstract_props and constants:
        return _constant_only_node(constants, environment, depth, conditions)
    searches = _root_searches(
        all_concepts, split, g, environment, depth, accept_partial, conditions
    )
    if searches is None:
        return None
    parents = [node for search in searches for node in search.nodes]
    candidate: StrategyNode
    if (
        len(parents) == 1
        and not constants
        and not _lone_scan_leaves_absence(parents, conditions)
    ):
        candidate = parents[0]
    else:
        candidate = _merge_over_parents(
            parents,
            searches,
            split,
            all_concepts,
            outputs,
            environment,
            depth,
            conditions,
        )
    if conditions and not _candidate_validates(
        candidate, all_concepts, conditions, environment, depth, accept_partial
    ):
        return None
    return candidate
