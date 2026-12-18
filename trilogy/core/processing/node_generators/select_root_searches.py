"""A select merge's root searches and its normal scans."""

from trilogy.constants import logger
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.node_generators.select_graph_sources import (
    NO_SCANS,
    SourcedScans,
    _conditions_can_be_sourced_by_components,
    _source_concepts_via_graph,
)
from trilogy.core.processing.node_generators.select_helpers.condition_routing import (
    covered_conditions,
)
from trilogy.core.processing.node_generators.select_merge_parents import _RequestSplit
from trilogy.core.processing.node_generators.select_pruned_graph import LOGGER_PREFIX
from trilogy.core.processing.utility import padding
from trilogy.utility import unique


def _condition_source_concepts(
    atoms: list[BoolExpr],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    concepts = [c for atom in atoms for c in atom.row_arguments]
    seen = {c.address for c in concepts}
    for concept in list(concepts):
        for key in concept.keys or []:
            if key in seen:
                continue
            key_concept = environment.concepts.get(key)
            if key_concept is None:
                continue
            concepts.append(key_concept)
            seen.add(key)
    return concepts


def _normal_scans(
    all_concepts: list[BuildConcept],
    split: _RequestSplit,
    g: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    accept_partial: bool,
    conditions: BuildWhereClause | None,
) -> SourcedScans | None:
    """The covering scans for the request's normal concepts, retrying with
    condition inputs and then covered conditions; None when none covers."""
    normals, abstract_props = split.normals, split.abstract_props
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} searching for root source graph for concepts {[c.address for c in all_concepts]} and conditions {conditions}"
    )
    found = _source_concepts_via_graph(
        normals,
        g,
        environment,
        depth,
        accept_partial,
        conditions,
        scalars=abstract_props,
    )
    if (
        not found.nodes
        and conditions
        and _conditions_can_be_sourced_by_components(conditions, g.scope.datasources)
    ):
        augmented = unique(
            normals
            + _condition_source_concepts(
                decompose_condition(conditions.conditional), environment
            ),
            "address",
        )
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} retrying source graph with "
            "condition inputs; WHERE atoms are covered by component sources."
        )
        found = _source_concepts_via_graph(
            augmented,
            g,
            environment,
            depth,
            accept_partial,
            conditions,
            scalars=abstract_props,
        )
    if not found.nodes and conditions:
        # Retry pruning with only the condition atoms implied by some
        # datasource's non_partial_for; the owning partial datasource is
        # guaranteed to apply them, so foreign datasources survive via the
        # intersection check. The full conditions still go through as
        # filter_conditions so per-datasource WHERE clauses are preserved.
        covered = covered_conditions(conditions, g.scope.datasources)
        if covered:
            found = _source_concepts_via_graph(
                normals,
                g,
                environment,
                depth,
                accept_partial,
                covered,
                allow_intersection=True,
                filter_conditions=conditions,
                scalars=abstract_props,
            )
    if not found.nodes:
        logger.info(f"{padding(depth)}{LOGGER_PREFIX} no covering graph found.")
        return None
    return found


def _root_searches(
    all_concepts: list[BuildConcept],
    split: _RequestSplit,
    g: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    accept_partial: bool,
    conditions: BuildWhereClause | None,
) -> list[SourcedScans] | None:
    """The normals' scans, then one per abstract property they do not carry;
    None when any of them cannot be sourced."""
    searches: list[SourcedScans] = []
    found = NO_SCANS
    if split.normals:
        normal = _normal_scans(
            all_concepts, split, g, environment, depth, accept_partial, conditions
        )
        if normal is None:
            return None
        found = normal
        searches.append(found)
    carried = {c.address for node in found.nodes for c in node.output_concepts}
    for p in split.abstract_props:
        if p.address in carried:
            continue
        abstract = _source_concepts_via_graph(
            [p], g, environment, depth + 1, accept_partial, conditions
        )
        if not abstract.nodes:
            logger.info(
                f"{padding(depth)}{LOGGER_PREFIX} no source found for abstract property {p}, cannot generate select node."
            )
            return None
        searches.append(abstract)
    return searches
