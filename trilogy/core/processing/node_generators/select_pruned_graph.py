"""The pruned concept graph a select merge searches: rollup edges, relevant
datasets and concept nodes, and partial edges dropped."""

from trilogy.constants import logger
from trilogy.core import graph as nx
from trilogy.core.graph_models import (
    ReferenceGraph,
    SearchCriteria,
    concept_to_node,
    is_datasource_node,
    prune_sources_for_aggregates,
    prune_sources_for_conditions,
)
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    holds_every_kept_row,
    source_rollup_concepts,
)
from trilogy.core.processing.node_generators.common import reinject_common_join_keys_v2
from trilogy.core.processing.node_generators.select_helpers.source_scoring import (
    deduplicate_datasources,
    get_graph_partial_nodes,
    subgraph_is_complete,
)
from trilogy.core.processing.utility import padding

LOGGER_PREFIX = "[GEN_ROOT_MERGE_NODE]"


def _candidate_rollup_edges(
    g: ReferenceGraph,
    node: str,
    datasource: BuildDatasource | BuildUnionDatasource,
) -> list[tuple[str, str]]:
    """The graph's rollup candidacy edges off `node` (`env_processor.rollup_
    edges`): aggregates it does not bind but could roll up to."""
    if not isinstance(datasource, BuildDatasource):
        return []
    bound = {c.address for c in datasource.output_concepts}
    out: list[tuple[str, str]] = []
    for neighbor in list(g.neighbors(node)):
        concept = g.concepts.get(neighbor)
        if (
            concept is not None
            and concept.is_aggregate
            and concept.address not in bound
        ):
            out.extend([(node, neighbor), (neighbor, node)])
    return out


def _add_rollup_edges(
    g: ReferenceGraph,
    orig_g: ReferenceGraph,
    all_concepts: list[BuildConcept],
    datasources: list[BuildDatasource],
    conditions: BuildWhereClause | None,
) -> None:
    """Drop the rollup candidacy of a source the conditions thin, and wire
    each other source to the aggregates it can roll up to."""
    concepts_by_address = {c.address: c for c in orig_g.concepts.values()}
    target_grain = BuildGrain.from_concepts(all_concepts)
    rollup_edges: list[tuple[str, str]] = []
    for node_address, datasource in list(g.datasources.items()):
        if not holds_every_kept_row(datasource, conditions):
            g.remove_edges_from(_candidate_rollup_edges(g, node_address, datasource))
            continue
        for concept in source_rollup_concepts(
            datasource=datasource,
            requested_concepts=all_concepts,
            concepts_by_address=concepts_by_address,
            datasources=datasources,
            target_grain=target_grain,
            conditions=conditions,
        ):
            cnode = concept_to_node(concept)
            g.concepts[cnode] = concept
            rollup_edges.append((node_address, cnode))
            rollup_edges.append((cnode, node_address))
    g.add_edges_from(rollup_edges)


def _relevant_concept_nodes(
    g: ReferenceGraph,
    concepts: dict[str, BuildConcept],
    target_addresses: set[str],
) -> dict[str, str]:
    """Each node of a requested concept (synonyms filtered out), to its
    canonical address."""
    return {
        n: x.canonical_address
        for n in g.nodes()
        if (x := concepts.get(n, None)) and x.canonical_address in target_addresses
    }


def _drop_partial_edges(
    g: ReferenceGraph,
    orig_g: ReferenceGraph,
    partial: dict[str, list[str]],
) -> None:
    datasource_map = orig_g.datasources
    to_remove = [
        edge
        for edge in g.edges
        if (edge[0] in datasource_map and edge[1] in partial.get(edge[0], []))
        or (edge[1] in datasource_map and edge[0] in partial.get(edge[1], []))
    ]
    g.remove_edges_from(to_remove)


def _relevant_datasets(
    g: ReferenceGraph,
    relevant_concepts: list[str],
    partial: dict[str, list[str]],
    depth: int,
) -> list[str]:
    g_edges = set(g.edges)
    relevant_datasets = [
        n for n in g.datasources if any((n, x) in g_edges for x in relevant_concepts)
    ]
    logger.info(
        f"{padding(depth)}{LOGGER_PREFIX} Relevant datasets after pruning: {relevant_datasets}"
    )
    return deduplicate_datasources(
        relevant_datasets, relevant_concepts, g_edges, g.datasources, depth, partial
    )


def _pseudonym_synonyms(all_concepts: list[BuildConcept]) -> dict[str, str]:
    synonyms: dict[str, str] = {}
    for c in all_concepts:
        for xc in c.pseudonyms:
            synonyms[xc] = c.address
    return synonyms


def _resolves_as_one_subgraph(
    g: ReferenceGraph,
    target_addresses: set[str],
    relevant_concepts_pre: dict[str, str],
    depth: int,
) -> bool:
    subgraphs = [
        s
        for s in nx.connected_components(g.to_undirected())
        if subgraph_is_complete(s, target_addresses, relevant_concepts_pre, g)
    ]
    if not subgraphs:
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} cannot resolve root graph - no subgraphs after node prune"
        )
        return False
    if len(subgraphs) != 1:
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} cannot resolve root graph - subgraphs are split - have {len(subgraphs)} from {subgraphs}"
        )
        return False
    return True


def create_pruned_concept_graph(
    g: ReferenceGraph,
    all_concepts: list[BuildConcept],
    datasources: list[BuildDatasource],
    criteria: SearchCriteria,
    environment: BuildEnvironment,
    conditions: BuildWhereClause | None = None,
    depth: int = 0,
    allow_intersection: bool = False,
) -> ReferenceGraph | None:
    orig_g = g
    g = g.copy()
    _add_rollup_edges(g, orig_g, all_concepts, datasources, conditions)

    prune_sources_for_conditions(
        g,
        criteria,
        conditions,
        allow_intersection,
        {c.canonical_address for c in all_concepts},
    )
    prune_sources_for_aggregates(g, all_concepts, logger, orig_g=orig_g)

    target_addresses = {c.canonical_address for c in all_concepts}
    relevant_concepts_pre = _relevant_concept_nodes(
        g, orig_g.concepts, target_addresses
    )
    relevant_concepts: list[str] = list(relevant_concepts_pre.keys())
    # a span this group does not extend is completed above or demanded by
    # nothing: the fact's own `~` column is as full as this scan needs
    promoted = environment.span_scope.declined
    partial = get_graph_partial_nodes(g, conditions, excluding=promoted)
    if criteria == SearchCriteria.FULL_ONLY:
        _drop_partial_edges(g, orig_g, partial)

    relevant_datasets = _relevant_datasets(g, relevant_concepts, partial, depth)
    keep = set(relevant_datasets)
    keep.update(relevant_concepts)
    g.remove_nodes_from([n for n in g.nodes() if n not in keep])

    reinject_common_join_keys_v2(
        orig_g, g, _pseudonym_synonyms(all_concepts), add_joins=True
    )
    if not _resolves_as_one_subgraph(g, target_addresses, relevant_concepts_pre, depth):
        return None

    # add back any relevant edges that might have been partially filtered
    relevant = set(relevant_concepts + relevant_datasets)
    g.add_edges_from(
        edge for edge in orig_g.edges() if edge[0] in relevant and edge[1] in relevant
    )

    if not any(is_datasource_node(n) for n in g.nodes):
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} cannot resolve root graph - No datasource nodes found"
        )
        return None

    return g
