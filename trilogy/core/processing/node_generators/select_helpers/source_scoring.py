from collections.abc import Collection
from dataclasses import dataclass

from trilogy.constants import logger
from trilogy.core import graph as nx
from trilogy.core.enums import AddressType
from trilogy.core.graph_models import (
    ReferenceGraph,
    SearchCriteria,
    concept_to_node,
    get_graph_exact_match,
    is_concept_node,
    is_datasource_node,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.condition_utility import condition_required_addresses
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.datasource.address import Address
from trilogy.core.processing.source_dominance import dominators
from trilogy.core.processing.utility import padding

LOGGER_PREFIX = "[GEN_ROOT_MERGE_NODE]"


def _structural_partial_concepts(
    ds: "BuildDatasource | BuildUnionDatasource",
) -> list[BuildConcept]:
    """Column-level (``~``) partials that survive a satisfied complete-where.

    For a union these are the children's unhealed intrinsic partials (see
    ``union_unhealed_partial_addresses``): a union of subset-covering bindings
    is still subset-covering, so it must not score as complete against a rival
    union whose children bind the same keys fully. A single datasource applies
    the same healing rule to its own partition (``pinned_partial_addresses``).
    """
    if isinstance(ds, BuildDatasource):
        pinned = ds.pinned_partial_addresses
        return [c.concept for c in ds.columns if c.concept.address in pinned]
    return ds.column_level_partial_concepts or []


def _graph_partial_concepts(
    g: ReferenceGraph, conditions: BuildWhereClause | None
) -> dict[str, list[BuildConcept]]:
    """Per datasource node, the concepts still partial once the query's own
    condition is taken into account. A `~` the WHERE completes for the whole
    plan was already dropped from the binding (`partial_bridging.decide_heal`)."""
    partial: dict[str, list[BuildConcept]] = {}
    for node, ds in g.datasources.items():
        if (
            ds.non_partial_for
            and conditions
            and condition_implies(
                conditions.conditional, ds.non_partial_for.conditional
            )
        ):
            # Condition satisfies the DS's complete-where, so the implicit
            # table-level partial stamp goes away; column-level ~ partials are
            # structural and survive.
            partial[node] = _structural_partial_concepts(ds)
        else:
            partial[node] = list(ds.partial_concepts)
    return partial


def get_graph_partial_nodes(
    g: ReferenceGraph,
    conditions: BuildWhereClause | None,
    excluding: frozenset[str] = frozenset(),
) -> dict[str, list[str]]:
    """`excluding`: addresses whose `~` binding this request treats as full."""
    return {
        node: [concept_to_node(c) for c in concepts if c.address not in excluding]
        for node, concepts in _graph_partial_concepts(g, conditions).items()
    }


def get_graph_partial_canonical(
    g: ReferenceGraph,
    conditions: BuildWhereClause | None,
    excluding: frozenset[str] = frozenset(),
) -> dict[str, set[str]]:
    return {
        node: {c.canonical_address for c in concepts if c.address not in excluding}
        for node, concepts in _graph_partial_concepts(g, conditions).items()
    }


def get_graph_grains(g: ReferenceGraph) -> dict[str, set[str]]:
    return {node: ds.grain.components for node, ds in g.datasources.items()}


def get_materialization_score(
    address: Address | AddressType | str, is_filtered: bool = False
) -> float:
    """Score datasource by materialization level. Lower is better."""
    base = -0.1 if is_filtered else 0.0

    if isinstance(address, str):
        return base
    address_type = address if isinstance(address, AddressType) else address.type
    if address_type == AddressType.TABLE:
        return base
    if address_type in (AddressType.CSV, AddressType.TSV, AddressType.PARQUET):
        return base + 1.0
    if address_type in (AddressType.QUERY, AddressType.SQL):
        return base + 2.0
    if address_type.is_program:
        return base + 3.0
    return base + 2.0


def _ds_mat_score(
    ds_name: str,
    datasources: dict[str, "BuildDatasource | BuildUnionDatasource"],
    relevant_concepts: list[str],
    partial_map: dict[str, list[str]],
    pool: list[BuildDatasource | BuildUnionDatasource],
) -> tuple[int, int, float, str]:
    """Complete for the request first, then not dominated by a twin
    (`source_dominance`), then the cheapest format."""
    partial_count = sum(
        1 for x in partial_map.get(ds_name, []) if x in relevant_concepts
    )
    ds = datasources.get(ds_name)
    if ds is None:
        return (partial_count, 0, 2, ds_name)
    dominated = dominators(ds, pool)
    if isinstance(ds, BuildDatasource):
        return (
            partial_count,
            dominated,
            get_materialization_score(ds.address, bool(ds.non_partial_for)),
            ds_name,
        )
    if isinstance(ds, BuildUnionDatasource):
        return (
            partial_count,
            dominated,
            max(
                get_materialization_score(child.address, bool(ds.non_partial_for))
                + 0.11
                for child in ds.children
            ),
            ds_name,
        )
    return (partial_count, dominated, 2, ds_name)


def deduplicate_datasources(
    datasets: list[str],
    relevant_concepts: list[str],
    g_edges: set[tuple[str, str]],
    datasources: dict[str, "BuildDatasource | BuildUnionDatasource"],
    depth: int = 0,
    partial_map: dict[str, list[str]] | None = None,
) -> list[str]:
    """Prune duplicate datasources that have identical relevant concept bindings."""
    if partial_map is None:
        partial_map = {}

    concept_to_ds: dict[frozenset[str], list[str]] = {}
    for ds in datasets:
        key = frozenset(
            c for c in relevant_concepts if (ds, c) in g_edges or (c, ds) in g_edges
        )
        concept_to_ds.setdefault(key, []).append(ds)

    deduplicated: list[str] = []
    for ds_list in concept_to_ds.values():
        if len(ds_list) == 1:
            deduplicated.append(ds_list[0])
        else:
            pool = [datasources[n] for n in ds_list if n in datasources]
            best_ds = min(
                ds_list,
                key=lambda n: _ds_mat_score(
                    n, datasources, relevant_concepts, partial_map, pool
                ),
            )
            deduplicated.append(best_ds)
            logger.info(
                f"{padding(depth)}{LOGGER_PREFIX} Pruned down duplicate datasources list {ds_list}, keeping {best_ds}"
            )
    return deduplicated


def score_datasource_node(
    node: str,
    datasources: dict[str, "BuildDatasource | BuildUnionDatasource"],
    grain_map: dict[str, set[str]],
    concept_map: dict[str, set[str]],
    exact_map: set[str],
    subgraphs: dict[str, list[str]],
    peers: Collection[str] = (),
) -> tuple[float, int, int, float, int, str]:
    """Score a datasource node for selection priority. Lower score wins.
    Among `peers`, a scan of finer grain than another loses to it: it holds
    at least as many rows."""
    ds = datasources.get(node)
    if ds is None:
        mat_score = 2.0
    elif isinstance(ds, BuildDatasource):
        mat_score = get_materialization_score(ds.address)
    elif isinstance(ds, BuildUnionDatasource):
        mat_score = max(
            get_materialization_score(child.address) for child in ds.children
        )
    else:
        mat_score = 2.0

    grain = grain_map[node]
    grain_score = len(grain) - sum(1 for x in concept_map[node] if x in grain)
    finer_score = int(
        any(_finer_grain(ds, datasources.get(peer)) for peer in peers if peer != node)
    )
    exact_score = 0 if node in exact_map else 0.5
    concept_count = len(subgraphs[node])
    return (mat_score, grain_score, finer_score, exact_score, concept_count, node)


def _finer_grain(
    ds: "BuildDatasource | BuildUnionDatasource | None",
    other: "BuildDatasource | BuildUnionDatasource | None",
) -> bool:
    """`ds` binds `other`'s grain, but `other` does not bind `ds`'s: each
    `other` row's key appears on at least one `ds` row."""
    if not isinstance(ds, BuildDatasource) or not isinstance(other, BuildDatasource):
        return False
    if not other.grain.components:
        return False
    return other.grain.components <= _bound(ds) and not (
        ds.grain.components <= _bound(other)
    )


def _bound(ds: BuildDatasource) -> set[str]:
    return {c.address for c in ds.output_concepts}


def _condition_atoms_sourceable_by_datasource(
    ds: BuildDatasource | BuildUnionDatasource | None,
    conditions: BuildWhereClause | None,
) -> set[str]:
    if conditions is None or not isinstance(ds, BuildDatasource):
        return set()
    outputs = {c.canonical_address for c in ds.output_concepts}
    return {
        str(atom)
        for atom in decompose_condition(conditions.conditional)
        if condition_required_addresses(atom).issubset(outputs)
    }


def _score_node(
    node: str,
    datasources: dict[str, BuildDatasource | BuildUnionDatasource],
    grain_length: dict[str, set[str]],
    concept_map: dict[str, set[str]],
    exact_map: set[str],
    subgraphs: dict[str, list[str]],
    depth: int,
    peers: Collection[str],
) -> tuple[float, int, int, float, int, str]:
    logger.debug(f"{padding(depth)}{LOGGER_PREFIX} scoring node {node}")
    score = score_datasource_node(
        node, datasources, grain_length, concept_map, exact_map, subgraphs, peers
    )
    logger.debug(f"{padding(depth)}{LOGGER_PREFIX} node {node} has score {score}")
    return score


def subgraph_is_complete(
    nodes: set[str] | list[str],
    targets: set[str],
    mapping: dict[str, str],
    g: nx.DiGraph,
) -> bool:
    mapped = {mapping.get(n, n) for n in nodes}
    if not targets.issubset(mapped):
        missing = targets - mapped
        logger.debug(
            f"Subgraph {nodes} is not complete, missing targets {missing} - mapped {mapped}"
        )
        return False

    has_ds_edge = {target: False for target in targets}
    for node in nodes:
        if is_concept_node(node):
            mapped_node = mapping.get(node, node)
            if (
                mapped_node in targets
                and not has_ds_edge[mapped_node]
                and any(
                    is_datasource_node(neighbor) for neighbor in nx.neighbors(g, node)
                )
            ):
                has_ds_edge[mapped_node] = True

    return all(has_ds_edge.values())


def filter_pseudonym_duplicates(
    concepts: list[BuildConcept], relevant: list[BuildConcept]
) -> list[BuildConcept]:
    """Filter out concepts whose pseudonyms are also in the list."""
    relevant_addrs = {c.address for c in relevant}
    concept_addrs = {c.address for c in concepts}
    to_remove: set[str] = set()
    for c in concepts:
        for p_addr in c.pseudonyms:
            if p_addr in concept_addrs:
                c_in_relevant = c.address in relevant_addrs
                p_in_relevant = p_addr in relevant_addrs
                if p_in_relevant and not c_in_relevant:
                    to_remove.add(c.address)
                    break
                elif c_in_relevant and not p_in_relevant:
                    to_remove.add(p_addr)
    return [c for c in concepts if c.address not in to_remove]


@dataclass(frozen=True)
class _SubgraphCoverage:
    """What each datasource subgraph covers of the request, and how it scores."""

    datasources: list[str]
    subgraphs: dict[str, list[str]]
    concept_map: dict[str, set[str]]
    non_partial_map: dict[str, set[str]]
    condition_atoms: dict[str, set[str]]
    join_nodes: dict[str, set[str]]
    sole_providers: set[str]
    exact_map: set[str]
    grain_length: dict[str, set[str]]


def _datasource_subgraphs(
    g: ReferenceGraph, relevant: list[BuildConcept], datasources: list[str]
) -> dict[str, list[str]]:
    """Each datasource's neighbors, less concepts a relevant pseudonym covers."""
    concepts = g.concepts
    subgraphs: dict[str, list[str]] = {}
    for ds in datasources:
        nodes = sorted(set(nx.all_neighbors(g, ds)))
        ds_concepts = [concepts[n] for n in nodes if n in concepts]
        filtered = filter_pseudonym_duplicates(ds_concepts, relevant)
        filtered_nodes = {concept_to_node(c) for c in filtered}
        subgraphs[ds] = [n for n in nodes if n not in concepts or n in filtered_nodes]
    return subgraphs


def _sole_providers(
    datasources: list[str], concept_map: dict[str, set[str]]
) -> set[str]:
    """Datasources that uniquely provide some requested concept: a bridge to one
    is load-bearing. A bridge to a datasource whose concepts are all
    available elsewhere is a redundant alternative path and stays prunable."""
    provider_count: dict[str, int] = {}
    for ds in datasources:
        for c in concept_map[ds]:
            provider_count[c] = provider_count.get(c, 0) + 1
    return {
        ds for ds in datasources if any(provider_count[c] == 1 for c in concept_map[ds])
    }


def _subgraph_coverage(
    g: ReferenceGraph,
    relevant: list[BuildConcept],
    criteria: SearchCriteria,
    conditions: BuildWhereClause | None,
    excluding: frozenset[str],
) -> _SubgraphCoverage:
    datasources = sorted(n for n in g.nodes if is_datasource_node(n))
    canonical_relevant = {c.canonical_address for c in relevant}
    concepts = g.concepts
    subgraphs = _datasource_subgraphs(g, relevant, datasources)
    partial_canonical = get_graph_partial_canonical(g, conditions, excluding)
    exact_map = get_graph_exact_match(
        g, criteria, conditions, allow_filter_application=False
    )
    grain_length = get_graph_grains(g)
    condition_atoms = {
        ds: _condition_atoms_sourceable_by_datasource(g.datasources.get(ds), conditions)
        for ds in datasources
    }
    concept_map: dict[str, set[str]] = {}
    non_partial_map: dict[str, set[str]] = {}
    for ds in datasources:
        # Judge coverage on the requested set only: a DS exposing extra
        # non-relevant concepts would otherwise look like it uniquely covers
        # something and never read as a subset of a broader DS.
        all_addrs = {
            concepts[c].canonical_address for c in subgraphs[ds]
        } & canonical_relevant
        concept_map[ds] = all_addrs
        non_partial_map[ds] = all_addrs - partial_canonical[ds]
    # Datasource-level join adjacency via shared concept nodes (join keys),
    # including structural keys that are NOT in the requested set. Used to keep
    # a datasource that is the sole bridge to another datasource from being
    # dropped as a mere concept-subset of a peer that can't reach it.
    join_nodes = {ds: {n for n in subgraphs[ds] if n in concepts} for ds in datasources}
    return _SubgraphCoverage(
        datasources,
        subgraphs,
        concept_map,
        non_partial_map,
        condition_atoms,
        join_nodes,
        _sole_providers(datasources, concept_map),
        exact_map,
        grain_length,
    )


def _bridge_edges(cov: _SubgraphCoverage, ds: str) -> set[tuple[str, str]]:
    # (other datasource, the join-key node shared with it). Keyed by join key,
    # not just by target: an FK bridge reaches a fact via a fine key (oid)
    # while a dimension peer reaches the same fact only via a coarse enum key
    # (channel). Comparing whole targets treats those as equivalent and drops
    # the FK bridge; comparing (target, key) edges keeps the distinction.
    mine = cov.join_nodes[ds]
    return {
        (o, n) for o in cov.datasources if o != ds for n in (mine & cov.join_nodes[o])
    }


def _sole_bridge(cov: _SubgraphCoverage, key: str, other_key: str) -> bool:
    """`key` may cover fewer requested concepts than `other_key` yet be the
    only join path to a sole provider (a dimension bridging a fact to a
    transitive attribute); dropping it would sever that join and fan the
    result out. A bridge to a redundant datasource is not protected."""
    other_edges = _bridge_edges(cov, other_key)
    return any(
        o != other_key and o in cov.sole_providers and (o, n) not in other_edges
        for (o, n) in _bridge_edges(cov, key)
    )


def _subgraph_dropped(
    cov: _SubgraphCoverage, g: ReferenceGraph, key: str, depth: int
) -> bool:
    """Whether `key` is a strict subset of a peer, or loses a tie to one."""
    value = cov.non_partial_map[key]
    all_concepts = cov.concept_map[key]
    is_subset = False
    matches = set()
    for other_key, other_all_concepts in cov.concept_map.items():
        other_value = cov.non_partial_map[other_key]
        if (
            key == other_key
            or not value.issubset(other_value)
            or not all_concepts.issubset(other_all_concepts)
        ):
            continue
        if not cov.condition_atoms[key].issubset(cov.condition_atoms[other_key]):
            continue
        if _sole_bridge(cov, key, other_key):
            continue
        if len(value) < len(other_value):
            is_subset = True
            logger.info(
                f"{padding(depth)}{LOGGER_PREFIX} Dropping subgraph {key} with {value} as it is a subset of {other_key} with {other_value}"
            )
        elif len(value) == len(other_value) and len(all_concepts) == len(
            other_all_concepts
        ):
            matches.add(other_key)
            matches.add(key)
    if matches and not is_subset:
        min_node = min(
            matches,
            key=lambda n: _score_node(
                n,
                g.datasources,
                cov.grain_length,
                cov.concept_map,
                cov.exact_map,
                cov.subgraphs,
                depth,
                matches,
            ),
        )
        logger.debug(
            f"{padding(depth)}{LOGGER_PREFIX} minimum source score is {min_node}"
        )
        is_subset = key != min_node
    return is_subset


def _prune_irrelevant_nodes(
    g: ReferenceGraph,
    relevant: list[BuildConcept],
    pruned_subgraphs: dict[str, list[str]],
    depth: int,
) -> dict[str, list[str]]:
    """Drop concept nodes neither requested nor shared between kept subgraphs."""
    concepts = g.concepts
    canonical_relevant = {c.canonical_address for c in relevant}
    canonical_map = {c.canonical_address: c.address for c in relevant}
    final_nodes = {n for v in pruned_subgraphs.values() for n in v}
    relevant_concepts_pre = {
        n: x.canonical_address
        for n in g.nodes()
        if (x := concepts.get(n, None)) and x.canonical_address in canonical_relevant
    }
    for node in final_nodes:
        keep = True
        if is_concept_node(node) and node not in relevant_concepts_pre:
            keep = (
                sum(1 for _, sub_nodes in pruned_subgraphs.items() if node in sub_nodes)
                > 1
            )
        if not keep:
            logger.debug(
                f"{padding(depth)}{LOGGER_PREFIX} Pruning node {node} as irrelevant after subgraph resolution"
            )
            pruned_subgraphs = {
                canonical_map.get(k, k): [n for n in v if n != node]
                for k, v in pruned_subgraphs.items()
            }
    return pruned_subgraphs


def resolve_subgraphs(
    g: ReferenceGraph,
    relevant: list[BuildConcept],
    criteria: SearchCriteria,
    conditions: BuildWhereClause | None,
    depth: int = 0,
    excluding: frozenset[str] = frozenset(),
) -> dict[str, list[str]]:
    """Resolve competing datasource subgraphs to the preferred source set.
    `excluding`: `~` keys this request reads as full bindings."""
    cov = _subgraph_coverage(g, relevant, criteria, conditions, excluding)
    pruned_subgraphs = {
        key: nodes
        for key, nodes in cov.subgraphs.items()
        if not _subgraph_dropped(cov, g, key, depth)
    }
    return _prune_irrelevant_nodes(g, relevant, pruned_subgraphs, depth)
