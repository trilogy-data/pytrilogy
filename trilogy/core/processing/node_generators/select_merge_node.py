from collections.abc import Sequence
from typing import NamedTuple

from trilogy.constants import logger
from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
    Granularity,
    JoinType,
    Purpose,
)
from trilogy.core.graph_models import (
    ReferenceGraph,
    SearchCriteria,
    concept_to_node,
    is_datasource_node,
    prune_sources_for_aggregates,
    prune_sources_for_conditions,
)
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    BuildDatasource,
    BuildGrain,
    BuildUnionDatasource,
    BuildWhereClause,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    holds_every_kept_row,
    merge_rollup_concepts,
    source_rollup_concepts,
)
from trilogy.core.processing.condition_utility import (
    combine_condition_atoms,
    condition_implies,
    condition_required_addresses,
    decompose_condition,
    is_scalar_condition,
)
from trilogy.core.processing.discovery_validation import (
    ValidationResult,
    validate_stack,
)
from trilogy.core.processing.join_key_groups import (
    coalescing_axis_group,
)
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.node_generators.common import (
    reinject_common_join_keys_v2,
)
from trilogy.core.processing.node_generators.select_helpers.condition_routing import (
    absence_atoms,
    covered_conditions,
)
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    SourceNodeCandidate,
    create_datasource_node,
    create_select_node,
    create_select_node_candidate,
    finalize_select_node,
    subgraph_concepts,
)
from trilogy.core.processing.node_generators.select_helpers.source_scoring import (
    deduplicate_datasources,
    get_graph_partial_nodes,
    get_materialization_score,
    resolve_subgraphs,
    score_datasource_node,
    subgraph_is_complete,
)
from trilogy.core.processing.nodes import (
    ConstantNode,
    MergeNode,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.utility import padding
from trilogy.utility import UniqueList, unique

LOGGER_PREFIX = "[GEN_ROOT_MERGE_NODE]"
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


class SourcedScans(NamedTuple):
    nodes: list[StrategyNode]
    # each scan pairs with another on what the pruned graph links both to
    plan: PlannedPairs


NO_SCANS = SourcedScans([], PlannedPairs({}, {}))


def _graph_join_plan(
    pruned: ReferenceGraph,
    scans: dict[str, StrategyNode],
    environment: BuildEnvironment,
) -> PlannedPairs:
    """Two scans pair on the value classes the pruned graph links both to."""
    linked = {
        ds: {
            pruned.concepts[n].address
            for n in set(pruned.predecessors(ds)) | set(pruned.successors(ds))
            if n in pruned.concepts
        }
        for ds in scans
    }
    roots = environment.address_roots()
    classes = {
        ds: {roots.get(address, address) for address in addresses}
        for ds, addresses in linked.items()
    }
    names = sorted(scans)
    return PlannedPairs.over_scans(
        {id(node): frozenset({ds}) for ds, node in scans.items()},
        {
            frozenset({a, b}): frozenset(
                address
                for address in linked[a] | linked[b]
                if roots.get(address, address) in classes[a] & classes[b]
            )
            for i, a in enumerate(names)
            for b in names[i + 1 :]
        },
        pruned.datasources,
    )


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


def _search_attempts(accept_partial: bool) -> list[SearchCriteria]:
    search_attempts = [SearchCriteria.FULL_ONLY]
    if accept_partial:
        search_attempts.append(SearchCriteria.PARTIAL_UNSCOPED)
        search_attempts.append(SearchCriteria.PARTIAL_INCLUDING_SCOPED)
    return search_attempts


def _pruned_subgraphs(
    concepts: list[BuildConcept],
    g: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    accept_partial: bool,
    conditions: BuildWhereClause | None,
    allow_intersection: bool,
    select_conditions: BuildWhereClause | None,
) -> tuple[ReferenceGraph | None, dict[str, list[str]]]:
    """The first search criteria whose pruned graph exists, and the
    datasource subgraphs resolved on it."""
    pruned: ReferenceGraph | None = None
    sub_nodes: dict[str, list[str]] = {}
    for attempt in _search_attempts(accept_partial):
        pruned = create_pruned_concept_graph(
            g,
            concepts,
            criteria=attempt,
            environment=environment,
            conditions=conditions,
            datasources=list(g.scope.datasources),
            depth=depth,
            allow_intersection=allow_intersection,
        )
        if not pruned:
            continue
        sub_nodes = resolve_subgraphs(
            pruned,
            relevant=concepts,
            criteria=attempt,
            conditions=select_conditions,
            depth=depth,
            excluding=environment.span_scope.declined,
        )
        break
    return pruned, sub_nodes


def _scan_candidates(
    scans: dict[str, UniqueList[BuildConcept]],
    pruned: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    conditions: BuildWhereClause | None,
) -> list[SourceNodeCandidate]:
    return [
        create_select_node_candidate(
            k,
            scan,
            g=pruned,
            environment=environment,
            depth=depth,
            conditions=conditions,
        )
        for k, scan in scans.items()
    ]


def _covering_scan(
    candidates: list[SourceNodeCandidate],
    concepts: list[BuildConcept],
    select_conditions: BuildWhereClause | None,
    environment: BuildEnvironment,
    depth: int,
) -> SourcedScans | None:
    """The cheapest one candidate that answers the whole request alone."""
    covering_candidates = [
        candidate
        for candidate in candidates
        if _candidate_satisfies_request(candidate, concepts, select_conditions)
    ]
    if not covering_candidates:
        return None
    best = min(
        covering_candidates,
        key=lambda c: (
            c.group_source_count,
            len(c.node.usable_outputs),
            str(c.node),
        ),
    )
    node = finalize_select_node(
        best,
        environment=environment,
        depth=depth,
    )
    return SourcedScans([node], PlannedPairs({id(node): frozenset({"scan"})}, {}))


def _progressive_candidates(
    candidates: list[SourceNodeCandidate],
    trial: list[SourceNodeCandidate],
    conditions: BuildWhereClause,
    depth: int,
) -> list[SourceNodeCandidate] | None:
    """Grouped sources keep the atoms they apply, flat ones defer the rest to
    the merge; None where that leaves nothing the merge can apply."""
    grouped_candidates = [
        filtered
        for filtered, unfiltered in zip(candidates, trial, strict=True)
        if unfiltered.group_source_count > 0 or unfiltered.force_group
    ]
    if not grouped_candidates:
        return None
    mixed = [
        (
            unfiltered
            if unfiltered.group_source_count == 0 and not unfiltered.force_group
            else filtered
        )
        for filtered, unfiltered in zip(candidates, trial, strict=True)
    ]
    pushed = _condition_atoms_applied_by_candidates(grouped_candidates)
    remaining = combine_condition_atoms(
        [
            atom
            for atom in decompose_condition(conditions.conditional)
            if atom not in pushed
        ]
    )
    if remaining and _condition_can_apply_after_node_merge(
        [c.node for c in mixed], remaining
    ):
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} progressively routing WHERE; "
            "grouped sources keep applicable atoms and flat sources defer "
            "remaining atoms to the merge"
        )
        return mixed
    return None


def _routed_candidates(
    candidates: list[SourceNodeCandidate],
    scans: dict[str, UniqueList[BuildConcept]],
    pruned: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    conditions: BuildWhereClause,
    defer_conditions_to_merge: bool,
) -> list[SourceNodeCandidate]:
    """Several scans under a WHERE: where it is applied, per scan or above
    their merge."""
    trial = _scan_candidates(scans, pruned, environment, depth, None)
    # Only defer for a flat star: every source must be a single ungrouped
    # scan, so the merge can apply the WHERE across the joined rowset.
    safe = all(t.group_source_count == 0 and not t.force_group for t in trial)
    if defer_conditions_to_merge and safe:
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} conditions sourceable by "
            f"components; deferring WHERE to merge across {len(scans)} "
            "sources rather than pushing into each subselect"
        )
        return trial
    mixed = _progressive_candidates(candidates, trial, conditions, depth)
    return candidates if mixed is None else mixed


def _built_scans(
    scans: dict[str, UniqueList[BuildConcept]],
    candidates: list[SourceNodeCandidate],
    pruned: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
) -> SourcedScans:
    """Each candidate finalized, grouping deferred to the merge where one
    grouped source holds back its condition."""
    group_source_count = sum(c.group_source_count for c in candidates)
    grouped_condition_deferred = any(
        c.force_group and c.conditions_deferred for c in candidates
    )
    defer_group = (
        len(candidates) > 1 and group_source_count == 1 and grouped_condition_deferred
    )
    if len(candidates) > 1 and group_source_count > 1:
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} keeping source groups before merge; "
            f"{group_source_count} grouped source branches would be joined."
        )
    built = {
        ds: finalize_select_node(
            candidate,
            environment=environment,
            depth=depth,
            defer_group=defer_group,
        )
        for ds, candidate in zip(scans, candidates, strict=True)
    }
    return SourcedScans(
        list(built.values()), _graph_join_plan(pruned, built, environment)
    )


def _source_concepts_via_graph(
    concepts: list[BuildConcept],
    g: ReferenceGraph,
    environment: BuildEnvironment,
    depth: int,
    accept_partial: bool = False,
    conditions: BuildWhereClause | None = None,
    allow_intersection: bool = False,
    filter_conditions: BuildWhereClause | None = None,
    scalars: Sequence[BuildConcept] = (),
) -> SourcedScans:
    """Run the pruned-graph, subgraph, SelectNode pipeline for a list of concepts.

    `conditions` drives graph pruning; `filter_conditions`, when set, is what
    the SelectNodes apply as WHERE instead. `scalars` are single-row
    properties a chosen scan reads off its own rows when it binds them
    (`_carry_scalars`); they never steer which scans are chosen.
    """
    # Only defer when this is the primary pruning pass. The partial-datasource
    # path uses filter_conditions and must still push per-source WHEREs.
    defer_conditions_to_merge = (
        filter_conditions is None
        and conditions is not None
        and _conditions_can_be_sourced_by_components(conditions, g.scope.datasources)
    )
    select_conditions = (
        filter_conditions if filter_conditions is not None else conditions
    )
    pruned, sub_nodes = _pruned_subgraphs(
        concepts,
        g,
        environment,
        depth,
        accept_partial,
        conditions,
        allow_intersection,
        select_conditions,
    )
    if not pruned:
        return NO_SCANS
    scans = _carry_scalars(
        {
            k: subgraph_concepts(subgraph, environment, concepts)
            for k, subgraph in sub_nodes.items()
        },
        pruned,
        scalars,
    )
    candidates = _scan_candidates(scans, pruned, environment, depth, select_conditions)
    covering = _covering_scan(
        candidates, concepts, select_conditions, environment, depth
    )
    if covering is not None:
        return covering
    if conditions and len(sub_nodes) > 1:
        candidates = _routed_candidates(
            candidates,
            scans,
            pruned,
            environment,
            depth,
            conditions,
            defer_conditions_to_merge,
        )
    if select_conditions and not _candidates_route_conditions(
        candidates, select_conditions
    ):
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} candidates cannot route WHERE "
            f"{select_conditions}; trying next concept set"
        )
        return NO_SCANS
    return _built_scans(scans, candidates, pruned, environment, depth)


def _carry_scalars(
    scans: dict[str, UniqueList[BuildConcept]],
    g: ReferenceGraph,
    scalars: Sequence[BuildConcept],
) -> dict[str, UniqueList[BuildConcept]]:
    """A `<*>` property holds one value, so a scan binding it completely reads
    it off its own rows. Sourced apart, a search picks any binder: one that is
    another fact's table turns a slice of this scan into a join of both, and
    the consumer of the slice keeps the join. Each is carried by one scan
    only, so it never becomes a join key between them."""
    carried: set[str] = set()
    out: dict[str, UniqueList[BuildConcept]] = {}
    for name, concepts in scans.items():
        datasource = g.datasources[name]
        partial = {c.address for c in datasource.partial_concepts}
        bound = {
            c.concept.address
            for c in datasource.columns
            if c.concept.address not in partial
        }
        riders = [s for s in scalars if s.address in bound and s.address not in carried]
        carried.update(s.address for s in riders)
        out[name] = unique(concepts + riders, "address")
    return out


def _conditions_can_be_sourced_by_components(
    conditions: BuildWhereClause,
    datasources: Sequence[BuildDatasource],
) -> bool:
    """Whether every WHERE atom is coverable by a complete, non-aggregate
    source, so the WHERE can be merged-then-reapplied rather than pushed per
    source. Only the early routing check: the caller still builds
    conditionless trial candidates and only accepts deferral for flat scans."""
    return len(_sourceable_condition_atoms(conditions, datasources)) == len(
        decompose_condition(conditions.conditional)
    )


def _sourceable_condition_atoms(
    conditions: BuildWhereClause,
    datasources: Sequence[BuildDatasource],
) -> list[BoolExpr]:
    complete = [
        ds
        for ds in datasources
        if not ds.non_partial_for
        and not any(c.is_aggregate for c in ds.output_concepts)
    ]
    if not complete:
        return []
    available: set[str] = set()
    for ds in complete:
        partial = {c.canonical_address for c in ds.partial_concepts}
        available.update(
            c.canonical_address
            for c in ds.output_concepts
            if c.canonical_address not in partial
        )
    sourceable = []
    for atom in decompose_condition(conditions.conditional):
        if any(arg for group in atom.existence_arguments for arg in group):
            continue
        if not is_scalar_condition(atom):
            continue
        if condition_required_addresses(atom).issubset(available):
            sourceable.append(atom)
    return sourceable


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


def _node_condition_atoms(node: StrategyNode) -> list[BoolExpr]:
    atoms: list[BoolExpr] = []
    for expr in (node.conditions, node.preexisting_conditions):
        if expr is not None:
            atoms.extend(decompose_condition(expr))
    return atoms


def _condition_can_apply_after_node_merge(
    nodes: list[StrategyNode],
    condition: BoolExpr,
) -> bool:
    if not is_scalar_condition(condition):
        return False
    if any(
        arg
        for atom in decompose_condition(condition)
        for group in atom.existence_arguments
        for arg in group
    ):
        return False
    available = {c.canonical_address for node in nodes for c in node.usable_outputs}
    return condition_required_addresses(condition).issubset(available)


def _condition_atoms_applied_by_candidates(
    candidates: list[SourceNodeCandidate],
) -> list[BoolExpr]:
    return [a for c in candidates for a in _node_condition_atoms(c.node)]


def _candidates_route_conditions(
    candidates: list[SourceNodeCandidate],
    conditions: BuildWhereClause,
) -> bool:
    pushed = _condition_atoms_applied_by_candidates(candidates)
    remaining = combine_condition_atoms(
        [
            atom
            for atom in decompose_condition(conditions.conditional)
            if atom not in pushed
        ]
    )
    return remaining is None or _condition_can_apply_after_node_merge(
        [c.node for c in candidates], remaining
    )


def _candidate_satisfies_request(
    candidate: SourceNodeCandidate,
    requested: list[BuildConcept],
    conditions: BuildWhereClause | None,
) -> bool:
    if not conditions or candidate.node.preexisting_conditions is None:
        return False
    if not condition_implies(
        candidate.node.preexisting_conditions, conditions.conditional
    ):
        return False
    requested_addresses = {c.canonical_address for c in requested}
    output_addresses = {c.canonical_address for c in candidate.node.usable_outputs}
    partial_addresses = {c.canonical_address for c in candidate.node.partial_concepts}
    return requested_addresses.issubset(output_addresses - partial_addresses)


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


def _lone_scan(node: StrategyNode) -> SelectNode | None:
    """The datasource scan under a chain of sole-parent wrappers (a
    force-grouped scan), or None when the node is not one scan."""
    while not isinstance(node, SelectNode):
        if len(node.parents) != 1:
            return None
        node = node.parents[0]
    return node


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
    return MergeNode(
        output_concepts=abstract_props,
        input_concepts=abstract_props,
        environment=environment,
        depth=depth,
        parents=abstract_nodes,
        preexisting_conditions=None,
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
