"""Concepts sourced through the pruned graph: subgraphs, candidates and the
scans built for them."""

from collections.abc import Sequence
from typing import NamedTuple

from trilogy.constants import logger
from trilogy.core.graph_models import ReferenceGraph, SearchCriteria
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.condition_utility import (
    combine_condition_atoms,
    condition_required_addresses,
    is_scalar_condition,
)
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    SourceNodeCandidate,
    create_select_node_candidate,
    finalize_select_node,
    subgraph_concepts,
)
from trilogy.core.processing.node_generators.select_helpers.source_scoring import (
    resolve_subgraphs,
)
from trilogy.core.processing.node_generators.select_pruned_graph import (
    LOGGER_PREFIX,
    create_pruned_concept_graph,
)
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.utility import padding
from trilogy.utility import UniqueList, unique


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
