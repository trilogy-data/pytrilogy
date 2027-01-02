"""Merging a cover's components, and the components a cross product joins."""

from __future__ import annotations

from collections import defaultdict

from trilogy.core.constants import parent_axis_keys
from trilogy.core.graph_models import ReferenceGraph, is_concept_node, node_address
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    _is_rollable_aggregate,
    at_own_grain,
    merge_rollup_concepts,
)
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.nodes import GroupNode, MergeNode, SelectNode, StrategyNode
from trilogy.core.processing.v4_helper.condition_injection import condition_row_args
from trilogy.core.processing.v4_helper.network_model import (
    SourceNetwork,
    SourceSolution,
    find,
    union,
)
from trilogy.core.processing.v4_helper.projection import (
    concept_satisfiable,
    inline_scalar,
)
from trilogy.core.processing.v4_helper.source_request import (
    SourceRequest,
    _conditional,
    _usable_outputs,
)


def _solution_join_keys(
    network: SourceNetwork, solution: SourceSolution
) -> dict[frozenset[str], frozenset[str]]:
    """The search's joins, pair by pair, with each class label spelled as
    every address the class holds: the merge matches its columns by
    address."""
    members: dict[str, set[str]] = defaultdict(set)
    for address, label in network.equivalence.items():
        members[label].add(address)
    return {
        frozenset(pair): frozenset(
            address for key in keys for address in members.get(key, set()) | {key}
        )
        for pair, keys in solution.join_keys.items()
    }


def _graph_neighbors(graph: ReferenceGraph, node: str) -> set[str]:
    return set(graph.predecessors(node)) | set(graph.successors(node))


def _summary_partials(
    parents: list[StrategyNode], targets: list[BuildConcept]
) -> list[BuildConcept]:
    """Rollable aggregates a parent scans off a summary finer than their own
    grain. A merge that keeps the summary's keys (a join handle a later group
    needs) cannot sum them yet; it carries them as partials, so the group that
    drops those keys re-sums them instead of deduplicating them."""
    scanned = {
        concept.address: parent.datasource
        for parent in parents
        if isinstance(parent, SelectNode) and parent.datasource is not None
        for concept in parent.output_concepts
    }
    return [
        concept
        for concept in targets
        if concept.is_aggregate
        and _is_rollable_aggregate(concept)
        and (ds := scanned.get(concept.address)) is not None
        and not at_own_grain(concept, ds.grain)
    ]


def _summary_partial_hosts(
    parents: list[StrategyNode], partials: list[BuildConcept]
) -> list[StrategyNode]:
    addresses = {c.address for c in partials}
    return [
        parent
        for parent in parents
        if addresses & {c.address for c in parent.output_concepts}
    ]


def _group_fanning_parents(
    request: SourceRequest,
    parents: list[StrategyNode],
    partials: list[BuildConcept],
    needed: set[str],
) -> list[StrategyNode] | None:
    """A parent finer than the summary carrying `partials` repeats each summary
    row once per row of its own, and the re-sum then counts those repeats.
    When it supplies nothing the request needs beyond the columns it shares
    with the summary, it only restricts the summary's rows: group it to those
    columns so the join pairs one row per summary row. When it does, the
    summary cannot answer: None."""
    hosts = _summary_partial_hosts(parents, partials)
    if len(hosts) != 1:
        return parents
    host = hosts[0]
    host_addresses = {c.address for c in host.output_concepts}
    regrouped: list[StrategyNode] = []
    for parent in parents:
        grain = parent.grain.components if parent.grain is not None else set()
        shared = [c for c in parent.output_concepts if c.address in host_addresses]
        own = {c.address for c in parent.output_concepts} - host_addresses
        if parent is host or not grain or grain <= host_addresses or not shared:
            regrouped.append(parent)
            continue
        if own & needed:
            # it supplies a column at its own finer grain, so the summary rows
            # repeat per row of it and no regroup can undo that
            return None

        regrouped.append(
            GroupNode(
                output_concepts=shared,
                input_concepts=parent.output_concepts,
                environment=request.environment,
                parents=[parent],
                depth=request.depth,
                force_group=True,
            )
        )
    return regrouped


def _merge_component_sources(
    request: SourceRequest,
    parents: list[StrategyNode],
    output_concepts: list[BuildConcept] | None = None,
    preserve_parents: bool = False,
    joined_rollup: bool = False,
    planned: PlannedPairs | None = None,
) -> StrategyNode | None:
    if not parents:
        return None
    outputs = output_concepts or request.outputs
    inputs = _usable_outputs(parents)
    if len(parents) == 1:
        parent = parents[0]
        if request.conditions is None and {
            c.address for c in parent.output_concepts
        } == {c.address for c in outputs}:
            return parent
        return SelectNode(
            output_concepts=outputs,
            input_concepts=inputs,
            environment=request.environment,
            parents=[parent],
            conditions=_conditional(request),
        )
    # A summary read below the target grain (a rollup binding) is summed at
    # the merge, where the dimension supplying the coarser key has been joined.
    # Judged on the request's own outputs: the join spine the bridge carried
    # in is what the regroup sums away, so it leaves the outputs too, and the
    # condition this merge applies filters before the GROUP BY, so its columns
    # are no group keys.
    requested = {concept.address for concept in request.outputs}
    targets = [concept for concept in outputs if concept.address in requested]
    rollup = (
        _joined_rollup_concepts(targets)
        if joined_rollup
        else merge_rollup_concepts(
            (
                (parent.grain, frozenset(c.address for c in parent.output_concepts))
                for parent in parents
            ),
            targets,
            request.environment.concepts,
        )
    )
    if joined_rollup and not rollup:
        return None
    if rollup:
        outputs = targets
    partials = [] if rollup else _summary_partials(parents, targets)
    if partials:
        needed = requested | {c.address for c in condition_row_args(request.conditions)}
        grouped = _group_fanning_parents(request, parents, partials, needed)
        if grouped is None:
            return None
        if planned is not None:
            planned = planned.rebound(
                {id(old): id(new) for old, new in zip(parents, grouped)}
            )
        parents = grouped
        inputs = _usable_outputs(parents)
        held = {c.address for c in inputs}
        outputs = [
            c
            for c in outputs
            if c.address in held or (inline_scalar(c) and concept_satisfiable(c, held))
        ]
    return MergeNode(
        input_concepts=inputs,
        output_concepts=outputs,
        environment=request.environment,
        parents=parents,
        depth=request.depth,
        conditions=_conditional(request),
        force_group=True if rollup else None,
        rollup_concepts=rollup or partials or None,
        preserve_parents=preserve_parents,
        planned_pairs=planned,
    )


def _joined_rollup_concepts(targets: list[BuildConcept]) -> list[BuildConcept]:
    """Every aggregate of a merge over a joined scan's raw rows, re-aggregated
    there; none when one cannot be (a distinct count)."""
    aggregates = [c for c in targets if c.is_aggregate]
    if not all(_is_rollable_aggregate(c) for c in aggregates):
        return []
    return aggregates


def _terminal_components(network: SourceNetwork) -> list[set[str]]:
    """Terminals grouped by join-connectivity of the candidates binding them.
    Empty when some terminal has no binder at all."""
    parent: dict[str, str] = {node: node for node in network.candidates}
    nodes = sorted(network.candidates)
    for index, left in enumerate(nodes):
        for right in nodes[index + 1 :]:
            if network.join_keys(left, right):
                union(parent, left, right)
    for address in network.terminals:
        binders = network.binders(address)
        for other in binders[1:]:
            union(parent, binders[0], other)
    groups: dict[str, set[str]] = {}
    for address in network.terminals:
        binders = network.binders(address)
        if not binders:
            return []
        groups.setdefault(find(parent, binders[0]), set()).add(address)
    return [groups[key] for key in sorted(groups)]


def _lineage_connected(graph: ReferenceGraph, outputs: list[BuildConcept]) -> bool:
    """Every output is reachable from every other in the reference graph,
    lineage edges included. This is the criterion for assembling a
    join-disconnected request: components may be crossed exactly when a
    derivation's lineage relates them (`overall <- sum(samt) + sum(wamt)`);
    when nothing does, the disconnect must stay a loud error."""
    targets: list[set[str]] = []
    for concept in outputs:
        matches = {
            node
            for node in graph.nodes
            if is_concept_node(node) and node_address(node) in concept.spellings
        }
        if not matches:
            return False
        targets.append(matches)
    frontier = list(targets[0])
    seen = set(frontier)
    while frontier:
        current = frontier.pop()
        for neighbor in _graph_neighbors(graph, current):
            if neighbor not in seen:
                seen.add(neighbor)
                frontier.append(neighbor)
    return all(matches & seen for matches in targets)


def _elements_of(
    addresses: frozenset[str], closure: frozenset[str], environment: BuildEnvironment
) -> bool:
    """Some address is an unnest element of `closure`'s rows: keyed by a
    position beside a parent axis the closure holds, so the two are related by
    that axis even though the axis alone does not determine the element."""
    for address in addresses:
        concept = environment.concepts.get(address)
        keys = set(concept.keys or ()) if concept is not None else set()
        axis = parent_axis_keys(keys)
        if axis != keys and axis and axis <= closure:
            return True
    return False
