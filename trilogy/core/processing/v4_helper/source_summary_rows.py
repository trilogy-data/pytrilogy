"""Summary rows a joined or relation rollup re-sums."""

from __future__ import annotations

from dataclasses import dataclass

from trilogy.core.enums import Derivation, Granularity, JoinType
from trilogy.core.graph_models import (
    ReferenceGraph,
    concept_to_node,
    datasource_to_node,
)
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure
from trilogy.core.processing.aggregate_rollup import (
    _datasource_has_matching_rollup_aggregate,
    _is_rollable_aggregate,
    at_own_grain,
    holds_every_kept_row,
)
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.nodes import GroupNode, MergeNode, StrategyNode
from trilogy.core.processing.relation_rollup import (
    names_each_once,
    relation_rollup_concepts,
    relation_targets,
)
from trilogy.core.processing.v4_helper.condition_injection import condition_row_args
from trilogy.core.processing.v4_helper.constants import ROW_SHAPE_BARRIER_DERIVATIONS
from trilogy.core.processing.v4_helper.models import pairing_keys
from trilogy.core.processing.v4_helper.network_inputs import rollup_concepts_by_node
from trilogy.core.processing.v4_helper.network_nulls import absorbs_null
from trilogy.core.processing.v4_helper.projection import default_reads
from trilogy.core.processing.v4_helper.source_request import (
    SourceRequest,
    _scan,
    _usable_outputs,
)
from trilogy.core.processing.v4_helper.source_search import _search_node
from trilogy.utility import unique


def _inject_rollup_edges(
    graph: ReferenceGraph,
    concepts: list[BuildConcept],
    request: SourceRequest,
    chosen: set[str],
) -> set[str]:
    """A rollup binding (`network_inputs.rollup_concepts_by_node`) has no edge
    in the reference graph, which relates a summary only to the metric at its
    declared grain. Draw the request-grain edge on the bridge's private graph
    so the emitter's neighbor walk attaches the aggregate to the chosen scan.
    Returns the concept nodes drawn: they spell the aggregate's grain-pinned
    canonical, not the terminal address the pruning below keeps by."""
    rollups = rollup_concepts_by_node(
        concepts,
        request.environment,
        graph,
        request.conditions,
        request.deferred_conditions,
    )
    edges: list[tuple[str, str]] = []
    drawn: set[str] = set()
    for node in sorted(chosen & set(rollups)):
        for concept in rollups[node]:
            concept_node = concept_to_node(concept)
            graph.concepts[concept_node] = concept
            edges.append((node, concept_node))
            edges.append((concept_node, node))
            drawn.add(concept_node)
    graph.add_edges_from(edges)
    return drawn


@dataclass(frozen=True)
class _SummaryRowArgs:
    """The row-level columns a joined filter rollup reads at the summary's
    grain, and which of them the summary neither binds nor computes."""

    row_args: list[BuildConcept]
    joined: list[BuildConcept]
    joined_addresses: set[str]


def _summary_row_args(
    request: SourceRequest, ds: BuildDatasource, grain: set[str]
) -> _SummaryRowArgs:
    environment = request.environment
    outputs = request.outputs
    bound = {c.canonical_address for c in ds.output_concepts}
    row_args = unique(
        [
            c
            for c in condition_row_args(request.conditions)
            + [r for o in outputs for r in _filtered_condition_args(o)]
            + [o for o in outputs if not o.is_aggregate]
            if c.granularity != Granularity.SINGLE_ROW
        ],
        "address",
    )
    # a gate grouped by a dimension's column (`sum(x) by tree_form`) joins
    # back on that column, so the column is joined onto the rows first
    gate_dims = [
        environment.concepts[a]
        for c in row_args
        if c.is_aggregate
        for a in sorted(c.grain.components)
        if a not in grain and a in environment.concepts
    ]
    row_args = unique(row_args + gate_dims, "address")
    computed = {
        c.address: roots
        for c in row_args
        if c.canonical_address not in bound
        and (roots := _scan_computable_roots(c, bound) or default_reads(c, environment))
    }
    row_args = unique(
        row_args + [r for roots in computed.values() for r in roots], "address"
    )
    joined = [
        c
        for c in row_args
        if c.canonical_address not in bound and c.address not in computed
    ]
    return _SummaryRowArgs(
        row_args, joined, {c.address for c in joined} | set(computed)
    )


def _summary_row_scan(
    request: SourceRequest,
    ds: BuildDatasource,
    grain: set[str],
    args: _SummaryRowArgs,
) -> StrategyNode:
    grain_keys = [request.environment.concepts[a] for a in sorted(grain)]
    return _scan(
        request,
        datasource_to_node(ds),
        unique(
            [c for c in request.outputs if c.address not in args.joined_addresses]
            + grain_keys
            + [c for c in args.row_args if c.address not in args.joined_addresses],
            "address",
        ),
    )


def _scan_computable_roots(
    concept: BuildConcept, bound: set[str]
) -> list[BuildConcept]:
    """The summary columns a row-wise derived arg (`country` off `city`) is
    computed from on the summary's own rows, when the summary binds them all;
    else nothing, and the arg is joined like any column the summary lacks."""
    if concept.derivation != Derivation.BASIC or any(
        s.derivation in ROW_SHAPE_BARRIER_DERIVATIONS for s in concept.sources
    ):
        return []
    roots = [s for s in concept.sources if s.derivation == Derivation.ROOT]
    if not roots or any(r.canonical_address not in bound for r in roots):
        return []
    return roots


def _join_keys(concept: BuildConcept, grain: set[str]) -> frozenset[str]:
    """What a joined column pairs with the summary rows on: a gate on its
    whole grain, a dimension's column on the summary keys it hangs off."""
    if concept.is_aggregate:
        return frozenset(concept.grain.components)
    return frozenset(
        key
        for key in set(concept.keys or ()) | set(concept.grain.components)
        if key in grain
    )


def _merged(
    hub: StrategyNode,
    spokes: list[tuple[StrategyNode, frozenset[str]]],
    environment: BuildEnvironment,
    depth: int,
) -> StrategyNode:
    """`hub` joined to each spoke on that spoke's keys."""
    return _star_merge(hub, spokes, environment, depth) if spokes else hub


def _star_merge(
    hub: StrategyNode,
    spokes: list[tuple[StrategyNode, frozenset[str]]],
    environment: BuildEnvironment,
    depth: int,
    conditions: BoolExpr | None = None,
    force_join_type: JoinType | None = None,
) -> MergeNode:
    """Every column of `hub` and its spokes, each joined on its own keys."""
    parents = [hub, *(spoke for spoke, _ in spokes)]
    rows = _usable_outputs(parents)
    return MergeNode(
        input_concepts=rows,
        output_concepts=rows,
        environment=environment,
        parents=parents,
        depth=depth,
        force_join_type=force_join_type,
        conditions=conditions,
        planned_pairs=PlannedPairs.star(hub, spokes),
    )


def _resummed(
    rows: StrategyNode,
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
    depth: int,
) -> GroupNode:
    """`rows` summed to `outputs`, every aggregate among them re-aggregated."""
    return GroupNode(
        input_concepts=rows.output_concepts,
        output_concepts=outputs,
        environment=environment,
        parents=[rows],
        depth=depth,
        force_group=True,
        rollup_concepts=[c for c in outputs if c.is_aggregate],
    )


def _relation_rollup_source(
    request: SourceRequest,
) -> tuple[BuildDatasource, dict[str, frozenset[str]]] | None:
    """The summary whose key relates to a target through a list, rolling up
    every requested aggregate (`Cover.keyed_relation_count`) under a WHERE on
    its key. None when a datasource binds a related target itself: the
    search reads that one."""
    outputs = request.outputs
    aggregates = [c for c in outputs if c.is_aggregate]
    if not aggregates or not all(_is_rollable_aggregate(c) for c in aggregates):
        return None
    environment = request.environment
    target_grain = BuildGrain.from_concepts(outputs, environment=environment)
    if any(
        not c.is_aggregate and c.address not in target_grain.components for c in outputs
    ) or not all(
        at_own_grain(c, target_grain, environment.concepts) for c in aggregates
    ):
        return None
    datasources = request.graph.scope.datasources
    matches: list[tuple[BuildDatasource, dict[str, frozenset[str]]]] = []
    # a union member is no standalone scan in the graph
    scans = [
        ds
        for ds in request.graph.datasources.values()
        if isinstance(ds, BuildDatasource)
    ]
    for ds in scans:
        if not holds_every_kept_row(ds, request.conditions):
            continue
        relations = relation_targets(ds, target_grain, environment)
        if not relations:
            continue
        rolled = {
            c.address
            for c in relation_rollup_concepts(
                ds,
                aggregates,
                environment,
                datasources,
                target_grain,
                request.conditions,
            )
        }
        if all(c.address in rolled for c in aggregates):
            matches.append((ds, relations))
    if not matches:
        return None
    related = {environment.concepts[a].canonical_address for _, r in matches for a in r}
    if any(
        related & {c.canonical_address for c in ds.output_concepts}
        and any(_datasource_has_matching_rollup_aggregate(ds, a) for a in aggregates)
        for ds in datasources
    ):
        return None
    matches.sort(key=lambda m: (len(m[0].grain.components), m[0].name))
    return matches[0]


def _relation_pairs(
    request: SourceRequest, targets: list[BuildConcept], keys: list[BuildConcept]
) -> StrategyNode | None:
    """DISTINCT `(keys, targets)`: a list repeating an element names it once
    (`Cover.repeated_element_counts_once`). Pairs of a list declared
    `::unique` are distinct as listed (`Cover.unique_list_pairs_are_distinct`)."""
    columns = unique(keys + targets, "address")
    pairs = _search_node(
        columns, request.environment, request.graph, request.depth + 1, request.history
    )
    if pairs is None or all(names_each_once(t, request.environment) for t in targets):
        return pairs
    return GroupNode(
        input_concepts=columns,
        output_concepts=columns,
        environment=request.environment,
        parents=[pairs],
        depth=request.depth,
        force_group=True,
    )


def _filtered_condition_args(concept: BuildConcept) -> list[BuildConcept]:
    filtered = concept.filtered_rollup
    return [] if filtered is None else list(filtered[1].row_arguments)


def _filters_a_partial_derivation(request: SourceRequest, node: StrategyNode) -> bool:
    """The WHERE reads a NULL-absorbing derivation `node` computed over a
    partial scan's rows alone: on a row that scan lacks it is NULL, not its
    value there (`coalesce(ret, 0)` is 0), so a filter above the join tests
    the wrong one."""
    assert request.conditions is not None
    args = {
        c.address for c in condition_row_args(request.conditions) if absorbs_null(c)
    }
    return any(c.address in args for c in node.partial_concepts)


def filters_above_a_resum(
    conditions: BuildWhereClause, node: StrategyNode, environment: BuildEnvironment
) -> bool:
    """The WHERE reads a column that splits the groups `node` already re-summed
    a summary's partials to (`city = 'B'` over counts summed by species):
    filtered above, each kept group still counts the rows the WHERE rejects
    (`Rollup.filter_above_resum_keeps_rejected`)."""
    # a gate splits groups by its own grain; a one-row value splits none
    args = frozenset(
        address
        for c in condition_row_args(conditions)
        if c.granularity != Granularity.SINGLE_ROW
        for address in (
            pairing_keys(c.grain.components) if c.is_aggregate else (c.address,)
        )
    )
    stack = [node]
    while stack:
        current = stack.pop()
        stack.extend(current.parents)
        if not isinstance(current, GroupNode) and not current.force_group:
            continue
        resolved = current.resolve()
        if resolved.rollup_concepts and not args <= strict_fd_closure(
            environment, frozenset(resolved.grain.components)
        ):
            return True
    return False
