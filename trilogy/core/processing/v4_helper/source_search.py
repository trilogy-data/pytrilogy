"""Source search's entry: the searched network, its verdict and the direct and
coalescing-axis sources."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing import plan_trace
from trilogy.core.processing.join_key_groups import (
    coalescing_axis_group,
    is_join_key_group,
)
from trilogy.core.processing.model_ambiguity import validate_relation_paths
from trilogy.core.processing.node_generators.common import (
    inject_authored_join_key_terminals,
)
from trilogy.core.processing.node_generators.presence_probe import (
    gen_coalescing_axis_node,
)
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    datasource_regroups,
)
from trilogy.core.processing.nodes import SelectNode, StrategyNode
from trilogy.core.processing.utility import walk_lineage
from trilogy.core.processing.v4_helper.condition_injection import condition_row_args
from trilogy.core.processing.v4_helper.constants import ROW_SHAPE_BARRIER_DERIVATIONS
from trilogy.core.processing.v4_helper.history import V4History
from trilogy.core.processing.v4_helper.network_build import build_source_network
from trilogy.core.processing.v4_helper.network_inputs import terminal_addresses
from trilogy.core.processing.v4_helper.network_model import SearchResult, SourceNetwork
from trilogy.core.processing.v4_helper.network_search import search_sources
from trilogy.core.processing.v4_helper.source_request import (
    SourceRequest,
    _arms,
    _chosen_source_concepts,
    _requested_concepts,
)
from trilogy.utility import UniqueList, unique


def _no_join_axis(request: SourceRequest) -> bool:
    """Every requested concept is single-row: a grand-total aggregate, a `<*>`
    watermark. The search drops such concepts from its terminals (they join by
    cross product, never by a key), so it has nothing to connect and declines
    without judging anything. The read is a cross product of scalar scans by
    definition, which `_direct_source` renders."""
    return not terminal_addresses(_requested_concepts(request))


def _search_node(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    depth: int,
    history: V4History,
    conditions: BuildWhereClause | None = None,
) -> StrategyNode | None:
    """A full discovery for `mandatory_list`, as a source's parent."""
    # Imported lazily: `concept_strategies_v4` imports this module's package.
    from trilogy.core.processing.concept_strategies_v4 import search_concepts

    return search_concepts(
        mandatory_list=mandatory_list,
        history=history,
        environment=environment,
        depth=depth,
        g=g,
        conditions=[conditions] if conditions else [],
    ).strategy_node


def _single_source_covers(
    requested: set[str], datasources: Sequence[BuildDatasource]
) -> bool:
    """Some datasource binds every requested address by itself, COMPLETELY.

    Completeness is the whole condition: a `partial`/`complete where` source
    covering the request is one arm of an answer, not the answer, and the grain
    keys are what carry the other arms in. A partial binding of a single column
    is the same story at column scope.
    """
    for datasource in datasources:
        if datasource.non_partial_for is not None:
            continue
        if requested & {c.address for c in datasource.partial_concepts}:
            continue
        if requested <= {c.address for c in datasource.output_concepts}:
            return True
    return False


def _concepts_with_grain_keys(
    concepts: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> UniqueList[BuildConcept]:
    expanded: list[BuildConcept] = []
    requested_addresses = {concept.address for concept in concepts}
    # A grain key is expanded so the request can REACH a concept living on
    # another source: the key is the join spine. When one datasource already
    # binds every requested address the cover joins nothing, so no spine is
    # needed and demanding the key only forces in a bridge chain whose columns
    # nothing reads. Whenever a join IS in play the key stays a terminal:
    # dropping it there does not degrade to a connector, it re-picks the
    # source and pairs on properties instead.
    keys_are_affordances = _single_source_covers(requested_addresses, datasources)
    # A requested aggregate pins the population at its own grain: its axis
    # members join BY THEMSELVES, so their authored host-row keys are not
    # requirements of the request. Expanding them would demand the finer key
    # and force the raw table into a cover that a materialized rollup source
    # answers alone.
    aggregate_axes: set[str] = set()
    for concept in concepts:
        if concept.derivation == Derivation.AGGREGATE:
            aggregate_axes.update(concept.grain.components)
    # a scalar axis (`plant_year::int`) is read off the columns it computes
    # from, at the axis grain too, under any spelling of them
    axis_values = {
        c.canonical_address
        for c in walk_lineage(
            [
                environment.concepts[a]
                for a in aggregate_axes
                if a in environment.concepts
            ],
            descend=lambda c: c.derivation == Derivation.BASIC,
        )
    }
    for concept in concepts:
        expanded.append(concept)
        # A merged attribute (`union`/`subset join`, `merge`) canonical inherits
        # the SURVIVING arm's grain, but the value spans every arm: expanding
        # that grain would drag the surviving arm's row key into an arm-scoped
        # request and force the other arm into its cover (a second assembly
        # axis where the final merge already pairs the arms).
        if is_join_key_group(concept.address, environment):
            continue
        if (
            concept.address in aggregate_axes
            or concept.canonical_address in axis_values
        ):
            continue
        all_rows = concept.address == ALL_ROWS_ADDRESS
        for address in concept.grain.components:
            if address not in environment.concepts:
                continue
            # the all-rows marker's grain is the select's: only its scanned
            # columns are keys, not the ones it computes
            # (`Filters.all_rows_marker_is_no_key`)
            if all_rows and environment.concepts[address].derivation != Derivation.ROOT:
                continue
            if keys_are_affordances and address not in requested_addresses:
                continue
            expanded.append(environment.concepts[address])
    return unique(expanded, "address")


def _direct_source(
    request: SourceRequest, accept_partial: bool, source: str | None = None
) -> StrategyNode | None:
    """Render a single-scan answer, reading `source` (the search's pick) when
    given and it renders: the select's own scoring would otherwise re-choose
    among the scans and may prefer a finer partition to the summary."""
    node = None
    if source is not None and source in request.graph.datasources:
        node = _select(
            request, accept_partial, _scan_graph(request.graph, source), source
        )
    if node is None:
        node = _select(request, accept_partial, request.graph, None)
    outputs = _requested_concepts(request)
    if node is None or {c.address for c in outputs} == {
        c.address for c in request.outputs
    }:
        return node
    return SelectNode(
        output_concepts=request.outputs,
        input_concepts=node.output_concepts,
        environment=request.environment,
        parents=[node],
    )


def _select(
    request: SourceRequest,
    accept_partial: bool,
    graph: ReferenceGraph,
    source: str | None,
) -> StrategyNode | None:
    return request.history.gen_select_node(
        _requested_concepts(request),
        request.environment,
        graph,
        request.depth,
        fail_if_not_found=False,
        conditions=request.conditions,
        accept_partial=accept_partial,
        outputs=request.outputs if request.conditions else None,
        source=source,
    )


def _scan_graph(graph: ReferenceGraph, source: str) -> ReferenceGraph:
    scoped = graph.copy()
    scoped.remove_reference_nodes([n for n in graph.datasources if n != source])
    return scoped


def _condition_arg_lineage_roots(request: SourceRequest) -> list[BuildConcept]:
    """ROOT lineage sources of any *derived* condition row-arg.

    A derived WHERE arg is not itself a terminal, so without its sourceable
    root in the search the datasource that supplies it is scanned only for
    join keys and the rendered WHERE references an unscanned column
    (INVALID_REFERENCE). Pull those roots into the bridge search explicitly.

    A row-shape-barrier arg (RECURSIVE/AGGREGATE/WINDOW/...) is deliberately
    NOT inlined this way: pulling its roots lets the renderer recompute it from
    lineage (a RECURSIVE collapses to a single-step CASE), giving wrong rows.
    Such an arg must be sourced through its own node and joined, which is left
    to `gen_root`'s `_resolve_root_condition_sources` fallback; the bridge
    triggers it by failing to source the arg here.

    An arg some datasource stores completely is read as itself: its roots
    would demand the finer rows it was derived from and fan a summary out."""
    roots: list[BuildConcept] = []
    datasources = request.graph.scope.datasources
    for concept in condition_row_args(request.conditions):
        if concept.lineage is None:
            continue
        if _single_source_covers({concept.address}, datasources):
            continue
        if concept.derivation in ROW_SHAPE_BARRIER_DERIVATIONS:
            continue
        roots.extend(
            source for source in concept.sources if source.derivation == Derivation.ROOT
        )
    return roots


def _search_concepts_for_bridge(request: SourceRequest) -> list[BuildConcept]:
    concepts = _concepts_with_grain_keys(
        inject_authored_join_key_terminals(
            unique(
                _requested_concepts(request) + _condition_arg_lineage_roots(request),
                "address",
            ),
            request.environment,
        ),
        request.environment,
        request.graph.scope.datasources,
    )
    # Static model-path validation, BEFORE any source search: an ambiguous
    # relation is a model/request defect the search must never arbitrate.
    validate_relation_paths(request.environment, concepts)
    return concepts


def scan_regroups(request: SourceRequest) -> bool:
    """Whether the scan this request plans groups its rows: a source the
    search picks is finer than what it is read for, the columns it provides
    and the keys it joins on (`datasource_regroups`). Read off the search
    alone, so it is known before any node is built."""
    concepts = _search_concepts_for_bridge(request)
    network = build_source_network(
        concepts,
        request.environment,
        request.graph,
        request.conditions,
        request.deferred_conditions,
        request.arm_local,
    )
    solution = _memoized_search(network, request.history).solution
    if solution is None:
        return False
    named: dict[str, list[BuildConcept]] = defaultdict(list)
    for concept in concepts:
        named[network.equivalence.get(concept.address, concept.address)].append(concept)
    for node in solution.sources:
        datasource = network.candidates[node].datasource
        read = set(solution.assignments.get(node, ())).union(
            *(keys for pair, keys in solution.join_keys.items() if node in pair)
        )
        # a class is read as the request names it, as the scan is built;
        # else as the column the source binds for its representative
        read_concepts = [
            concept
            for a in sorted(read)
            for concept in named.get(a)
            or _chosen_source_concepts(request.environment, network, [node], a)
        ]
        if datasource is None:
            continue
        if any(
            datasource_regroups(arm, read_concepts, request.environment)
            for arm in _arms(datasource)
        ):
            return True
    return False


def _memoized_search(network: SourceNetwork, history: V4History) -> SearchResult:
    """The search, memoized for this build request on the network's structural
    signature. The ROOT planner re-asks the same question several times per
    query (the same terminals reached through the condition retry, the
    partial-completion sub-call and the single-scan re-ask), and the search is
    the dominant cost of v4 generation. Nothing build-scoped is stored: the key
    is addresses and node names, the value node names and integers."""
    key = network.signature()
    cached = history.search_cache.get(key)
    if cached is None:
        cached = search_sources(network)
        history.search_cache[key] = cached
    return cached


def _verdict_key(
    request: SourceRequest, concepts: list[BuildConcept], defer_single_scan: bool
) -> tuple[str, str, bool, tuple[str, ...], bool]:
    return (
        "-".join(sorted(c.address for c in concepts)),
        f"{request.conditions}|{request.deferred_conditions}",
        defer_single_scan,
        # the promoted `~` keys change which scans bind fully
        tuple(sorted(request.environment.span_scope.declined)),
        request.arm_local,
    )


def _plan_coalescing_axis(request: SourceRequest) -> StrategyNode | None:
    """Bare projection of a coalescing (`full`/`union`) axis: the unified axis
    is the union of member domains, so no single member's scan may satisfy it;
    assemble the mandatory coalesce of every member side.

    Deliberately narrow: fires only when EVERY requested concept (outputs and
    filter columns alike) is a key of one coalescing group. A request carrying
    any other column is querying a side or already forces the member scans
    into the bridge, where probe pinning and partial-driven join typing
    assemble the axis population natively."""
    env = request.environment
    requested = _requested_concepts(request)
    canonicals: set[str] = set()
    allowed: set[str] = set()
    for concept in requested:
        found = coalescing_axis_group(concept.address, env)
        if found is None:
            return None
        canonical, group = found
        canonicals.add(canonical)
        allowed |= {canonical, *group}
    if len(canonicals) != 1 or any(c.address not in allowed for c in requested):
        return None
    key_concept = env.concepts.get(next(iter(canonicals)))
    if key_concept is None:
        return None
    axis = gen_coalescing_axis_node(
        key_concept,
        env,
        request.depth + 1,
        g=request.graph,
        source_concepts=_search_node,
        history=request.history,
    )
    if axis is None or request.conditions is None:
        return axis
    return SelectNode(
        output_concepts=list(axis.output_concepts),
        input_concepts=list(axis.output_concepts),
        environment=env,
        parents=[axis],
        conditions=request.conditions.conditional,
    )


@plan_trace.off_clock
def _trace_search(network: SourceNetwork, result: SearchResult) -> None:
    solution = result.solution
    plan_trace.record(
        f"network search: {', '.join(network.terminals)}",
        plan_trace.SearchStep(
            terminals=list(network.terminals),
            candidates={
                name: plan_trace.CandidateTrace(
                    datasource=(
                        c.datasource.identifier
                        if isinstance(c.datasource, BuildDatasource)
                        else None
                    ),
                    condition=c.condition.value,
                    is_union=c.is_union,
                    grain=sorted(c.grain),
                    bindings={
                        address: plan_trace.BindingTrace(
                            strength=b.strength.value,
                            stored=b.stored,
                            injected=b.injected,
                        )
                        for address, b in sorted(c.bindings.items())
                    },
                )
                for name, c in sorted(network.candidates.items())
            },
            solution=(
                plan_trace.SolutionTrace(
                    sources=list(solution.sources),
                    assignments={
                        k: sorted(v) for k, v in sorted(solution.assignments.items())
                    },
                    join_keys={
                        f"{left} ~ {right}": sorted(keys)
                        for (left, right), keys in sorted(solution.join_keys.items())
                    },
                    partial_terminals=sorted(solution.partial_terminals),
                    completions=sorted(solution.completions),
                    connectors=sorted(solution.connectors),
                    cost=plan_trace.jsonable(solution.cost),
                )
                if solution is not None
                else None
            ),
            unreachable=sorted(result.unreachable),
            split=sorted(result.split),
            limit=result.limit.value if result.limit else None,
        ),
    )
