"""Root datasource planning.

Turns the network search's chosen sources into StrategyNodes: scans each chosen
datasource, materializes derived connectors, completes partial bindings, and
merges the components. The search's verdict on a cover is final: no second
cover search runs behind it. What follows a decline is typed and narrow (the
lineage-related cross product, the unconditioned retry), never a re-search.
"""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field

from trilogy.constants import logger
from trilogy.core.constants import ALL_ROWS_ADDRESS, parent_axis_keys
from trilogy.core.enums import Derivation, Granularity, JoinType, Purpose
from trilogy.core.graph_models import (
    ReferenceGraph,
    concept_to_node,
    datasource_to_node,
    is_concept_node,
    is_datasource_node,
    node_address,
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
from trilogy.core.processing import plan_trace
from trilogy.core.processing.aggregate_rollup import (
    _datasource_has_matching_rollup_aggregate,
    _is_rollable_aggregate,
    at_own_grain,
    filter_finer_row_args,
    holds_every_kept_row,
    joinable_property,
    joined_condition_columns,
    merge_rollup_concepts,
    source_rollup_concepts,
)
from trilogy.core.processing.condition_utility import (
    and_optional,
    condition_implies,
    is_scalar_condition,
)
from trilogy.core.processing.functional_dependency import (
    strict_fd_closure,
)
from trilogy.core.processing.join_key_groups import (
    coalescing_axis_group,
    is_join_key_group,
    without_transits,
)
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.model_ambiguity import validate_relation_paths
from trilogy.core.processing.node_generators.common import (
    inject_authored_join_key_terminals,
)
from trilogy.core.processing.node_generators.presence_probe import (
    gen_coalescing_axis_node,
    is_presence_probe,
    member_binding_datasources,
    probe_member_address,
)
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    create_select_node,
    create_select_node_candidate,
    datasource_regroups,
    finalize_select_node,
    subgraph_concepts,
)
from trilogy.core.processing.node_generators.select_node import (
    validate_query_is_resolvable,
)
from trilogy.core.processing.nodes import (
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.nodes.base_node import region_reads
from trilogy.core.processing.nodes.select_node_v2 import row_chain
from trilogy.core.processing.relation_rollup import (
    names_each_once,
    relation_rollup_concepts,
    relation_targets,
)
from trilogy.core.processing.source_dominance import dominators
from trilogy.core.processing.utility import walk_lineage
from trilogy.core.processing.v4_helper.condition_injection import condition_row_args
from trilogy.core.processing.v4_helper.constants import ROW_SHAPE_BARRIER_DERIVATIONS
from trilogy.core.processing.v4_helper.history import V4History
from trilogy.core.processing.v4_helper.models import pairing_keys
from trilogy.core.processing.v4_helper.network_build import (
    absorbs_null,
    build_source_network,
    connector_join_keys,
    rollup_concepts_by_node,
    terminal_addresses,
)
from trilogy.core.processing.v4_helper.network_model import (
    CONNECTOR_NODE_PREFIX,
    SearchResult,
    SourceNetwork,
    SourceSolution,
    find,
    union,
)
from trilogy.core.processing.v4_helper.network_search import search_sources
from trilogy.core.processing.v4_helper.projection import inline_scalar, widen_projection
from trilogy.utility import UniqueList, unique


@dataclass(frozen=True)
class SourceRequest:
    outputs: list[BuildConcept]
    environment: BuildEnvironment
    graph: ReferenceGraph
    history: V4History
    conditions: BuildWhereClause | None = None
    depth: int = 0
    # This request's answer must bind every requested output FULLY. Set only
    # by the partial-completion sub-call: completing a partial output with
    # another partial read would complete nothing. Everywhere else the search
    # prices partiality per binding and no outer mode exists.
    require_full: bool = False
    # False inside a partial-completion sub-call, so completing a partial output
    # cannot re-enter `_complete_partial_requested` on itself (infinite loop when
    # the concept has no complete source).
    complete_partials: bool = True
    # The statement WHERE this request has deliberately dropped, because some
    # caller above will apply it instead. Never rendered here -- it is carried
    # only so LABELING can see it, and today only the rollup binding reads it:
    # a pre-aggregated summary is not a legal source for an aggregate that a
    # later step will filter to a subset of the rows it already summed.
    deferred_conditions: BuildWhereClause | None = None
    # A read at one coalescing arm's row grain may stay arm-local: the rows
    # are an aggregate's input, which its consumer reassembles, or a sibling
    # contributor brings every other arm (see `_axis_arm_pinned`).
    arm_local: bool = False
    # the built nodes the group reads: where one holds a span's rows
    # (`SpanScope.reads`), a re-scan of the holder's table reads it instead
    holders: Sequence[StrategyNode] = ()


@dataclass(frozen=True)
class NetworkDecision:
    """What the network search concluded for a request.

    `None` from `_network_source` means the search DECLINED: it found no
    solution, or found one the emitter cannot express. A decision with
    `bridge=None` is not a decline: the search succeeded and the answer is a
    single scan, which `_direct_source` renders. `_direct_source` runs its own
    graph-scored cover search, so it is ONLY ever handed a request the network
    already answered (or one with nothing to search, see `_no_join_axis`);
    behind a decline it could accept a cover the network judged disconnected."""

    bridge: BridgePlan | None
    # A single-scan answer came from a search (not `_no_join_axis`), and
    # whether that scan binds some terminal only partially.
    searched: bool = False
    partial_terminals: bool = False


@dataclass(frozen=True)
class BridgePlan:
    concepts: list[BuildConcept]
    graph: ReferenceGraph
    # Connector aliases the network search CHOSE as join hops. Address coverage
    # must not veto planning these: a merged key's surviving address is bound by
    # the dimension scan and its input keys by the fact scan, so every address
    # looks covered, yet the two scans share no column and only the connector's
    # subplan (e.g. a merged-unnest bridge) can relate them.
    connector_aliases: tuple[str, ...] = ()
    # The cover assembles a coalescing axis from every member arm: an arm whose
    # columns another arm also carries is still that axis's own domain.
    assembles_axis: bool = False
    # Scans answering `agg(x ? c)` off a stored `agg(x)` with `c` joined on:
    # read at their own grain, re-aggregated at the merge, after the join
    # (`ObligationKind.JOINED`).
    joined_scans: tuple[str, ...] = ()
    # The scans the search chose, and for two of them the addresses it joins
    # them on, every member of each class spelled out.
    scans: frozenset[str] = frozenset()
    join_keys: Mapping[frozenset[str], frozenset[str]] = field(default_factory=dict)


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


def _concept_node_grain_addresses(node: str) -> set[str]:
    marker = "@Grain<"
    if marker not in node:
        return set()
    grain = node.split(marker, maxsplit=1)[1].rsplit(">", maxsplit=1)[0]
    return {address for address in grain.split(",") if address}


def _requested_concepts(request: SourceRequest) -> UniqueList[BuildConcept]:
    return unique(
        request.outputs + condition_row_args(request.conditions),
        "address",
    )


def _usable_outputs(parents: Iterable[StrategyNode]) -> UniqueList[BuildConcept]:
    return unique([c for parent in parents for c in parent.usable_outputs], "address")


def _conditional(request: SourceRequest) -> BoolExpr | None:
    return request.conditions.conditional if request.conditions is not None else None


def _arms(datasource: BuildDatasource | BuildUnionDatasource) -> list[BuildDatasource]:
    if isinstance(datasource, BuildUnionDatasource):
        return datasource.children
    return [datasource]


def _condition_canonicals(conditions: BuildWhereClause) -> set[str]:
    return {
        c.canonical_address
        for c in conditions.row_arguments
        if c.granularity != Granularity.SINGLE_ROW
    }


def _grain_canonicals(grain: BuildGrain, environment: BuildEnvironment) -> set[str]:
    return {
        environment.concepts[c].canonical_address
        for c in grain.components
        if c in environment.concepts
    }


def _no_join_axis(request: SourceRequest) -> bool:
    """Every requested concept is single-row: a grand-total aggregate, a `<*>`
    watermark. The search drops such concepts from its terminals (they join by
    cross product, never by a key), so it has nothing to connect and declines
    without judging anything. The read is a cross product of scalar scans by
    definition, which `_direct_source` renders."""
    return not terminal_addresses(_requested_concepts(request))


def _deferred_conditions(request: SourceRequest) -> BuildWhereClause | None:
    """What a sub-request that drops `request.conditions` must still carry for
    labeling: the clause this request applies, and whatever it was already
    deferring. Dropping only the former would let a summary roll up rows a
    grandparent will filter."""
    if request.conditions is None:
        return request.deferred_conditions
    if request.deferred_conditions is None:
        return request.conditions
    return BuildWhereClause(
        conditional=and_optional(
            request.deferred_conditions.conditional, request.conditions.conditional
        )
    )


def _unconditioned(
    request: SourceRequest,
    outputs: list[BuildConcept],
    depth: int | None = None,
    require_full: bool = False,
    complete_partials: bool = True,
    arm_local: bool = False,
) -> SourceRequest:
    """A sub-request for `outputs` that drops `request.conditions` for its
    caller to apply, one level down unless `depth` says otherwise."""
    return SourceRequest(
        outputs=outputs,
        environment=request.environment,
        graph=request.graph,
        history=request.history,
        deferred_conditions=_deferred_conditions(request),
        depth=request.depth + 1 if depth is None else depth,
        require_full=require_full,
        complete_partials=complete_partials,
        arm_local=arm_local,
    )


def _scan(
    request: SourceRequest,
    node: str,
    concepts: list[BuildConcept],
    conditions: BuildWhereClause | None = None,
) -> StrategyNode:
    return create_select_node(
        node,
        concepts,
        g=request.graph,
        environment=request.environment,
        depth=request.depth + 1,
        conditions=conditions,
    )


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


def _direct_source(request: SourceRequest, accept_partial: bool) -> StrategyNode | None:
    outputs = _requested_concepts(request)
    node = request.history.gen_select_node(
        outputs,
        request.environment,
        request.graph,
        request.depth,
        fail_if_not_found=False,
        conditions=request.conditions,
        accept_partial=accept_partial,
        outputs=request.outputs if request.conditions else None,
    )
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


def _inject_rollup_edges(
    graph: ReferenceGraph,
    concepts: list[BuildConcept],
    request: SourceRequest,
    chosen: set[str],
) -> set[str]:
    """A rollup binding (`network_build.rollup_concepts_by_node`) has no edge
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


def _report_truncation(network: SourceNetwork, result: SearchResult) -> None:
    """A search that ran out of budget must not read as a considered verdict.

    With a solution in hand the plan is valid but need not be cost-minimal.
    Without one the search DECLINED FOR LACK OF BUDGET, which is not the same
    claim as "no solution exists", yet `plan_source` treats it as a decline
    identically. Saying so is the difference between a known limitation and a
    silent one."""
    logger.warning(
        "[v4] source search hit %s over %d candidates for terminals %s: %s",
        result.limit.value if result.limit else "no limit",
        len(network.candidates),
        ",".join(network.terminals),
        (
            "no solution emitted; the request is declined, which is a budget "
            "verdict, not evidence that no solution exists"
            if result.exhausted
            else "solution kept but it may not be cost-minimal"
        ),
    )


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


def _cached_decision(verdict: str) -> NetworkDecision | None:
    """Replay a recorded verdict: `none`, `defer` or `defer_partial`."""
    if verdict == "none":
        return None
    return NetworkDecision(
        bridge=None, searched=True, partial_terminals=verdict == "defer_partial"
    )


def _searched_network(
    request: SourceRequest, concepts: list[BuildConcept]
) -> tuple[SourceNetwork, SearchResult]:
    network = build_source_network(
        concepts,
        request.environment,
        request.graph,
        request.conditions,
        request.deferred_conditions,
        request.arm_local,
    )
    result = _memoized_search(network, request.history)
    if plan_trace.active():
        _trace_search(network, result)
    if result.truncated:
        _report_truncation(network, result)
    if result.split:
        # A proof, not a budget: no join-component of the candidate pool holds
        # binders for every terminal, so no connected cover exists and the
        # fall-through is evidence-based (contrast _report_truncation).
        logger.info(
            "[v4] source search declined: terminals %s share no join-component "
            "with the rest of the request, no connected cover exists",
            ",".join(sorted(result.split)),
        )
    return network, result


def _defers_to_direct(
    network: SourceNetwork, solution: SourceSolution, environment: BuildEnvironment
) -> bool:
    """A one-scan solution is `_direct_source`'s job: it is the renderer for
    a single assignment and knows the grain-aware scoring and the
    force-group the bridge emitter has no reason to apply. Routing it
    through the bridge drops the GROUP BY that collapses a scan at finer
    grain than the request. A union stays here; `_direct_source` cannot
    render one. A solution leaning on an INJECTED binding (a pinned probe
    the graph never offered) is the exception: `_direct_source`'s
    graph-scored select cannot see it, only the bridge emitter's
    `_datasource_renders_probe` path renders it. Likewise a scan that
    computes a merged key through the key's derived origin instead of
    reading a stored column: only the emitter's `renders_derived_key`
    path renders that, and `_direct_source` would re-source the key
    from a stored (possibly partial) column instead."""
    return (
        len(solution.sources) == 1
        and not (sole := network.candidates[solution.sources[0]]).is_union
        and not any(binding.injected for binding in sole.bindings.values())
        and not _renders_merged_key_inline(network, solution, environment)
    )


def _split_connector_aliases(chosen: set[str]) -> list[str]:
    """A derived-connector choice (`connector~<alias>`) is not a scan: its alias
    concept rides in `plan.concepts` and `_derived_connector_nodes` plans the
    `alias_origin_lookup` origin as a parent. Only real scans face the
    datasource-registry checks, so the aliases leave `chosen`."""
    connector_aliases = sorted(
        node.removeprefix(CONNECTOR_NODE_PREFIX)
        for node in chosen
        if node.startswith(CONNECTOR_NODE_PREFIX)
    )
    chosen -= {f"{CONNECTOR_NODE_PREFIX}{alias}" for alias in connector_aliases}
    return connector_aliases


def _keep_addresses(network: SourceNetwork, solution: SourceSolution) -> set[str]:
    return (
        set(network.terminals)
        | solution.connectors
        | {
            column
            for node in solution.sources
            for owed in network.candidates[node].owes.values()
            for column in owed
        }
    )


def _carry_class(
    bridge_concepts: list[BuildConcept],
    address: str,
    request: SourceRequest,
    network: SourceNetwork,
    solution: SourceSolution,
) -> None:
    """Add the concepts one kept class address needs to `bridge_concepts`."""
    named = any(concept.address == address for concept in bridge_concepts)
    # An already-named address is revisited only when it is a DEMOTED merge
    # key, which no scan can emit off its own columns.
    if named and not _is_demoted_merge_key(
        request.environment.concepts.get(address), request.environment
    ):
        return
    # a requested aggregate is read as itself: another spelling of its
    # value (a WHERE gate's twin) is no column of the rows it is read on
    if any(
        concept.is_aggregate
        and network.equivalence.get(concept.address, concept.address) == address
        for concept in bridge_concepts
    ):
        return
    # A class address is only a label: the representative may spell any
    # member (the `_virt_` canonical, the authored key, a merged key's raw
    # origin), and which one follows from naming, not semantics. Carry, per
    # CHOSEN source, the concept behind the binding that source actually
    # reads (its own side's variant), so each scan materializes its side and
    # the merge joins them on the pseudonym equivalence (the
    # `renders_derived_key` contract downstream). Even for a requested
    # name: a scan chosen beside the table storing the key still renders
    # the key only through its own derived origin. Never the whole class,
    # nor the representative's own concept: an unread member would hand a
    # scan an output it cannot emit, or the join a column the authored FK
    # already provides.
    carried = _chosen_source_concepts(
        request.environment, network, solution.sources, address
    )
    for resolved in carried:
        if not any(concept.address == resolved.address for concept in bridge_concepts):
            bridge_concepts.append(resolved)
    if named or carried:
        return
    # No chosen scan binds the class (a derived connector's alias): carry
    # the address itself, unless a bridge concept already stands for it.
    connector = request.environment.concepts.get(address)
    if connector is not None and not any(
        network.equivalence.get(concept.address, concept.address) == address
        for concept in bridge_concepts
    ):
        bridge_concepts.append(connector)


def _bridge_concepts(
    request: SourceRequest,
    concepts: list[BuildConcept],
    network: SourceNetwork,
    solution: SourceSolution,
    keep_addresses: set[str],
    connector_aliases: list[str],
) -> list[BuildConcept]:
    bridge_concepts = [
        concept
        for concept in concepts
        if network.equivalence.get(concept.address, concept.address) in keep_addresses
    ]
    for address in sorted(keep_addresses):
        _carry_class(bridge_concepts, address, request, network, solution)
    for alias in connector_aliases:
        concept = request.environment.concepts.get(alias)
        if concept is not None and not any(
            existing.address == alias for existing in bridge_concepts
        ):
            bridge_concepts.append(concept)
    return bridge_concepts


def _bridge_answers(
    request: SourceRequest, bridge_concepts: list[BuildConcept]
) -> bool:
    """A requested concept the bridge cannot carry means the bridge is not an
    answer to THIS request, however good its source pick is: a single-row `<*>`
    watermark (excluded from the search because it joins by cross product, and
    the bridge emitter has no cross join) or a rowset output with no backing
    scan both render as INVALID_REFERENCE. `_direct_source` handles them.

    No carve-out for the terminals the search drops as DECOMPOSABLE: "the
    emitter can compute this inline" is a claim about lineage, and it does not
    survive a parent that is itself only reachable through a rowset body."""
    bridged_addresses = {concept.address for concept in bridge_concepts}
    # a constant is a literal in any projection: `_emit_bridge` carries it
    inline = {c.address for c in request.outputs if _is_constant(c)}
    return {c.address for c in _requested_concepts(request)} - inline <= (
        bridged_addresses
    )


def _keeps_node(
    node: str,
    kept_nodes: set[str],
    network: SourceNetwork,
    keep_addresses: set[str],
) -> bool:
    """Keep concept nodes by ADDRESS, not by `concept_to_node`: a graph concept
    node carries an `@grain` suffix that need not match the default-grain
    spelling, and deleting the graph's own node severs the datasource edge
    that binds it."""
    if node in kept_nodes:
        return True
    if not is_concept_node(node):
        return False
    address = node_address(node)
    # `keep_addresses` is in equivalence-class terms; a graph node may spell a
    # non-canonical member of the same class.
    return network.equivalence.get(address, address) in keep_addresses


def _network_source(
    request: SourceRequest, defer_single_scan: bool = True
) -> NetworkDecision | None:
    """Stage D: let the network search PICK the sources, and hand the choice to
    the bridge machinery as the emitter.

    The solution is expressed as a `BridgePlan` (a graph holding exactly the
    chosen datasources plus the concept nodes it binds) so that
    `_datasource_nodes_for_bridge`, `_merge_component_sources` and
    `_complete_partial_requested` render it without knowing who chose.
    """
    concepts = _search_concepts_for_bridge(request)
    verdict_key = _verdict_key(request, concepts, defer_single_scan)
    verdicts = request.history.network_verdicts
    cached_verdict = verdicts.get(verdict_key)
    if cached_verdict is not None:
        return _cached_decision(cached_verdict)
    network, result = _searched_network(request, concepts)
    solution = result.solution
    if solution is None:
        verdicts[verdict_key] = "none"
        return None
    if defer_single_scan and _defers_to_direct(network, solution, request.environment):
        partial = bool(solution.partial_terminals)
        verdicts[verdict_key] = "defer_partial" if partial else "defer"
        return NetworkDecision(bridge=None, searched=True, partial_terminals=partial)
    graph = request.graph.copy()
    chosen = set(solution.sources)
    rollup_nodes = _inject_rollup_edges(graph, concepts, request, chosen)
    connector_aliases = _split_connector_aliases(chosen)
    if not chosen <= set(graph.datasources):
        verdicts[verdict_key] = "none"
        return None
    for node in [n for n in graph.datasources if n not in chosen]:
        del graph.datasources[node]
    keep_addresses = _keep_addresses(network, solution)
    bridge_concepts = _bridge_concepts(
        request, concepts, network, solution, keep_addresses, connector_aliases
    )
    if not _bridge_answers(request, bridge_concepts):
        return NetworkDecision(bridge=None)
    # Drop by node rather than taking a subgraph view: the emitter draws each
    # scan's original concept edges onto `plan.graph`, which a frozen view rejects.
    kept_nodes = chosen | set(rollup_nodes)
    graph.remove_reference_nodes(
        [
            n
            for n in list(graph.nodes)
            if not _keeps_node(n, kept_nodes, network, keep_addresses)
        ]
    )
    if not graph.datasources:
        return None
    return NetworkDecision(
        bridge=BridgePlan(
            concepts=bridge_concepts,
            graph=graph,
            connector_aliases=tuple(connector_aliases),
            assembles_axis=bool(network.axis_families),
            joined_scans=tuple(sorted(n for n in chosen if network.candidates[n].owes)),
            scans=frozenset(chosen),
            join_keys=_solution_join_keys(network, solution),
        )
    )


def _chosen_source_concepts(
    environment: BuildEnvironment,
    network: SourceNetwork,
    sources: Iterable[str],
    address: str,
) -> list[BuildConcept]:
    """The concepts the chosen sources read for one equivalence class, one per
    distinct binding."""
    out: dict[str, BuildConcept] = {}
    for node in sources:
        binding = network.candidates[node].bindings.get(address)
        if binding is None:
            continue
        resolved = environment.concepts.get(
            binding.address
        ) or environment.canonical_concepts.get(binding.address)
        if resolved is not None:
            out.setdefault(resolved.address, resolved)
    return list(out.values())


def _renders_merged_key_inline(
    network: SourceNetwork, solution: SourceSolution, environment: BuildEnvironment
) -> bool:
    """The chosen scan computes a merged key (`merge trim(raw) into species`)
    off its own columns instead of reading a stored column for it."""
    groups = environment.scoped_join_key_groups
    if not groups:
        return False
    # the search labels a class by its representative, which may be the
    # origin's `_virt_` canonical rather than any authored member
    merged = {
        network.equivalence.get(member, member)
        for canonical, members in groups.items()
        for member in (canonical, *members)
    }
    for node, addresses in solution.assignments.items():
        bindings = network.candidates[node].bindings
        for address in addresses:
            binding = bindings.get(address)
            if binding is not None and not binding.stored and address in merged:
                return True
    return False


def _is_demoted_merge_key(
    concept: BuildConcept | None, environment: BuildEnvironment
) -> bool:
    """`concept` is a merge key the merge DEMOTED: a lineage-less ROOT whose
    only value source is a pseudonym origin's derivation (`merge first_org into
    org.code` leaves `org.code` bare while `first_org` keeps the split). No scan
    can emit it off its own columns, so the origin has to be carried explicitly.
    """
    if concept is None or concept.derivation != Derivation.ROOT or concept.lineage:
        return False
    return bool(environment.merge_origins(concept))


def _concept_has_non_basic_merge_origin(
    concept: BuildConcept, environment: BuildEnvironment
) -> bool:
    """`concept` is a merge key whose value comes from a non-BASIC (recursive /
    aggregate) origin: its real lineage lives in `alias_origin_lookup` under the
    concept's address or a pseudonym, while `environment.concepts` holds a demoted
    lineage-less ROOT. Such a key is materialized by `_derived_connector_nodes`,
    never a raw scan. A BASIC merge origin (`p_last <- split(p_name)`) computes
    inline on the scan, so it is excluded."""
    return any(
        not inline_scalar(origin) for origin in environment.merge_origins(concept)
    )


def _bridge_concept_nodes(
    request: SourceRequest, plan: BridgePlan, ds_node: str, bridge_addresses: set[str]
) -> list[str]:
    concept_nodes = _local_concept_nodes_for_datasource(
        plan.graph,
        ds_node,
        bridge_addresses,
        request.environment,
    )
    concept_nodes.extend(
        _original_datasource_concept_nodes(
            request.graph,
            plan.graph,
            ds_node,
            bridge_addresses,
            request.environment,
        )
    )
    concept_nodes.extend(
        _datasource_grain_concept_nodes(
            plan.graph,
            ds_node,
            concept_nodes,
            request.environment,
        )
    )
    return sorted(set(concept_nodes))


def _bridge_scan_conditions(
    request: SourceRequest, ds_obj: BuildDatasource | BuildUnionDatasource | None
) -> BuildWhereClause | None:
    """The WHERE only for a `complete where` partial the query implies, so
    `create_select_node_candidate` clears its partial flag (partial_is_full)
    and applies the predicate on the scan; otherwise its outputs stay partial
    and `_complete_partial_requested` joins the full table back in. Other
    sources get the condition post-merge."""
    if (
        isinstance(ds_obj, BuildDatasource)
        and ds_obj.non_partial_for is not None
        and request.conditions is not None
        and condition_implies(
            request.conditions.conditional, ds_obj.non_partial_for.conditional
        )
    ):
        return request.conditions
    return None


def _bridge_scanned(
    request: SourceRequest,
    plan: BridgePlan,
    ds_node: str,
    ds_obj: BuildDatasource | BuildUnionDatasource | None,
    concept_nodes: list[str],
) -> list[BuildConcept]:
    # a condition's argument is asked for by its own name too (a WHERE
    # twin beside the select's alias of one stored aggregate)
    scanned = subgraph_concepts(
        concept_nodes, request.environment, [*request.outputs, *plan.concepts]
    )
    if ds_node in plan.joined_scans and isinstance(ds_obj, BuildDatasource):
        # its rows meet the join before any re-aggregation
        scanned = unique(
            scanned
            + [request.environment.concepts[a] for a in ds_obj.grain.components],
            "address",
        )
    return scanned


def _bridge_datasource_node(
    request: SourceRequest, plan: BridgePlan, ds_node: str, bridge_addresses: set[str]
) -> StrategyNode | None:
    concept_nodes = _bridge_concept_nodes(request, plan, ds_node, bridge_addresses)
    if not concept_nodes:
        return None
    ds_obj = plan.graph.datasources.get(ds_node)
    candidate = create_select_node_candidate(
        ds_node,
        _bridge_scanned(request, plan, ds_node, ds_obj, concept_nodes),
        g=plan.graph,
        environment=request.environment,
        depth=request.depth + 1,
        conditions=_bridge_scan_conditions(request, ds_obj),
    )
    return finalize_select_node(
        candidate,
        environment=request.environment,
        depth=request.depth + 1,
    )


def _datasource_nodes_for_bridge(
    request: SourceRequest,
    plan: BridgePlan,
    accept_partial: bool,
    sides: dict[int, str] | None = None,
    unsearched: dict[str, frozenset[str]] | None = None,
) -> list[StrategyNode] | None:
    """One parent per chosen scan and derived connector; `sides`, when
    given, gets each parent's search node name, and `unsearched` what each
    side the search did not choose pairs on."""
    sides = {} if sides is None else sides
    unsearched = {} if unsearched is None else unsearched
    parents: list[StrategyNode] = []
    bridge_addresses = {concept.address for concept in plan.concepts}
    for ds_node in sorted(node for node in plan.graph.datasources):
        parent = _bridge_datasource_node(request, plan, ds_node, bridge_addresses)
        if parent is None:
            continue
        parents.append(parent)
        sides[id(parent)] = ds_node
    if accept_partial and not request.complete_partials:
        parents = _drop_redundant_subset_sources(parents)
    parents.extend(_derived_connector_nodes(request, plan, parents, sides, unsearched))
    if not parents:
        return None
    return parents


def _drop_redundant_subset_sources(
    parents: list[StrategyNode],
) -> list[StrategyNode]:
    """Drop a permissive bridge source wholly covered by one richer source.

    The caller limits this to aggregate fact-population searches. A key-only
    dimension cannot connect anything the richer fact source does not already
    connect, and completing its domain would add groups outside the aggregate's
    observed population.
    """
    kept: list[StrategyNode] = []
    for index, parent in enumerate(parents):
        outputs = {concept.address for concept in parent.usable_outputs}
        if outputs and any(
            outputs <= {concept.address for concept in other.usable_outputs}
            for other_index, other in enumerate(parents)
            if other_index != index
        ):
            continue
        kept.append(parent)
    return kept


@dataclass(frozen=True)
class _ConnectorScope:
    """What every derived connector of one bridge is planned against: the
    addresses the scans already source and the aliases the search forced."""

    request: SourceRequest
    plan: BridgePlan
    covered: set[str]
    forced: set[str]


def _skips_connector(
    scope: _ConnectorScope,
    concept_covered: bool,
    alias: str,
    origin: BuildConcept,
    planned: set[str],
) -> bool:
    """Skip non-derived origins, anything a datasource already sources (the
    concept itself or its origin: a merge key a scan stores never needs its
    merge partner derived), unless the search chose that origin as a
    connector, and any connector currently mid-plan. The last is the re-entry
    guard: planning a connector recurses to source its own inputs, whose
    bridge re-routes through the same connector; without the guard that
    re-injects forever."""
    return (
        origin.lineage is None
        or origin.address in planned
        or (
            (concept_covered or origin.address in scope.covered)
            and alias not in scope.forced
        )
        or origin.address in scope.request.history.connectors_in_progress
    )


def _connector_mandatory(
    scope: _ConnectorScope, alias: str, origin: BuildConcept
) -> tuple[set[str], UniqueList[BuildConcept]]:
    """The connector's grain keys and what it must emit.

    Carry the connector's grain keys (e.g. a recursion keyed by `id` must emit
    `id`, not group it away) so the merge can join the connector back to the
    consumer on that key. The key must be emitted even when another parent
    already covers it: it IS the join column, and dropping it leaves the merge
    with no shared key and a 1=1 cross join. An uncovered bridge concept
    FD-riding the connector's grain must ride the connector too: the
    datasource gap-fill stands down for non-BASIC merge bridges, so no raw
    scan will ever supply it (a window keyed by the connector's grain then
    computes inline on the scan carrying its argument). A connector whose
    grain offers no axis beyond the merged key emits its input keys instead
    (see `connector_join_keys`), the same contract `_connector_candidates`
    bound when the search picked it. Without them the subplan joins the
    consumer only on the key it exists to relate, which is no join at all."""
    env = scope.request.environment
    grain_components = set(origin.grain.components) | connector_join_keys(alias, origin)
    carried = [
        c
        for c in scope.plan.concepts
        if c.address not in scope.covered
        and c.address != origin.address
        and c.address not in grain_components
        and c.grain.components
        and set(c.grain.components) <= grain_components
    ]
    mandatory = unique(
        [origin]
        + [
            env.concepts[address]
            for address in sorted(grain_components)
            if address in env.concepts
        ]
        + carried,
        "address",
    )
    return grain_components, mandatory


def _searched_connector(
    request: SourceRequest, origin: BuildConcept, mandatory: list[BuildConcept]
) -> StrategyNode | None:
    history = request.history
    history.connectors_in_progress.add(origin.address)
    try:
        return _search_node(
            mandatory, request.environment, request.graph, request.depth + 1, history
        )
    finally:
        history.connectors_in_progress.discard(origin.address)


def _derived_connector_nodes(
    request: SourceRequest,
    plan: BridgePlan,
    datasource_parents: list[StrategyNode],
    sides: dict[int, str],
    unsearched: dict[str, frozenset[str]],
) -> list[StrategyNode]:
    """Materialize bridge concepts whose source is a *derived* connector.

    The bridge can route through a merged derivation (e.g. a recursive
    `recurse_edge` whose output is `merge`d into a dimension key) that is not a
    real datasource: its real lineage lives in `alias_origin_lookup`, keyed by
    the concept's address or any pseudonym, while `environment.concepts` holds a
    demoted lineage-less ROOT. Such a connector is dropped by the `ds~`-only
    loop above, leaving the concept it provides unsourced (INVALID_REFERENCE).
    Plan each needed connector's true origin and hand it back as a parent;
    `_merge_component_sources` joins it on the pseudonym equivalence.
    """
    covered = {
        c.address for parent in datasource_parents for c in parent.usable_outputs
    }
    forced = set(plan.connector_aliases)
    if not forced and {c.address for c in plan.concepts} <= covered:
        return []
    scope = _ConnectorScope(request, plan, covered, forced)
    planned: set[str] = set()
    connectors: list[StrategyNode] = []
    for concept in plan.concepts:
        concept_covered = concept.address in covered
        for alias in (concept.address, *concept.pseudonyms):
            origin = request.environment.alias_origin_lookup.get(alias)
            if origin is None or _skips_connector(
                scope, concept_covered, alias, origin, planned
            ):
                continue
            grain_components, mandatory = _connector_mandatory(scope, alias, origin)
            connector = _searched_connector(request, origin, mandatory)
            if connector is None:
                continue
            planned.add(origin.address)
            connectors.append(connector)
            sides[id(connector)] = CONNECTOR_NODE_PREFIX + alias
            if alias not in forced:
                # the merged key it supplies and the keys it carries to join
                unsearched[CONNECTOR_NODE_PREFIX + alias] = frozenset(
                    {concept.address, alias, origin.address} | grain_components
                )
    return connectors


def _datasource_grain_concept_nodes(
    graph: ReferenceGraph,
    ds_node: str,
    concept_nodes: list[str],
    environment: BuildEnvironment,
) -> list[str]:
    selected_addresses = {
        node_address(node) for node in concept_nodes if is_concept_node(node)
    }
    datasource = graph.datasources.get(ds_node)
    if datasource is None:
        return []
    grain_addresses: set[str] = set()
    for node in concept_nodes:
        if is_concept_node(node) and isinstance(datasource, BuildUnionDatasource):
            grain_addresses.update(_concept_node_grain_addresses(node))
    for address in selected_addresses:
        concept = environment.concepts.get(address)
        if concept is None:
            continue
        # a merged attribute is read as itself, not at either arm's key
        if is_join_key_group(address, environment):
            continue
        grain_addresses.update(concept.grain.components)
    if not grain_addresses or ds_node not in graph:
        return []
    nodes = [
        neighbor
        for neighbor in graph.neighbors(ds_node)
        if is_concept_node(neighbor) and node_address(neighbor) in grain_addresses
    ]
    node_addresses = {node_address(node) for node in nodes}
    for address in sorted(grain_addresses - node_addresses):
        concept = environment.concepts.get(address)
        if concept is None or not _datasource_can_output(datasource, address):
            continue
        nodes.append(concept_to_node(concept))
    return nodes


def _datasource_can_output(
    datasource: BuildDatasource | BuildUnionDatasource,
    address: str,
) -> bool:
    return all(
        any(concept.address == address for concept in arm.output_concepts)
        for arm in _arms(datasource)
    )


def _datasource_binds_canonical(
    datasource: BuildDatasource | BuildUnionDatasource, concept: BuildConcept
) -> bool:
    return all(
        any(
            bound.canonical_address == concept.canonical_address
            for bound in arm.output_concepts
        )
        for arm in _arms(datasource)
    )


def _datasource_rolls_up_to(
    datasource: BuildDatasource | BuildUnionDatasource | None,
    concept: BuildConcept,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> bool:
    """`datasource` binds a rollable aggregate that rolls up to `concept` at
    `concept`'s own grain: the anonymous-alias analogue of binding it outright.

    A named metric reaches its summary table because query and column share an
    address; an agent-authored `sum(x) as total` shares an address with nothing,
    and its grain-pinned canonical differs from the column's, so only the
    lineage-signature rollup check can relate them. A stacked family rolls
    up what every arm does (`Stack.stacked_summary_sum_exact`)."""
    if datasource is None:
        return False
    if not (concept.is_aggregate and _is_rollable_aggregate(concept)):
        return False
    return bool(
        source_rollup_concepts(
            datasource=datasource,
            requested_concepts=[concept],
            concepts_by_address=environment.concepts,
            datasources=datasources,
            target_grain=concept.grain,
            # a binding the search took only with its join (`JOINED`)
            joined=True,
        )
    )


def _datasource_renders_derived(
    datasource: BuildDatasource | BuildUnionDatasource | None,
    concept: BuildConcept,
) -> bool:
    """Every ROOT leaf of `concept`'s lineage is an output column of `datasource`.

    A scoped-merged BASIC derived key has one canonical variant per join side
    (`da <- o.amt+1` pseudonym of `db <- c.cost+1`); only the side whose base
    column this scan binds can compute its inline expression. The sibling scan
    produces the other variant and the merge joins them on the pseudonym
    equivalence -- assigning a scan the variant it cannot render emits that
    variant's lineage against a column it lacks (INVALID_REFERENCE).

    A key can also be bound to a scan directly: a derived key merged into a
    physical column (`merge d1 into ~s1`, `s1 <- base+1`) is exposed by the
    `facts` scan as its own `d1` column, so that scan renders it even though its
    lineage root (`base`) lives elsewhere -- check the direct binding first."""
    if datasource is None:
        return False
    if _datasource_can_output(datasource, concept.address):
        return True
    roots = [
        source for source in concept.sources if source.derivation == Derivation.ROOT
    ]
    if not roots:
        return True
    return all(_datasource_can_output(datasource, source.address) for source in roots)


def _datasource_renders_probe(
    datasource: BuildDatasource | BuildUnionDatasource | None,
    address: str,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> bool:
    """A presence probe pins side identity: post-substitution every key-group
    member's binding shares the canonical address, so lineage-based checks pass
    on BOTH sides of the scoped relation, but the probe is NULL exactly where
    the member's side is absent, so only a scan physically carrying the
    member's authored column (via `origin_address`) may compute it. Computing
    it on the complement side makes the probe never-NULL and the null test a
    silent no-op. Non-probe concepts pass through.

    Graph nodes carry the probe's canonical `_virt_func_*` address; the
    `_virt_presence_*` identity (whose hash names the pinned member) lives on
    the resolved concept's own `.address`."""
    concept = environment.canonical_concepts.get(address)
    probe_address = concept.address if concept is not None else address
    if not is_presence_probe(probe_address):
        return True
    if not isinstance(datasource, BuildDatasource):
        return False
    member = probe_member_address(probe_address, environment)
    if member is None:
        return True
    # identifier, not name: a self-import's copy shares the datasource name
    return datasource.identifier in {
        ds.identifier for ds in member_binding_datasources(member, datasources)
    }


def _original_datasource_concept_nodes(
    source_graph: ReferenceGraph,
    bridge_graph: ReferenceGraph,
    ds_node: str,
    bridge_addresses: set[str],
    environment: BuildEnvironment,
) -> list[str]:
    concept_nodes: list[str] = []
    if ds_node not in source_graph:
        return concept_nodes
    ds_obj = source_graph.datasources.get(ds_node)
    for neighbor in source_graph.neighbors(ds_node):
        if not is_concept_node(neighbor):
            continue
        address = node_address(neighbor)
        if address not in bridge_addresses or address not in environment.concepts:
            continue
        if not _datasource_renders_probe(
            ds_obj, address, environment, source_graph.scope.datasources
        ):
            continue
        if neighbor not in bridge_graph:
            bridge_graph.add_node(neighbor)
            if neighbor in source_graph.concepts:
                bridge_graph.concepts[neighbor] = source_graph.concepts[neighbor]
        if not bridge_graph.has_edge(ds_node, neighbor):
            bridge_graph.add_edge(ds_node, neighbor)
        concept_nodes.append(neighbor)
    return concept_nodes


@dataclass(frozen=True)
class _BridgeScan:
    """One datasource scan of a bridge and the addresses the bridge asks of
    it."""

    graph: ReferenceGraph
    datasource: BuildDatasource | BuildUnionDatasource | None
    bridge_addresses: set[str]
    # `canonical_concepts` keeps one concept per canonical address, so a query
    # alias and an identically-derived named metric (`sum(x) as total` beside
    # a declared `total_x`) collide there and the winner may not be the
    # address the request asked for. `_renders_materialized_canonical` matches
    # on the canonical instead.
    bridge_canonicals: set[str]
    environment: BuildEnvironment

    @classmethod
    def of(
        cls,
        graph: ReferenceGraph,
        ds_node: str,
        bridge_addresses: set[str],
        environment: BuildEnvironment,
    ) -> _BridgeScan:
        bridge_canonicals = {
            concept.canonical_address
            for address in bridge_addresses
            if (concept := environment.concepts.get(address)) is not None
        }
        return cls(
            graph,
            graph.datasources.get(ds_node),
            bridge_addresses,
            bridge_canonicals,
            environment,
        )

    def can_output(self, address: str) -> bool:
        return self.datasource is not None and _datasource_can_output(
            self.datasource, address
        )


def _passes_merge_origin(scan: _BridgeScan, canonical: BuildConcept) -> bool:
    """A recursive/aggregate merge key (`recursive_parent` merged into a
    dimension key) is reachable from this scan only through its
    reverse-lineage (the scan provides its recursive INPUTS), but its value is
    materialized by `_derived_connector_nodes`, not the scan. It is attached
    here only when this datasource genuinely binds it as a column (the
    property-side re-import scan keyed on it); otherwise the bridge would emit
    it from the input scan and strand the connector."""
    return _concept_has_non_basic_merge_origin(
        canonical, scan.environment
    ) and not scan.can_output(canonical.address)


def _renders_derived_key(scan: _BridgeScan, canonical: BuildConcept) -> bool:
    """Bridge addresses are keyed by `.address`, but a derived concept's graph
    node uses its `.canonical_address` (a `_virt_func_*` name), so a derived
    merge key (`da <- o.amt+1` merged/joined with `db <- c.cost+1`) is missed
    unless we also match the node concept's `.address`. Restricted to a
    BASIC-derived key this datasource can actually render (every ROOT leaf of
    its lineage is a bound column): a scoped-merged key exposes one variant
    per join side (INNER links them as pseudonyms; FULL keeps them distinct to
    coalesce), and only the side binding the base column may compute the
    inline expression; the sibling scan supplies the other variant and the
    join relates them. Assigning a scan a variant it cannot render emits an
    unbound column (INVALID_REFERENCE); a recursive/complex merge key must
    instead come from `_derived_connector_nodes`."""
    return (
        canonical.derivation == Derivation.BASIC
        and canonical.address in scan.bridge_addresses
        and (
            scan.can_output(canonical.address)
            or (
                inline_scalar(canonical)
                and _datasource_renders_derived(scan.datasource, canonical)
            )
        )
    )


def _renders_materialized_canonical(
    scan: _BridgeScan, canonical: BuildConcept, address: str
) -> bool:
    """A datasource-materialized aggregate/window (`customer_order_count` in a
    summary table) is requested by its `.address` but reaches this scan under
    its `_virt_agg_*` canonical node; match the canonical too, but only when
    the scan physically BINDS it as a column. Without the binding guard a fact
    scan would emit the aggregate via its reverse-lineage edge (order_id ->
    count) and recompute it wrongly; with it, only the summary table that owns
    the column emits it. Restricted to AGGREGATE/WINDOW: a plain root concept
    already matches via `address in bridge_addresses` (its canonical IS its
    address), and widening this to every derivation re-sources probe/filter
    members off the wrong scan."""
    datasource = scan.datasource
    return (
        canonical.derivation in (Derivation.AGGREGATE, Derivation.WINDOW)
        and (
            canonical.address in scan.bridge_addresses
            or address in scan.bridge_canonicals
        )
        and datasource is not None
        and (
            # By canonical: when two requested names share one, the
            # `canonical_concepts` winner need not be the bound one.
            _datasource_binds_canonical(datasource, canonical)
            # ...or it binds a finer rollable aggregate that rolls up to
            # it, which is how an anonymous alias reaches a summary table.
            or _datasource_rolls_up_to(
                datasource,
                canonical,
                scan.environment,
                scan.graph.scope.datasources,
            )
        )
    )


def _scan_attaches(scan: _BridgeScan, canonical: BuildConcept, address: str) -> bool:
    """Whether the scan emits the bridge's `address` (canonically `canonical`)."""
    datasource, environment = scan.datasource, scan.environment
    return (
        (
            address in scan.bridge_addresses
            or _renders_derived_key(scan, canonical)
            or _renders_materialized_canonical(scan, canonical, address)
        )
        and _datasource_renders_probe(
            datasource, address, environment, scan.graph.scope.datasources
        )
        and _scan_renders_root(
            datasource, canonical, scan.bridge_addresses, environment
        )
    )


def _local_concept_nodes_for_datasource(
    graph: ReferenceGraph,
    ds_node: str,
    bridge_addresses: set[str],
    environment: BuildEnvironment,
) -> list[str]:
    scan = _BridgeScan.of(graph, ds_node, bridge_addresses, environment)
    queue: deque[str] = deque([ds_node])
    seen: set[str] = {ds_node}
    concepts: dict[str, str] = {}
    while queue:
        node = queue.popleft()
        for neighbor in graph.neighbors(node):
            if neighbor in seen:
                continue
            if is_datasource_node(neighbor):
                continue
            seen.add(neighbor)
            if not is_concept_node(neighbor):
                continue
            address = node_address(neighbor)
            canonical = environment.canonical_concepts.get(address)
            if canonical is None:
                queue.append(neighbor)
                continue
            if _passes_merge_origin(scan, canonical):
                queue.append(neighbor)
                continue
            if _scan_attaches(scan, canonical, address):
                concepts.setdefault(address, neighbor)
            queue.append(neighbor)
    return sorted(concepts.values())


def _scan_renders_root(
    datasource: BuildDatasource | BuildUnionDatasource | None,
    concept: BuildConcept,
    bridge_addresses: set[str],
    environment: BuildEnvironment,
) -> bool:
    """A lineage-less key is reachable from a scan through a merge partner's
    lineage without the scan holding it: `raw_a` reaches `species` through
    `trim(raw_species)` when the bridge chose `published` for `species`. The
    scan renders the key only off a column spelling it or through a carried
    origin it computes inline; otherwise the key is another scan's."""
    if datasource is None or concept.lineage is not None:
        return True
    spellings = environment.value_classes.get(concept.address, (concept.address,))
    if any(_datasource_can_output(datasource, spelling) for spelling in spellings):
        return True
    return any(
        origin.address in bridge_addresses
        and inline_scalar(origin)
        and _datasource_renders_derived(datasource, origin)
        for origin in environment.merge_origins(concept)
    )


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
        outputs = [c for c in outputs if c.address in {i.address for i in inputs}]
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


def _complete_partial_requested(
    request: SourceRequest, node: StrategyNode
) -> StrategyNode:
    """Upgrade a requested output that the bridge could only bind *partially*.

    On a strict (non-partial) pass a bridge can still carry a requested concept
    as a partial column, e.g. a `~` merge key on a fact: every fact row has one,
    but the column is not the dimension's authoritative domain, so it is flagged
    partial and the final-output guard rejects it. Complete such a key against
    its dimension source and join. If no *complete* source exists the node is
    left unchanged; the genuinely-partial case stays for the partial passes /
    guard.
    """
    requested = {c.address for c in _requested_concepts(request)}
    # a span this group is built not to extend is completed by its region
    # domain, above: the fact's own column is the solid stream's key. A
    # derivation a scan computes over its own rows (`scan_stamps`) has no
    # dimension to complete against: only a column storing it elsewhere binds
    # the rows the scan lacks, and the search prefers that column already.
    stored = {
        column.concept.address
        for datasource in request.graph.scope.datasources
        for column in datasource.columns
    }
    partial_requested = [
        c
        for c in node.partial_concepts
        if c.address in requested
        and c.address not in request.environment.span_scope.declined
        and (c.derivation != Derivation.BASIC or c.address in stored)
    ]
    if not partial_requested:
        return node
    partial_addresses = {c.address for c in partial_requested}
    # Carry the WHERE onto the completing dimension when every column it
    # references is one we are completing; otherwise the unfiltered dimension
    # would re-introduce keys the bridge's filter excluded. If the filter spans
    # other columns the completion source cannot satisfy it, so leave it on the
    # bridge side only.
    completion_conditions = None
    if (
        request.conditions is not None
        and {c.address for c in request.conditions.row_arguments} <= partial_addresses
    ):
        completion_conditions = request.conditions
    completion = plan_source(
        SourceRequest(
            outputs=partial_requested,
            environment=request.environment,
            graph=request.graph,
            history=request.history,
            conditions=completion_conditions,
            depth=request.depth + 1,
            require_full=True,
            complete_partials=False,
        )
    )
    if completion is None:
        return node
    completion_partial = {c.address for c in completion.partial_concepts}
    if any(c.address in completion_partial for c in partial_requested):
        return node
    # Anchor the complete (and filtered) dimension and outer-join the bridge, so
    # the requested key is non-partial and every surviving dimension value is
    # kept.
    return MergeNode(
        input_concepts=_usable_outputs((completion, node)),
        output_concepts=node.output_concepts,
        environment=request.environment,
        parents=[completion, node],
        depth=request.depth,
        planned_pairs=PlannedPairs.star(
            completion, [(node, frozenset(partial_addresses))]
        ),
    )


_FinerMatch = tuple[str, BuildDatasource | BuildUnionDatasource, bool]


@dataclass(frozen=True)
class _FinerRollup:
    """A WHERE finer than the requested grain, and what a summary must bind
    and roll up to serve the request under it."""

    conditions: BuildWhereClause
    aggregates: list[BuildConcept]
    target_grain: BuildGrain
    target_canonicals: set[str]
    condition_canonicals: set[str]


def _finer_rollup(request: SourceRequest) -> _FinerRollup | None:
    conditions = request.conditions
    if conditions is None:
        return None
    outputs = request.outputs
    aggregates = [c for c in outputs if c.is_aggregate and _is_rollable_aggregate(c)]
    if not aggregates:
        return None
    environment = request.environment
    target_grain = BuildGrain.from_concepts(outputs, environment=environment)
    target_components = set(target_grain.components)
    # Every output must be a rolled aggregate, a target-grain key, or a
    # dimension's column keyed on one (`tree_form` beside `species`), which is
    # constant within each group; another shape would not survive the roll up.
    if any(
        not c.is_aggregate
        and c.address not in target_components
        and not _keyed_on(c, target_components)
        for c in outputs
    ):
        return None
    if not filter_finer_row_args(conditions, target_grain, environment.concepts):
        return None
    condition_canonicals = _condition_canonicals(conditions)
    target_canonicals = {
        environment.concepts[c].canonical_address if c in environment.concepts else c
        for c in target_components
    } | {c.canonical_address for c in outputs if not c.is_aggregate}
    return _FinerRollup(
        conditions, aggregates, target_grain, target_canonicals, condition_canonicals
    )


def _finer_rollup_candidates(
    request: SourceRequest,
) -> list[tuple[str, BuildDatasource | BuildUnionDatasource]]:
    return [(datasource_to_node(ds), ds) for ds in request.graph.scope.datasources] + [
        (node, ds)
        for node, ds in request.graph.datasources.items()
        if isinstance(ds, BuildUnionDatasource)
    ]


def _binds_rollup_targets(
    request: SourceRequest,
    rollup: _FinerRollup,
    arms: list[BuildDatasource],
    canonicals: frozenset[str],
) -> bool:
    """A target the summary does not bind is a dimension's column keyed on
    its grain, joined on like a filter, when every aggregate groups by it:
    one beside it at a coarser grain is not regrouped by it."""
    concepts = request.environment.concepts
    return all(
        c in canonicals
        or (
            len(arms) == 1
            and joinable_property(concepts.get(c), arms[0])
            and all(
                at_own_grain(a, rollup.target_grain, concepts)
                for a in rollup.aggregates
            )
        )
        for c in rollup.target_canonicals
    )


def _rollup_reads_joined(
    rollup: _FinerRollup,
    ds: BuildDatasource | BuildUnionDatasource,
    canonicals: frozenset[str],
) -> bool:
    return (
        not rollup.target_canonicals <= canonicals
        or not rollup.condition_canonicals <= canonicals
        or not is_scalar_condition(rollup.conditions.conditional)
        or (
            isinstance(ds, BuildDatasource)
            and any(joined_condition_columns(ds, c) for c in rollup.aggregates)
        )
    )


def _finer_rollup_match(
    request: SourceRequest,
    rollup: _FinerRollup,
    node: str,
    ds: BuildDatasource | BuildUnionDatasource,
) -> _FinerMatch | None:
    if not holds_every_kept_row(ds, rollup.conditions):
        return None
    arms = _arms(ds)
    canonicals = frozenset.intersection(
        *(frozenset(c.canonical_address for c in arm.output_concepts) for arm in arms)
    )
    if not _binds_rollup_targets(
        request, rollup, arms, canonicals
    ) or not _rolls_every_aggregate(
        ds, request, rollup.target_grain, rollup.aggregates
    ):
        return None
    joined = _rollup_reads_joined(rollup, ds, canonicals)
    # an arm-by-arm rollup has no joined-dimension plan
    if joined and isinstance(ds, BuildUnionDatasource):
        return None
    return (node, ds, joined)


def _preferred_finer_match(matches: list[_FinerMatch]) -> _FinerMatch:
    """A scan that applies the WHERE alone, then one no other match holds
    fewer rows than, then the finest match closest to the requested grain
    (fewest dropped grain components)."""
    pool = [ds for _, ds, _ in matches]
    matches.sort(
        key=lambda m: (
            m[2],
            dominators(m[1], pool),
            len(m[1].grain.components),
            m[0],
        )
    )
    return matches[0]


def _finer_filter_rollup_source(
    request: SourceRequest,
) -> _FinerMatch | None:
    """A single datasource that can serve an rollup aggregate under a
    filter on a column *finer* than the requested grain.

    The filter splits the requested groups (e.g. `WHERE order_date` below a
    `customer_id` grain), so the only correct plan is to scan a summary table
    that carries both the aggregate and the finer column, push the filter into
    that scan, then roll up to the requested grain. A coarser exact table
    (`agg_by_customer`) can't express the filter: joining its unfiltered count
    to a separately-filtered key list double-counts. We require ONE datasource
    that binds every requested aggregate, holds the requested grain keys, and
    supports the finer filter; otherwise there is no safe pinned source. A
    stacked family qualifies when every arm does: each arm filters and rolls
    its own disjoint rows (`Stack.stacked_summary_sum_exact`).

    The flag is True when the scan cannot apply the WHERE alone: it reads a
    dimension joined onto the summary's grain, or a stored aggregate, which
    a scan never filters on (`datasource_conditions`)."""
    rollup = _finer_rollup(request)
    if rollup is None:
        return None
    matches = [
        match
        for node, ds in _finer_rollup_candidates(request)
        if (match := _finer_rollup_match(request, rollup, node, ds)) is not None
    ]
    if not matches:
        return None
    return _preferred_finer_match(matches)


def _keyed_on(concept: BuildConcept, components: set[str]) -> bool:
    return (
        concept.lineage is None
        and concept.purpose == Purpose.PROPERTY
        and bool(concept.keys)
        and set(concept.keys or ()) <= components
    )


def _rolls_every_aggregate(
    datasource: BuildDatasource | BuildUnionDatasource,
    request: SourceRequest,
    target_grain: BuildGrain,
    aggregates: list[BuildConcept],
) -> bool:
    rolled = source_rollup_concepts(
        datasource=datasource,
        requested_concepts=list(request.outputs),
        concepts_by_address=request.environment.concepts,
        datasources=request.graph.scope.datasources,
        target_grain=target_grain,
        conditions=request.conditions,
        # an `agg(x ? c)` reading a joined column: the joined plan serves it
        joined=True,
    )
    rolled_addresses = {c.address for c in rolled}
    return all(agg.address in rolled_addresses for agg in aggregates)


def _plan_complete_where_source(request: SourceRequest) -> StrategyNode | None:
    """Scan a `partial ... complete where <c>` datasource when the query's WHERE
    implies `<c>`.

    A partial datasource pre-filtered to `complete where customer_revenue > 100`
    is *complete* for any query whose conditions imply that predicate: every row
    it would otherwise be missing is excluded by the filter anyway. Pinning it
    lets `create_datasource_node` clear the partial flag (`partial_is_full`) and
    treat the predicate as already applied, instead of the planner picking a
    generic summary and then trying to render a HAVING it can't (the requested
    aggregate and the filter's aggregate are canonically equal but differently
    named, so the filter column isn't projected: INVALID_REFERENCE).

    Requires ONE partial datasource whose `non_partial_for` is implied by the
    conditions, that binds every requested output at the requested grain, and
    that carries each filter column (so any extra predicate beyond
    `non_partial_for` is still applied on the scan)."""
    conditions = request.conditions
    if conditions is None:
        return None
    outputs = request.outputs
    environment = request.environment
    target_canonicals = _grain_canonicals(
        BuildGrain.from_concepts(outputs, environment=environment), environment
    )
    output_canonicals = {c.canonical_address for c in outputs}
    condition_canonicals = _condition_canonicals(conditions)
    matches: list[BuildDatasource] = []
    for ds in request.graph.scope.datasources:
        if ds.non_partial_for is None:
            continue
        # Only datasources exposed as a standalone scan in this graph are
        # addressable here. A union *member* lives in the environment but the
        # graph only carries the union node, so scanning it directly would
        # KeyError; leave it to the union planner.
        if datasource_to_node(ds) not in request.graph.datasources:
            continue
        if not condition_implies(
            conditions.conditional, ds.non_partial_for.conditional
        ):
            continue
        ds_canonicals = {c.canonical_address for c in ds.output_concepts}
        if not output_canonicals.issubset(ds_canonicals):
            continue
        # The scan must still apply any residual predicate beyond
        # `non_partial_for`, so its columns must be present, UNLESS
        # `non_partial_for` also implies the query condition (the two are
        # equivalent). Then the datasource is pre-filtered to exactly the
        # requested rows, there is no residual WHERE, and the filter columns
        # need not be bound.
        residual_free = condition_implies(
            ds.non_partial_for.conditional, conditions.conditional
        )
        if not residual_free and not condition_canonicals.issubset(ds_canonicals):
            continue
        if _grain_canonicals(ds.grain, environment) != target_canonicals:
            continue
        matches.append(ds)
    if not matches:
        return None
    matches.sort(key=lambda ds: (dominators(ds, matches), ds.name))
    return _scan(request, datasource_to_node(matches[0]), outputs, conditions)


def _plan_finer_filter_rollup(request: SourceRequest) -> StrategyNode | None:
    match = _finer_filter_rollup_source(request)
    if match is None:
        return None
    node, ds, joined = match
    if joined:
        assert isinstance(ds, BuildDatasource)
        return _plan_joined_filter_rollup(request, ds)
    environment = request.environment
    outputs = list(request.outputs)
    scan = _scan(request, node, outputs, request.conditions)
    target_components = set(
        BuildGrain.from_concepts(outputs, environment=environment).components
    )
    partial_keys = [c for c in scan.partial_concepts if c.address in target_components]
    if not partial_keys:
        return scan
    # The summary's grain keys are partial (a `~key` join column); complete each
    # against its authoritative dimension and INNER-join, so the filtered scan
    # selects exactly the surviving keys (a LEFT/FULL join would leak keys absent
    # from the filtered aggregate with a NULL count).
    key_node = plan_source(
        _unconditioned(request, partial_keys, require_full=request.require_full)
    )
    if key_node is None:
        return None
    return MergeNode(
        input_concepts=_usable_outputs((scan, key_node)),
        output_concepts=outputs,
        environment=environment,
        parents=[scan, key_node],
        depth=request.depth,
        force_join_type=JoinType.INNER,
        planned_pairs=PlannedPairs.star(
            scan, [(key_node, frozenset(c.address for c in partial_keys))]
        ),
    )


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
        and (roots := _scan_computable_roots(c, bound))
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


def _summary_row_joins(
    request: SourceRequest, joined: list[BuildConcept], grain: set[str]
) -> (
    tuple[
        list[tuple[StrategyNode, frozenset[str]]],
        list[tuple[StrategyNode, frozenset[str]]],
    ]
    | None
):
    """The lookups joined on the summary's keys and the gates joined on a
    grain beyond them. One lookup per key set: two dimensions on different
    keys of the grain (`user.state`, `product.brand`) are two joins onto the
    summary's rows, never one request the search must bridge."""
    concepts = request.environment.concepts
    lookups: list[tuple[StrategyNode, frozenset[str]]] = []
    gates: list[tuple[StrategyNode, frozenset[str]]] = []
    by_keys: dict[frozenset[str], list[BuildConcept]] = defaultdict(list)
    for c in joined:
        by_keys[_join_keys(c, grain)].append(c)
    for join_keys, columns in sorted(by_keys.items(), key=lambda kv: sorted(kv[0])):
        dims = plan_source(
            _unconditioned(
                request,
                unique(columns + [concepts[k] for k in sorted(join_keys)], "address"),
            )
        )
        if dims is None:
            return None
        (gates if join_keys - grain else lookups).append((dims, join_keys))
    return lookups, gates


def _plan_joined_filter_rollup(
    request: SourceRequest, ds: BuildDatasource
) -> StrategyNode | None:
    """The summary's rows at its own grain, joined to the dimensions the WHERE,
    the targets and each `agg(x ? c)` read, filtered, then summed to the
    requested grain: the filter selects summary rows before any of them are
    added up, and the CASE of `agg(x ? c)` reads `c` on each summary row, at a
    grain that determines it (`Cover.joined_case_exact`)."""
    environment = request.environment
    grain = set(ds.grain.components)
    args = _summary_row_args(request, ds, grain)
    scan = _summary_row_scan(request, ds, grain, args)
    joins = _summary_row_joins(request, args.joined, grain)
    if joins is None:
        return None
    lookups, gates = joins
    # a gate keyed on a dimension's column joins rows already carrying it,
    # on its whole grain, never on the summary key the column hangs off
    hub, spokes = (
        (_merged(scan, lookups, environment, request.depth), gates)
        if gates
        else (scan, lookups)
    )
    # filtered at the summary's grain, so an atom over a stored aggregate reads
    # each summary row's value, not a re-sum of it
    filtered = _star_merge(
        hub, spokes, environment, request.depth, conditions=_conditional(request)
    )
    return _resummed(filtered, list(request.outputs), environment, request.depth)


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
    every requested aggregate (`Cover.keyed_relation_count`). None under a
    WHERE (`relation_rollup_concepts`' callers never mark one), and when a
    datasource binds a related target itself: the search reads that one."""
    if request.conditions is not None:
        return None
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
        if not holds_every_kept_row(ds, None):
            continue
        relations = relation_targets(ds, target_grain, environment)
        if not relations:
            continue
        rolled = {
            c.address
            for c in relation_rollup_concepts(
                ds, aggregates, environment, datasources, target_grain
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


def _plan_relation_rollup(request: SourceRequest) -> StrategyNode | None:
    """The summary's rows joined to the DISTINCT pairs of each list's keys and
    the targets it relates them to, then summed to the requested grain
    (`Cover.distinct_pairs_resum_exact`). LEFT, as the tree plan joins an
    unnest: a key whose list is empty or NULL keeps its rows under a NULL
    target, and the scan seeds the walk. Otherwise the walk types each join,
    a merged key's pairs and the lookup on the summary's grain alike: a
    forced FULL re-typed joins the walk had planned narrower."""
    match = _relation_rollup_source(request)
    if match is None:
        return None
    ds, relations = match
    environment = request.environment
    outputs = list(request.outputs)
    concepts = environment.concepts
    related = {a: concepts[a] for a in relations}
    scan_outputs = unique(
        [c for c in outputs if c.address not in related]
        + [concepts[a] for a in sorted(ds.grain.components)],
        "address",
    )
    unbound = [
        c
        for c in scan_outputs
        if not c.is_aggregate
        and c.canonical_address not in {o.canonical_address for o in ds.output_concepts}
    ]
    scan = _scan(
        request, datasource_to_node(ds), [c for c in scan_outputs if c not in unbound]
    )
    # the scan is the hub: a lookup joins it on its grain, each list's
    # pairs on that list's keys
    spokes: list[tuple[StrategyNode, frozenset[str]]] = []
    if unbound:
        dims = _plan_lookup(request, unbound, set(ds.grain.components))
        if dims is None:
            return None
        spokes.append((dims, frozenset(ds.grain.components)))
    by_keys: dict[frozenset[str], list[BuildConcept]] = defaultdict(list)
    for address, keys in relations.items():
        by_keys[keys].append(related[address])
    for keys, columns in sorted(by_keys.items(), key=lambda kv: sorted(kv[0])):
        pairs = _relation_pairs(request, columns, [concepts[k] for k in sorted(keys)])
        if pairs is None:
            return None
        spokes.append((pairs, keys))
    joined = _star_merge(
        scan,
        spokes,
        environment,
        request.depth,
        force_join_type=(
            JoinType.LEFT_OUTER
            if all(c.derivation == Derivation.UNNEST for c in related.values())
            else None
        ),
    )
    return _resummed(joined, outputs, environment, request.depth)


def _plan_lookup(
    request: SourceRequest, columns: list[BuildConcept], grain: set[str]
) -> StrategyNode | None:
    keys = [
        request.environment.concepts[k]
        for c in columns
        for k in sorted(set(c.keys or ()) & grain)
    ]
    return plan_source(_unconditioned(request, unique(columns + keys, "address")))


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


def _cross_component_source(request: SourceRequest) -> StrategyNode | None:
    """Assemble a lineage-related but join-disconnected request from its
    components: the `sum(samt) + sum(wamt)` scalar shape, two facts related
    only through a derived expression's lineage, with no key to join on. Each
    component is scanned on its own and the aggregate machinery collapses each
    side before a single-row cross join (a disconnected cover is a CROSS
    PRODUCT, and the merge renders exactly that). The network search refuses
    to call such a cover JOINED, so the assembly lives here as an explicit
    fallback.

    Gated on `_lineage_connected`, which separates "the query itself relates
    these components" from "nothing does"; the latter must stay a loud
    disconnect error."""
    if len(request.outputs) < 2:
        return None
    concepts = _search_concepts_for_bridge(request)
    network = build_source_network(
        concepts,
        request.environment,
        request.graph,
        request.conditions,
        request.deferred_conditions,
    )
    groups = _terminal_components(network)
    if len(groups) < 2:
        return None
    rep_to_group: dict[str, int] = {}
    for index, group in enumerate(groups):
        for address in group:
            rep_to_group[address] = index
    grouped: dict[int, list[BuildConcept]] = {}
    for concept in request.outputs:
        representative = network.equivalence.get(concept.address, concept.address)
        group_index = rep_to_group.get(representative)
        if group_index is None:
            return None
        grouped.setdefault(group_index, []).append(concept)
    if len(grouped) < 2:
        return None
    if not _lineage_connected(request.graph, request.outputs):
        return None
    # Lineage-connected is not enough to license a CROSS PRODUCT. The shape this
    # exists for (`sum(samt) + sum(wamt)`) relates two components only through a
    # derived expression: neither side's rows are identified by the other, so
    # each collapses to a scalar and the cross join is the answer. When one
    # component's concepts are FD-determined by another's, the components have a
    # real key relationship and a JOIN on it is mandatory: crossing them
    # multiplies rows instead (a persisted property without its key, selected
    # beside that key, pairs every property with every key). Refuse, so the
    # caller reports a disconnect rather than silently returning a cartesian.
    component_addresses = [
        frozenset(concept.address for concept in members)
        for members in grouped.values()
    ]
    for index, addresses in enumerate(component_addresses):
        closure = strict_fd_closure(request.environment, addresses)
        for other_index, other in enumerate(component_addresses):
            if other_index != index and (
                closure & other or _elements_of(other, closure, request.environment)
            ):
                return None
    parents: list[StrategyNode] = []
    for index in sorted(grouped):
        component = plan_source(
            _unconditioned(
                request,
                grouped[index],
                require_full=request.require_full,
                complete_partials=request.complete_partials,
                arm_local=request.arm_local,
            )
        )
        if component is None:
            return None
        parents.append(component)
    # the components share no binding: each pairs with nothing
    return _merge_component_sources(
        request,
        parents,
        planned=PlannedPairs.star(parents[0], [(p, frozenset()) for p in parents[1:]]),
    )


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
    # a gate splits groups by its own grain; a total (`by *`) splits none
    args = frozenset(
        address
        for c in condition_row_args(conditions)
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


def _emit_bridge(request: SourceRequest, bridge: BridgePlan) -> StrategyNode | None:
    # The search already priced partiality, so there is no escalation to do:
    # render at the request's own permissiveness and let the solution speak.
    sides: dict[int, str] = {}
    unsearched: dict[str, frozenset[str]] = {}
    parents = _datasource_nodes_for_bridge(
        request, bridge, not request.require_full, sides, unsearched
    )
    if parents is None:
        return None
    merged = _merge_component_sources(
        request,
        parents,
        bridge.concepts,
        bridge.assembles_axis,
        joined_rollup=bool(bridge.joined_scans),
        planned=_bridge_plan(bridge, parents, sides, request.environment, unsearched),
    )
    if merged is not None and request.complete_partials:
        merged = _complete_partial_requested(request, merged)
    if merged is not None:
        # a constant is a literal, valid in any projection: the search never
        # binds one, so the merge carries it inline
        widen_projection(merged, [c for c in request.outputs if _is_constant(c)])
    return merged


def _is_constant(concept: BuildConcept) -> bool:
    return concept.derivation == Derivation.CONSTANT


def _bridge_plan(
    bridge: BridgePlan,
    parents: list[StrategyNode],
    sides: Mapping[int, str],
    environment: BuildEnvironment,
    unsearched: Mapping[str, frozenset[str]] | None = None,
) -> PlannedPairs:
    """The search's joins as the bridge merge's plan: each parent pairs with
    another only on what the search joined their sources on. A derived
    connector's subplan returns rows at its own grain, finer than the keys the
    search binds it on, so it pairs on that grain too. A side the search did
    not choose (a gap-filled scan, a connector for a concept no scan covered)
    pairs with every other side on what `unsearched` names for it."""
    unsearched = unsearched or {}
    connectors = {CONNECTOR_NODE_PREFIX + alias for alias in bridge.connector_aliases}
    names = {sides.get(id(parent), "") for parent in parents}
    unplanned = names - bridge.scans - connectors - unsearched.keys()
    if unplanned:
        raise ValueError(
            f"Bridge sides {sorted(unplanned)} are no source the search chose "
            "or the bridge planned. This is a planner bug."
        )
    datasources = bridge.graph.datasources
    keys = without_transits(
        bridge.join_keys,
        {
            name: ds.identifier
            for name in names
            if isinstance(ds := datasources.get(name), BuildDatasource)
        },
        environment,
    )
    for name, own in unsearched.items():
        for other in names - {name}:
            pair = frozenset({name, other})
            keys[pair] = keys.get(pair, frozenset()) | own
    return PlannedPairs.over_scans(
        {id(parent): frozenset({sides[id(parent)]}) for parent in parents},
        keys,
        bridge.graph.datasources,
        grain_paired=frozenset(
            name for name in names if name.startswith(CONNECTOR_NODE_PREFIX)
        ),
    )


def _mark_grouped_at_source(node: StrategyNode) -> None:
    """Mark each node of a source plan that groups datasource rows; the
    caller may re-wrap or drop the plan's top node."""
    seen: set[int] = set()
    stack = [node]
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if current.force_group:
            current.grouped_at_source = True
        stack.extend(current.parents)


def _holder_node(
    scan: SelectNode, spans: frozenset[str], holders: Sequence[StrategyNode]
) -> StrategyNode | None:
    """The built node holding `spans`' rows that renders what `scan` reads off
    the holder's table."""
    wanted = {c.address for c in scan.output_concepts}
    stack, seen = list(holders), set[int]()
    while stack:
        current = stack.pop()
        if id(current) in seen or not spans <= region_reads(current):
            continue
        seen.add(id(current))
        holder = next((n for n in row_chain(current) if spans <= n.region_spans), None)
        if (
            holder is not None
            and holder.grain is not None
            and holder.grain.components <= wanted
            and wanted <= {c.address for c in current.usable_outputs}
            and not wanted & {c.address for c in current.partial_concepts}
        ):
            return current
        if not current.region_boundary:
            stack.extend(current.parents)
    return None


def _read_holders(
    node: StrategyNode, holders: Sequence[StrategyNode], reads: frozenset[str]
) -> StrategyNode:
    """A scan binding a holder span the group reads whole re-reads the
    holder's table: the plan reads the holder's built node there instead, so
    the merge joining it joins the holder's rows (`merge_node.joined_scope`)."""
    if (
        isinstance(node, SelectNode)
        and node.datasource is not None
        and node.conditions is None
    ):
        partial = {c.address for c in node.partial_concepts}
        spans = reads & ({c.address for c in node.output_concepts} - partial)
        held = _holder_node(node, spans, holders) if spans else None
        if held is None:
            return node
        if {c.address for c in held.usable_outputs} == {
            c.address for c in node.output_concepts
        }:
            return held.copy()
        return SelectNode(
            input_concepts=list(node.output_concepts),
            output_concepts=list(node.output_concepts),
            environment=node.environment,
            parents=[held.copy()],
            grain=node.grain,
        )
    if not isinstance(node, MergeNode):
        return node
    parents = [_read_holders(parent, holders, reads) for parent in node.parents]
    if all(new is old for new, old in zip(parents, node.parents)):
        return node
    clone = node.copy()
    clone.replace_parents(parents)
    clone.rebuild_cache()
    return clone


def plan_source(request: SourceRequest) -> StrategyNode | None:
    """Source ROOT-level concepts through one v4 path.

    First try the ordinary datasource component planner. If the requested roots
    are split but the graph can prove connector concepts, source each expanded
    component directly and merge them under a v4 node.
    """
    node = _plan_source(request)
    if node is not None and _gates_a_pending_partial(request, node):
        node = None
    if node is not None:
        _mark_grouped_at_source(node)
        if request.holders and (reads := request.environment.span_scope.reads):
            node = _read_holders(node, request.holders, reads)
    if not plan_trace.active():
        return node
    plan_trace.note_sourced(node)
    plan_trace.record(
        f"source: {', '.join(c.address for c in request.outputs)}",
        plan_trace.SourceStep(
            request=plan_trace.SourceRequestTrace(
                outputs=plan_trace.addresses(request.outputs),
                conditions=plan_trace.expression(request.conditions),
                deferred_conditions=plan_trace.expression(request.deferred_conditions),
                require_full=request.require_full,
                complete_partials=request.complete_partials,
                depth=request.depth,
            ),
            span_scope=plan_trace.span_scope(request.environment.span_scope),
            node=plan_trace.strategy_node(node),
        ),
    )
    return node


def _gates_a_pending_partial(request: SourceRequest, node: StrategyNode) -> bool:
    """The request's WHERE reads an aggregate a node of `node` filters on while
    holding it only as a partial finer than its own grain (`sum(x) by city` off `(city, species)` summary
    rows): filtered there, it is re-summed at the select's grain, never its
    own (`Rollup.gate_partial_resummed_off_its_grain`). The aggregate's own
    group answers it instead."""
    gated = {
        c.address
        for clause in (request.conditions, request.deferred_conditions)
        if clause is not None
        for c in condition_row_args(clause)
        if c.is_aggregate
    }
    if not gated:
        return False
    stack = [node]
    while stack:
        current = stack.pop()
        stack.extend(current.parents)
        if current.conditions is None:
            continue
        applied = gated & {c.address for c in current.conditions.row_arguments}
        resolved = current.resolve()
        if any(
            c.address in applied and not at_own_grain(c, resolved.grain)
            for c in resolved.rollup_concepts
        ):
            return True
    return False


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


def _plan_source(request: SourceRequest) -> StrategyNode | None:
    axis = _plan_coalescing_axis(request)
    if axis is not None:
        return axis
    complete_where = _plan_complete_where_source(request)
    if complete_where is not None:
        return complete_where
    pinned_rollup = _plan_finer_filter_rollup(request) or _plan_relation_rollup(request)
    if pinned_rollup is not None:
        return pinned_rollup
    decision = _network_source(request)
    if decision is None and _no_join_axis(request):
        # Nothing was searched: the terminal set is empty. Render the scalar
        # scans; their cross product is the request's meaning.
        decision = NetworkDecision(bridge=None)
    if decision is None:
        # The search's verdict is final: no second cover search runs behind
        # it. What it can still say is WHY, when the reason is a column that
        # exists nowhere.
        validate_query_is_resolvable(
            (concept.address for concept in _requested_concepts(request)),
            request.environment,
        )
    elif decision.bridge is not None:
        merged = _emit_bridge(request, decision.bridge)
        if merged is not None:
            return merged
    else:
        # The search answered with a single scan; `_direct_source` is that
        # solution's renderer. The escalation is only "may this read accept a
        # partial binding"; it is not a re-search, and it is withheld when the
        # search's scan binds every terminal fully: a partial read then is
        # not that solution's rendering but a worse answer than the bridge
        # re-ask below (a key the scan stores under a merged spelling).
        escalate = not request.require_full and (
            decision.partial_terminals or not decision.searched
        )
        for accept_partial in (False, True) if escalate else (False,):
            direct = _direct_source(request, accept_partial)
            if direct is not None:
                return direct
    if decision is not None and decision.bridge is None:
        # The single-scan solution `_direct_source` could not render: a derived
        # output only the bridge's concept-node assembly computes (the
        # persist-refresh watermark shape). Re-ask for the bridge rendering.
        retry = _network_source(request, defer_single_scan=False)
        if retry is not None and retry.bridge is not None:
            merged = _emit_bridge(request, retry.bridge)
            if merged is not None:
                return merged
    if request.conditions is None:
        return _cross_component_source(request)
    unfiltered = plan_source(
        _unconditioned(
            request,
            _requested_concepts(request),
            depth=request.depth,
            require_full=request.require_full,
            arm_local=request.arm_local,
        )
    )
    if unfiltered is not None and not _filters_a_partial_derivation(
        request, unfiltered
    ):
        return SelectNode(
            output_concepts=request.outputs,
            input_concepts=unfiltered.output_concepts,
            environment=request.environment,
            parents=[unfiltered],
            conditions=request.conditions.conditional,
        )
    return None
