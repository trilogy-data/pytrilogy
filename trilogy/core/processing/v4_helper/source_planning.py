"""Root datasource planning.

Turns the network search's chosen sources into StrategyNodes: scans each chosen
datasource, materializes derived connectors, completes partial bindings, and
merges the components. The search's verdict on a cover is final: no second
cover search runs behind it. What follows a decline is typed and narrow (the
lineage-related cross product, the unconditioned retry), never a re-search.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

from trilogy.constants import logger
from trilogy.core.enums import Derivation, Granularity, JoinType
from trilogy.core.graph_models import (
    datasource_has_aggregate_output,
    datasource_to_node,
)
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.functional_dependency import strict_fd_closure
from trilogy.core.processing import plan_trace
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    create_select_node_candidate,
    finalize_select_node,
)
from trilogy.core.processing.node_generators.select_node import (
    validate_query_is_resolvable,
)
from trilogy.core.processing.nodes import MergeNode, SelectNode, StrategyNode
from trilogy.core.processing.v4_helper.condition_injection import condition_row_args
from trilogy.core.processing.v4_helper.network_build import build_source_network
from trilogy.core.processing.v4_helper.network_model import SearchResult, SourceNetwork
from trilogy.core.processing.v4_helper.projection import widen_projection
from trilogy.core.processing.v4_helper.source_bridge import (
    _bridge_answers,
    _bridge_concepts,
    _bridge_plan,
    _bridge_scanned,
    _defers_to_direct,
    _drop_redundant_subset_sources,
    _is_constant,
    _keep_addresses,
    _keeps_node,
)
from trilogy.core.processing.v4_helper.source_bridge_scan import _bridge_concept_nodes
from trilogy.core.processing.v4_helper.source_connectors import (
    _derived_connector_nodes,
    _split_connector_aliases,
)
from trilogy.core.processing.v4_helper.source_finer_rollup import (
    _finer_filter_rollup_source,
    _plan_complete_where_source,
)
from trilogy.core.processing.v4_helper.source_holders import (
    _gates_a_pending_partial,
    _mark_grouped_at_source,
    _read_holders,
)
from trilogy.core.processing.v4_helper.source_merge import (
    _elements_of,
    _lineage_connected,
    _merge_component_sources,
    _solution_join_keys,
    _terminal_components,
)
from trilogy.core.processing.v4_helper.source_request import (
    BridgePlan,
    SourceRequest,
    _conditional,
    _requested_concepts,
    _scan,
    _unconditioned,
    _usable_outputs,
)
from trilogy.core.processing.v4_helper.source_search import (
    _direct_source,
    _memoized_search,
    _no_join_axis,
    _plan_coalescing_axis,
    _search_concepts_for_bridge,
    _trace_search,
    _verdict_key,
)
from trilogy.core.processing.v4_helper.source_summary_rows import (
    _filters_a_partial_derivation,
    _inject_rollup_edges,
    _join_keys,
    _merged,
    _relation_pairs,
    _relation_rollup_source,
    _resummed,
    _star_merge,
    _summary_row_args,
    _summary_row_scan,
)
from trilogy.utility import unique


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
    # That scan's node, when it is a summary `_direct_source` must read.
    source: str | None = None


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


def _summary_pick(network: SourceNetwork, node: str) -> str | None:
    """The search's scan, handed to `_direct_source` only when it is a summary:
    the select's scoring is not aggregate aware and may re-choose a finer scan
    for it (a `complete where` partition), but elsewhere it weighs reuse the
    search does not."""
    datasource = network.candidates[node].datasource
    if isinstance(datasource, BuildDatasource) and datasource_has_aggregate_output(
        datasource
    ):
        return node
    return None


def _cached_decision(verdict: str) -> NetworkDecision | None:
    """Replay a recorded verdict: `none`, or `defer`/`defer_partial` with the
    scan's node after a `|`."""
    if verdict == "none":
        return None
    kind, _, source = verdict.partition("|")
    return NetworkDecision(
        bridge=None,
        searched=True,
        partial_terminals=kind == "defer_partial",
        source=source or None,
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
        source = _summary_pick(network, solution.sources[0])
        kind = "defer_partial" if partial else "defer"
        verdicts[verdict_key] = f"{kind}|{source or ''}"
        return NetworkDecision(
            bridge=None,
            searched=True,
            partial_terminals=partial,
            source=source,
        )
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


def _plan_relation_rollup(request: SourceRequest) -> StrategyNode | None:
    """The summary's rows joined to the DISTINCT pairs of each list's keys and
    the targets it relates them to, then summed to the requested grain
    (`Cover.distinct_pairs_resum_exact`), under a WHERE on the summary's key
    (`Cover.filtered_relation_resum_exact`). LEFT, as the tree plan joins an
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
        + [
            c
            for c in condition_row_args(request.conditions)
            if c.granularity != Granularity.SINGLE_ROW
        ]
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
    # a WHERE on the key keeps whole summary rows, each with all its pairs
    joined = _star_merge(
        scan,
        spokes,
        environment,
        request.depth,
        conditions=_conditional(request),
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
            direct = _direct_source(request, accept_partial, decision.source)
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
