"""v4 discovery: a staged planner with explicit phase boundaries.

    Stage 1 (concept_graph): walk lineage from the mandatory list and
    conditions back to roots, producing a per-concept DAG with depth labels
    (d0/d1/d*) and typed row/existence edges. This is concept demand only.

    Stage 2 (group_graph): collapse compatible concepts into groups that can
    be sourced together, inject filter clauses at the furthest-upstream group
    that can serve them, compute group IO, and append a FINAL sink.

    Stage 3 (strategy_builder + source_planning): materialize each group in
    topological order. ROOT groups pick concrete datasource plans here; other
    groups dispatch to their derivation generators.

    Stage 4 (_assemble_final_node): zip the materialized groups into the final
    query node, carrying join keys only as needed and deduping to the requested
    output grain.

The stage implementations live in `v4_helper/`; the per-derivation node
builders (including the nested-select constructs: rowset, multiselect, union
TVF) live in `v4_node_generators/`. This file is just the public API and
the search's recursion; the materialized-root pre-pass is
`v4_helper/materialized_roots` and one graph build is `v4_helper/front_build`.
"""

from trilogy.constants import logger
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing import plan_trace
from trilogy.core.processing.disconnected_errors import raise_if_filter_disconnected
from trilogy.core.processing.discovery_utility import LOGGER_PREFIX, depth_to_prefix
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.v4_helper import (
    FINAL_NODE_ID,
    ROW_SHAPE_BARRIER_DERIVATIONS,
    BuildInfo,
    V4History,
)
from trilogy.core.processing.v4_helper.front_build import (
    _build_from_graph,
    _own_construct_build,
    _summary_fallbacks,
    _trace_fallback,
)
from trilogy.core.processing.v4_helper.materialized_roots import (
    materialized_root_addresses,
)
from trilogy.core.processing.v4_helper.placement_base import planning_a_set

__all__ = [
    "FINAL_NODE_ID",
    "ROW_SHAPE_BARRIER_DERIVATIONS",
    "BuildInfo",
    "V4History",
    "append_existence_check",
    "search_concepts",
]


def append_existence_check(
    node: StrategyNode,
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    where: BuildWhereClause,
    history: V4History,
    conditions: BuildWhereClause | None = None,
) -> None:
    """Source each `x in (<set>)` RHS of `where` as an independent subselect and
    wire it onto `node` as an existence parent. Idempotent: a set already among
    the node's inputs/existence concepts is skipped.

    Used for HAVING-derived membership, which is planned after the output tree
    (a WHERE membership gets its existence edges inside the concept graph).

    Each subselect is gated for connectivity first. It is an independent
    resolution scope, so its concepts (with any FILTER's hidden condition
    concepts surfaced) must be connected on their own; otherwise the feeder
    plans as a cross join and the membership silently filters nothing. The gate
    has to run up front: the planner will happily assemble such a cross join
    rather than fail, so there is no unresolvable result to diagnose after.

    Rowset islanding stays ON here, unlike the WHERE-membership pre-gate in
    `query_processor`. A HAVING membership filters the statement's OUTPUTS, so
    its subselect reads rowset outputs across the boundary, where the rowset
    is genuinely opaque and islanding IS the diagnostic. A WHERE-scope RHS is
    resolved against the base model instead, where a key that happens to be a
    rowset output is a legitimate join-back and islanding false-positives."""
    if not where.existence_arguments:
        return
    already_sourced = {c.address for c in node.input_concepts} | {
        c.address for c in node.existence_concepts
    }
    for subselect in where.existence_arguments:
        if not subselect:
            continue
        if all(x.address in already_sourced for x in subselect):
            logger.info(
                f"{LOGGER_PREFIX} existence clause inputs already found {[str(c) for c in subselect]}"
            )
            continue
        logger.info(
            f"{LOGGER_PREFIX} fetching existence clause inputs {[str(c) for c in subselect]}"
        )
        raise_if_filter_disconnected(list(subselect), environment, graph)
        # A HAVING-derived membership subselect (`conditions` set) is this
        # query's own post-aggregation semijoin: the query WHERE must be
        # pushed pre-aggregate into its aggregate inputs, exactly as it is on
        # the output path, else the membership recomputes the aggregate over
        # the unfiltered universe and its value never matches the filtered
        # output. A user `x in (select ...)` RHS is an independent set (no
        # conditions) and stays unfiltered.
        with planning_a_set():
            parent = search_concepts(
                mandatory_list=[*subselect],
                history=history,
                environment=environment,
                depth=0,
                g=graph,
                conditions=[conditions] if conditions else [],
            ).strategy_node
        assert parent, "Could not resolve existence clause"
        node.add_parents([parent])
        logger.info(f"{LOGGER_PREFIX} found {[str(c) for c in subselect]}")
        node.add_existence_concepts([*subselect])


def first_materialized_roots(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    g: ReferenceGraph,
) -> frozenset[str]:
    """The roots a plan tries first (`_search_concepts` falls back without
    them when they do not combine)."""
    return materialized_root_addresses(
        mandatory_list,
        environment,
        conditions,
        g.scope.datasources,
        [ds for ds in g.datasources.values() if isinstance(ds, BuildUnionDatasource)],
    )


def _search_concepts(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    depth: int,
    g: ReferenceGraph,
    history: V4History,
    conditions: list[BuildWhereClause],
    complete_partials: bool,
    staged_conditions: list[BuildWhereClause] | None = None,
    shown_totals: frozenset[str] = frozenset(),
    read_stored: bool = True,
) -> BuildInfo:
    # A top-level multiselect (merge/align) isn't a single source graph; its
    # arms are independent sub-plans joined on the alignment concept. Resolve
    # each arm through v4 and stitch them, rather than trying to source both
    # arms' columns from one (unjoinable) root scan.
    own = _own_construct_build(
        mandatory_list, environment, depth, g, history, conditions
    )
    if own is not None:
        return own
    # Prefer a precomputed/summary datasource for any demanded aggregate it
    # materializes at grain. If treating those as roots can't be sourced (the
    # summary doesn't combine with the rest of the query), fall back to the
    # derive-from-base plan: try the direct source first.
    materialized_roots = (
        first_materialized_roots(mandatory_list, environment, conditions, g)
        if read_stored
        else frozenset()
    )
    info = _build_from_graph(
        mandatory_list,
        environment,
        g,
        history,
        conditions,
        materialized_roots,
        complete_partials,
        staged_conditions,
        depth=depth,
        shown_totals=shown_totals,
    )
    if not materialized_roots or info.strategy_node is not None:
        return info
    for roots in _summary_fallbacks(materialized_roots, environment):
        _trace_fallback(materialized_roots, roots, info)
        info = _build_from_graph(
            mandatory_list,
            environment,
            g,
            history,
            conditions,
            roots,
            complete_partials,
            staged_conditions,
            depth=depth,
            shown_totals=shown_totals,
        )
        if info.strategy_node is not None:
            break
    return info


def search_concepts(
    mandatory_list: list[BuildConcept],
    history: V4History,
    environment: BuildEnvironment,
    depth: int,
    g: ReferenceGraph,
    conditions: list[BuildWhereClause] | None = None,
    complete_partials: bool = True,
    staged_conditions: list[BuildWhereClause] | None = None,
    shown_totals: frozenset[str] = frozenset(),
    read_stored: bool = True,
) -> BuildInfo:
    """Run the v4 planner against `mandatory_list` under `conditions`. Cached
    per `(mandatory_list, conditions)` via `history`.

    ``staged_conditions`` carries the statement's ordered `then where` stages
    (address-aligned with the combined `conditions` clause); earlier stages'
    row atoms become input filters on later stages' cross-row computations.

    The network search prices partial bindings per binding. ``complete_partials``
    controls whether requested partial keys are subsequently completed against
    their authoritative datasources. ``shown_totals`` are the totals whose one
    row FINAL keeps whatever ``conditions`` leave. Without ``read_stored`` no
    summary is read: every aggregate is computed."""
    conditions = conditions or []
    hist = history.get_build_history(
        search=mandatory_list,
        conditions=conditions,
        complete_partials=complete_partials,
        staged_conditions=staged_conditions,
        shown_totals=shown_totals,
        read_stored=read_stored,
    )
    if hist is not False:
        logger.info(
            f"{depth_to_prefix(depth)}{LOGGER_PREFIX} Returning search node from "
            f"history ({'exists' if hist is not None else 'does not exist'}) for "
            f"{[c.address for c in mandatory_list]}"
        )
        assert isinstance(hist, BuildInfo)
        if plan_trace.active():
            plan_trace.record(
                "returned from history",
                plan_trace.HistoryHitStep(
                    concepts=plan_trace.addresses(mandatory_list),
                    conditions=[plan_trace.expression(c) for c in conditions],
                    exists=hist.strategy_node is not None,
                ),
            )
        return hist

    result = _search_concepts(
        mandatory_list,
        environment,
        depth=depth,
        g=g,
        history=history,
        conditions=conditions,
        complete_partials=complete_partials,
        staged_conditions=staged_conditions,
        shown_totals=shown_totals,
        read_stored=read_stored,
    )
    # a node may be mutated after being cached; always store a copy
    history.build_to_history(
        mandatory_list,
        result.copy(),
        conditions=conditions,
        complete_partials=complete_partials,
        staged_conditions=staged_conditions,
        shown_totals=shown_totals,
        read_stored=read_stored,
    )
    return result
