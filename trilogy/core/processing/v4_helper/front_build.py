"""One discovery's build from its concept graph, and the nested-select
constructs that own their build."""

import logging
from contextlib import nullcontext

from trilogy.constants import logger
from trilogy.core import graph as nx
from trilogy.core.enums import Granularity
from trilogy.core.exceptions import UnbuiltGroupException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRollupSelectLineage,
    BuildUnionSelectLineage,
)
from trilogy.core.processing import plan_trace
from trilogy.core.processing.discovery_utility import LOGGER_PREFIX, depth_to_prefix
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.v4_helper import (
    BuildInfo,
    V4History,
    build_group_graph,
    build_strategy_node,
)
from trilogy.core.processing.v4_helper.edges import EdgeMap
from trilogy.core.processing.v4_helper.materialized_scan import only_stored
from trilogy.core.processing.v4_helper.models import GroupAttrs, PlanFront
from trilogy.core.processing.v4_helper.plan_front import plan_front
from trilogy.core.processing.v4_helper.region_domains import (
    gated_out_spans,
    totalled_spans,
    undemanded_spans,
)
from trilogy.core.processing.v4_helper.strategy_common import under_span_scope
from trilogy.core.processing.v4_node_generators.multiselect import gen_multiselect
from trilogy.core.processing.v4_node_generators.rollup_select import gen_rollup_select
from trilogy.core.processing.v4_node_generators.union_select import gen_union_select


def _build_from_graph(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    history: V4History,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str],
    complete_partials: bool,
    staged_conditions: list[BuildWhereClause] | None = None,
    depth: int = 0,
    shown_totals: frozenset[str] = frozenset(),
) -> BuildInfo:
    with (
        plan_trace.plan_scope(
            f"plan: {', '.join(c.address for c in mandatory_list)}",
            depth,
            outputs=plan_trace.addresses(mandatory_list),
            conditions=[plan_trace.expression(c) for c in conditions],
        )
        if plan_trace.active()
        else nullcontext()
    ):
        return _build_from_graph_traced(
            mandatory_list,
            environment,
            g,
            history,
            conditions,
            materialized_roots,
            complete_partials,
            staged_conditions,
            depth,
            shown_totals,
        )


def _trace_request(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str],
    complete_partials: bool,
    staged_conditions: list[BuildWhereClause] | None,
) -> None:
    if not plan_trace.active():
        return
    plan_trace.record(
        "requested concepts",
        plan_trace.RequestStep(
            concepts=[plan_trace.concept(c) for c in mandatory_list],
            conditions=[plan_trace.expression(c) for c in conditions],
            staged_conditions=[
                plan_trace.expression(c) for c in staged_conditions or []
            ],
            materialized_roots=sorted(materialized_roots),
            complete_partials=complete_partials,
            span_scope=plan_trace.span_scope(environment.span_scope),
            environment=plan_trace.environment(environment, g.scope.datasources),
        ),
    )


def _trace_front(front: PlanFront, environment: BuildEnvironment, depth: int) -> None:
    """Record the front's concept graph and keyspace, and log a keyspace of
    more than one region."""
    keyspace = front.keyspace
    if plan_trace.active():
        plan_trace.record(
            "concept graph",
            plan_trace.ConceptGraphStep(
                graph=plan_trace.graph(
                    front.concept_graph, front.concept_edges, front.concept_attrs
                ),
                concepts=plan_trace.graph_concepts(environment, front.concept_attrs),
            ),
        )
    if len(keyspace.regions) > 1 and logger.isEnabledFor(logging.INFO):
        logger.info(
            "%s%s keyspace: %s",
            depth_to_prefix(depth),
            LOGGER_PREFIX,
            keyspace.describe(),
        )
    if plan_trace.active():
        plan_trace.record(
            "keyspace", plan_trace.KeyspaceStep(keyspace=plan_trace.keyspace(keyspace))
        )


def _trace_strategy(
    strategy_node: StrategyNode | None, unbuilt_reason: str | None
) -> None:
    if plan_trace.active():
        plan_trace.record(
            "strategy node",
            plan_trace.StrategyStep(
                node=plan_trace.strategy_node(strategy_node),
                unbuilt_reason=unbuilt_reason,
            ),
        )


def _statement_scope(
    front: PlanFront,
    conditions: list[BuildWhereClause],
    history: V4History,
    environment: BuildEnvironment,
) -> SpanScope:
    # a region nothing demands is not a row of the statement: no join of
    # this plan extends its spans
    asked = (front.keyspace, front.concept_attrs, environment)
    totalled = totalled_spans(*asked)
    return SpanScope(
        keyspace=front.keyspace,
        held=history.owned_spans,
        unextended=undemanded_spans(*asked) | totalled,
        totalled=totalled
        - gated_out_spans(totalled, conditions, front.keyspace, environment),
    )


def _graph_build_info(
    front: PlanFront,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    group_attrs: dict[str, GroupAttrs],
    strategy_node: StrategyNode | None,
    unbuilt_reason: str | None,
) -> BuildInfo:
    return BuildInfo(
        concept_graph=front.concept_graph,
        group_graph=group_graph,
        group_attrs=group_attrs,
        concept_attrs=front.concept_attrs,
        concept_edges=front.concept_edges,
        group_edges=group_edges,
        strategy_node=strategy_node,
        keyspace=front.keyspace,
        unbuilt_reason=unbuilt_reason,
    )


# named in `plan_trace._ORIGIN_ROOTS`: rename both together. The planning
# stages that record steps are called from here directly, so a step's origin
# path is the stage's own.
def _build_from_graph_traced(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    history: V4History,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str],
    complete_partials: bool,
    staged_conditions: list[BuildWhereClause] | None,
    depth: int,
    shown_totals: frozenset[str],
) -> BuildInfo:
    _trace_request(
        mandatory_list,
        environment,
        g,
        conditions,
        materialized_roots,
        complete_partials,
        staged_conditions,
    )
    front = plan_front(
        mandatory_list,
        environment,
        g,
        history,
        conditions,
        materialized_roots,
        staged_conditions,
    )
    _trace_front(front, environment, depth)
    group_graph, group_edges, group_attrs = build_group_graph(
        front.concept_graph,
        front.concept_edges,
        front.concept_attrs,
        conditions,
        mandatory_list,
        environment=environment,
        datasources=g.scope.datasources,
        staged_conditions=staged_conditions,
        keyspace=front.keyspace,
    )
    scope = _statement_scope(front, conditions, history, environment)
    strategy_node: StrategyNode | None = None
    unbuilt_reason: str | None = None
    # a rowset body planned mid-build recurses through here, so the outer
    # plan's scope is restored rather than cleared
    try:
        with under_span_scope(environment, scope):
            strategy_node = build_strategy_node(
                group_graph,
                group_edges,
                group_attrs,
                mandatory_list,
                environment,
                g,
                history,
                complete_partials=complete_partials,
                staged_conditions=staged_conditions,
                depth=depth,
                conditions=conditions,
                shown_totals=shown_totals,
            )
    except UnbuiltGroupException as exc:
        unbuilt_reason = str(exc)
    _trace_strategy(strategy_node, unbuilt_reason)
    return _graph_build_info(
        front, group_graph, group_edges, group_attrs, strategy_node, unbuilt_reason
    )


def _own_build_of(
    mandatory_list: list[BuildConcept],
    lineage_type: type[BuildMultiSelectLineage],
) -> BuildConcept | None:
    """The demanded concept whose `lineage_type` build produces EVERY mandatory
    concept, if any.

    A request that merely REFERENCES a member beside outer derivations (an
    ORDER BY carrying a grouped-away union column next to aggregates over the
    rowset) is NOT the construct's own build: intercepting it would stamp the
    outer outputs onto the union/merge node itself. The graph path plans that
    case with the construct as a boundary group instead."""
    for concept in mandatory_list:
        lineage = concept.lineage
        if not isinstance(lineage, lineage_type):
            continue
        covered = lineage.derived_concepts | {
            c.address for c in lineage.output_components
        }
        if all(c.address in covered for c in mandatory_list):
            return concept
    return None


def _combined_build_info(node: StrategyNode | None) -> BuildInfo:
    """Wrap a node the arm combiners built directly. They plan no concept or
    group graph (each arm is its own sub-plan), so the diagnostic graphs the
    stages normally populate are empty."""
    return BuildInfo(
        concept_graph=nx.DiGraph(),
        group_graph=nx.DiGraph(),
        group_attrs={},
        strategy_node=node,
    )


def _arms_stitched(
    kind: str, concept: BuildConcept, node: StrategyNode | None
) -> BuildInfo:
    if plan_trace.active():
        plan_trace.record(
            f"{kind} arms stitched: {concept.address}",
            plan_trace.ArmsStep(
                kind=kind, concept=concept.address, node=plan_trace.strategy_node(node)
            ),
        )
    return _combined_build_info(node)


def _own_construct_build(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    depth: int,
    g: ReferenceGraph,
    history: V4History,
    conditions: list[BuildWhereClause],
) -> BuildInfo | None:
    """The request built as a rollup, union or multiselect's own build, its
    arms stitched; None when it is none of them."""
    # A relational union TVF is a column-positional row stack (UNION), not a
    # key-join. Its lineage subclasses BuildMultiSelectLineage, so check it
    # first and route to the union combiner.
    rollup_concept = _own_build_of(mandatory_list, BuildRollupSelectLineage)
    if rollup_concept is not None:
        return _arms_stitched(
            "rollup",
            rollup_concept,
            gen_rollup_select(
                rollup_concept, mandatory_list, environment, depth, history
            ),
        )
    union_concept = _own_build_of(mandatory_list, BuildUnionSelectLineage)
    if union_concept is not None:
        return _arms_stitched(
            "union",
            union_concept,
            gen_union_select(
                union_concept,
                mandatory_list,
                environment,
                depth,
                g,
                history,
                conditions,
            ),
        )
    ms_concept = _own_build_of(mandatory_list, BuildMultiSelectLineage)
    if ms_concept is not None:
        return _arms_stitched(
            "multiselect",
            ms_concept,
            gen_multiselect(
                ms_concept, mandatory_list, environment, depth, g, history, conditions
            ),
        )
    return None


def _summary_fallbacks(
    materialized_roots: frozenset[str], environment: BuildEnvironment
) -> list[frozenset[str]]:
    """The summary roots to retry with, in order, when all of them failed."""
    concepts = {
        address: environment.concepts[address]
        for address in materialized_roots
        if address in environment.concepts
    }
    # without one that can only be read there is no plan
    kept = frozenset(a for a, c in concepts.items() if only_stored(c, environment))
    # a rolled total that cannot be placed costs only itself, not every
    # other summary read
    totals = frozenset(
        a for a, c in concepts.items() if c.granularity == Granularity.SINGLE_ROW
    )
    fallbacks = [(materialized_roots - totals) | kept, kept]
    return [
        roots
        for i, roots in enumerate(fallbacks)
        if roots != materialized_roots and roots not in fallbacks[:i]
    ]


def _trace_fallback(
    materialized_roots: frozenset[str], roots: frozenset[str], info: BuildInfo
) -> None:
    if plan_trace.active():
        plan_trace.record(
            "summary roots fallback",
            plan_trace.FallbackStep(
                dropped_roots=sorted(materialized_roots - roots),
                retry_roots=sorted(roots),
                unbuilt_reason=info.unbuilt_reason,
            ),
        )
