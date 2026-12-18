"""A plan front: the materialized roots one graph build plans from, and its
key."""

from collections.abc import Sequence

from trilogy.core.enums import Derivation
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_utility import combine_where_clauses
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import filter_finer_row_args
from trilogy.core.processing.utility import walk_lineage
from trilogy.core.processing.v4_helper import V4History, build_concept_graph
from trilogy.core.processing.v4_helper.materialized_rollups import (
    _coarse_rolls_up,
    _total_rolls_up,
)
from trilogy.core.processing.v4_helper.materialized_scan import _exactly_materialized
from trilogy.core.processing.v4_helper.models import PlanFront, PlanFrontKey
from trilogy.core.processing.v4_node_generators.rowset_witness import statement_keyspace


def scan_filtered_roots(
    mandatory_list: list[BuildConcept],
    materialized_roots: frozenset[str],
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Materialized aggregate roots read under a WHERE finer than their own
    grain: the WHERE must apply on their scan (`ConceptAttrs.scan_filtered`)."""
    where = combine_where_clauses(conditions)
    if where is None or not materialized_roots:
        return frozenset()
    return frozenset(
        concept.address
        for concept in walk_lineage(
            mandatory_list, descend=lambda c: c.address not in materialized_roots
        )
        if concept.address in materialized_roots
        and concept.derivation == Derivation.AGGREGATE
        and filter_finer_row_args(where, concept.grain, environment.concepts)
    )


def coarse_rolled_roots(
    mandatory_list: list[BuildConcept],
    materialized_roots: frozenset[str],
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    unions: Sequence[BuildUnionDatasource],
) -> frozenset[str]:
    """The roots `materialized_root_addresses` took by `_coarse_rolls_up` alone
    (`ConceptAttrs.coarse_rolled`); a root it took by an exact or total read
    keeps its own bucket."""
    target_grain = BuildGrain.from_concepts(mandatory_list)
    where = combine_where_clauses(conditions)
    return frozenset(
        c.address
        for c in mandatory_list
        if c.address in materialized_roots
        and not _exactly_materialized(
            c, target_grain, where, environment, datasources, unions
        )
        and not _total_rolls_up(c, False, where, environment, datasources, unions)
        and _coarse_rolls_up(
            c,
            False,
            mandatory_list,
            target_grain,
            where,
            environment,
            datasources,
            unions,
        )
    )


def plan_front_key(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str],
    staged_conditions: list[BuildWhereClause] | None,
) -> PlanFrontKey:
    return (
        id(environment),
        tuple(c.address for c in mandatory_list),
        str(conditions),
        str(staged_conditions or []),
        tuple(sorted(materialized_roots)),
    )


def plan_front(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    history: V4History,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str],
    staged_conditions: list[BuildWhereClause] | None,
) -> PlanFront:
    """The plan's concept graph and keyspace. A rowset body's was built
    already, for the rowset's witness: its plan takes that one."""
    key = plan_front_key(
        mandatory_list, environment, conditions, materialized_roots, staged_conditions
    )
    if (cached := history.plan_fronts.pop(key, None)) is not None:
        return cached
    concept_graph, concept_attrs, concept_edges = build_concept_graph(
        mandatory_list,
        environment,
        conditions,
        materialized_roots,
        staged_conditions=staged_conditions,
        datasources=g.scope.datasources,
        scan_filtered_roots=scan_filtered_roots(
            mandatory_list, materialized_roots, conditions, environment
        ),
        coarse_rolled_roots=coarse_rolled_roots(
            mandatory_list,
            materialized_roots,
            conditions,
            environment,
            g.scope.datasources,
            [
                ds
                for ds in g.datasources.values()
                if isinstance(ds, BuildUnionDatasource)
            ],
        ),
    )
    keyspace = statement_keyspace(
        concept_attrs, mandatory_list, environment, conditions, history, g.scope
    )
    return PlanFront(concept_graph, concept_attrs, concept_edges, keyspace)
