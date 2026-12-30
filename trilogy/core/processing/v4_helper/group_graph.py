"""Stage 2: collapse the concept graph into compatible-concept groups and
append a single FINAL sink.

Pipeline:
    assign groups via per-derivation grouping rules ->
    partition the root demand by reader (`root_partition`) ->
    carry grain keys -> wire group-level lineage edges ->
    inject condition clauses -> color edges by pre/post-condition phase ->
    attach FINAL sink

The assignment pass is one uniform loop: each derivation's rule in
`group_rules.GROUPING_RULES` produces its buckets. The rule decides whether
to merge by equality (the default, keying on `(depth_label, grain)`) or by
some other relation (BASIC merges by grain subset; ROOT collapses to a
single bucket). No derivation is privileged in the orchestrator.

Each step lives in its own module: the concept sets (`group_graph_sets`),
the elected reads (`group_graph_reads`), the settled input contracts
(`group_graph_contracts`), the materialized buckets (`group_graph_buckets`)
and the placed conditions (`group_graph_conditions`), over the shared
reads in `group_graph_base`."""

from collections.abc import Sequence

from trilogy.core import graph as nx
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import (
    BuildEnvironment,
)
from trilogy.core.models.keyspace import Keyspace

from .constants import (
    EdgeKind,
)
from .edges import (
    EdgeMap,
    edge_kind,
)
from .group_graph_base import (
    Demand,
    _GroupGraphInputs,
    _scoped_axis_mates,
)
from .group_graph_buckets import _materialized_groups
from .group_graph_conditions import _placed_conditions
from .group_graph_contracts import _settle_contracts
from .group_graph_reads import _elect_and_apply_reads
from .models import (
    ConceptAttrs,
    GroupAttrs,
)
from .projection import (
    rollup_padded_keys,
)


def statement_demand(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    keyspace: Keyspace,
) -> Demand:
    # Members of an authored join-axis equality whose collapsed side keeps
    # its computed lineage as a first-class node (the concept graph's
    # RELATION edges). These relations join above a computation, so the
    # axis members must surface as group outputs and the FINAL merge grain:
    # the same edges that drove the root-side partition.
    relation_edge_members = frozenset(
        concept_attrs[n].address
        for u, v in concept_graph.edges
        if edge_kind(concept_edges, u, v) == EdgeKind.RELATION
        for n in (u, v)
    )
    return Demand(
        concept_graph=concept_graph,
        concept_edges=concept_edges,
        concept_attrs=concept_attrs,
        mandatory_list=mandatory_list,
        environment=environment,
        rollup_padded=rollup_padded_keys(environment),
        scoped_axis_mates=_scoped_axis_mates(environment),
        relation_edge_members=relation_edge_members,
        keyspace=keyspace,
    )


def build_group_graph(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    *,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    staged_conditions: list[BuildWhereClause] | None = None,
    keyspace: Keyspace,
) -> tuple[nx.DiGraph, EdgeMap, dict[str, GroupAttrs]]:
    """Collapse compatible concepts into groups and append a single FINAL sink.

    Returns the topology graph, its typed `group_edges` metadata map, and a
    side-table of typed per-group attributes keyed by group id.

    Grouping is delegated to per-derivation rules in `group_rules.py`:
    most derivations group by equality on `(depth_label, grain)`; ROOT
    collapses to one bucket; BASIC merges by grain subset/equality.
    """
    condition_arg_addresses = _mark_condition_args(
        concept_graph, concept_attrs, conditions
    )
    stmt = _GroupGraphInputs(
        concept_graph,
        concept_edges,
        concept_attrs,
        conditions,
        mandatory_list,
        environment,
        datasources,
        staged_conditions,
        keyspace,
        statement_demand(
            concept_graph,
            concept_edges,
            concept_attrs,
            mandatory_list,
            environment,
            keyspace,
        ),
        condition_arg_addresses,
    )
    built = _materialized_groups(stmt)
    sets = _elect_and_apply_reads(stmt, built)
    condition_group_ids = _placed_conditions(stmt, built, sets)
    _settle_contracts(stmt, built, sets, condition_group_ids)
    return built.graph, built.edges, built.attrs


def _mark_condition_args(
    concept_graph: nx.DiGraph,
    concept_attrs: dict[str, ConceptAttrs],
    conditions: list[BuildWhereClause],
) -> frozenset[str]:
    """Flag the WHERE's row args and aggregate gate keys; return the row args."""
    # Roots reconverge into one row stream not only at the SELECT projection but
    # also at the WHERE: a filter row-arg is a join target the same way an
    # output is. Folding the condition row-args into the convergence set lets
    # `partition_roots` co-source a filter root that descends from a remote
    # model (joined to the SELECT's roots only through an intermediate fact)
    # with the SELECT roots, so the bridge planner sees them in one request
    # and discovers the connector instead of cross-joining ON 1=1 at the FINAL
    # merge. Component-gated in `partition_roots`, so this only unions roots
    # already weakly-connected (via the condition's constraint edge).
    condition_arg_addresses = frozenset(
        arg.address for clause in conditions for arg in clause.row_arguments
    )
    gate_key_addresses = frozenset(
        k
        for clause in conditions
        for arg in clause.row_arguments
        if arg.is_aggregate and arg.grain is not None
        for k in arg.grain.components
    )
    for node in concept_graph.nodes:
        if concept_attrs[node].address in condition_arg_addresses:
            concept_attrs[node].where_row_arg = True
        if concept_attrs[node].address in gate_key_addresses:
            concept_attrs[node].where_gate_key = True
    return condition_arg_addresses
