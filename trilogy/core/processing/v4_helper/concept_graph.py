"""Stage 1: walk every mandatory concept (and condition input) back to its
roots and produce a DAG of concept-level lineage + d1->d0 constraint edges.

For each concept added, an upstream-fetcher (dispatched on
`concept.derivation`) decides what additional concepts the input CTE for
this node must contain. The default fetcher returns
`lineage.concept_arguments`, the parents the expression directly consumes.
Specialized fetchers (AGGREGATE, FILTER, WINDOW, SUBSELECT) add
row-identity concepts that aren't visible from the lineage walk alone:
property keys, grain components, partition keys. Everything the fetcher
returns gets an `EdgeKind.LINEAGE` edge: an aggregate's grain keys aren't
optional metadata, they're what keeps row identity intact through the SUM.

The walk adds each concept in `concept_graph_walk`, its grains come from
`concept_graph_grains`, condition sources are backfilled by
`concept_graph_backfill` and a hub's alternatives resolved by
`concept_graph_alternatives`; `concept_graph_base` holds the walk state
and the node names every step shares."""

from collections import defaultdict
from collections.abc import Sequence

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines

from .concept_graph_aggregates import (
    _constrain_aggregates_by_root_conditions,
    _feed_scalars_beside_rows,
    _host_outputs_on_row_preserving_aggregates,
)
from .concept_graph_alternatives import resolve_alternatives
from .concept_graph_backfill import _backfill_condition_edges
from .concept_graph_base import _Walk
from .concept_graph_conditions import (
    _graph_walk,
    _staged_condition_labels,
    _walk_conditions,
)
from .concept_graph_existence import (
    _add_constraint_edges,
    _add_existence_edges,
    _atom_uses,
    _mark_existence_only,
    _sink_ids,
    _walk_existence_sources,
)
from .concept_graph_relations import (
    _add_rowset_handle_relations,
    _unsourced_relation_mates,
    _walk_collapsed_relation_origins,
)
from .concept_graph_walk import _add_concept
from .edges import EdgeMap
from .models import ConceptAttrs


def _stamp_determining_key_roots(
    attrs: dict[str, ConceptAttrs], environment: BuildEnvironment
) -> None:
    """Record, on each ROOT the query reads without naming its keys, the KEY
    roots of the same scope that jointly determine it.

    Root bucketing co-sources a property with its declared key, which is one FD
    step. `state` beside `(item, ticket)` hangs off the fact through
    `customer -> address`, none of which the query names, so without the chain
    it reads as unrelated to the fact and is scanned alone, keyless."""
    roots_by_label: dict[str, list[ConceptAttrs]] = defaultdict(list)
    for node_attrs in attrs.values():
        if node_attrs.derivation == Derivation.ROOT:
            roots_by_label[node_attrs.label].append(node_attrs)
    for roots in roots_by_label.values():
        present = {root.address for root in roots}
        keys = sorted(root.address for root in roots if root.purpose == Purpose.KEY)
        for root in roots:
            if root.keys & present:
                continue
            kept = [key for key in keys if key != root.address]
            if not kept or not strict_fd_determines(
                environment, set(kept), root.address
            ):
                continue
            for key in list(kept):
                rest = [k for k in kept if k != key]
                if rest and strict_fd_determines(environment, set(rest), root.address):
                    kept = rest
            root.determining_key_roots = frozenset(kept)


def build_concept_graph(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str] = frozenset(),
    staged_conditions: list[BuildWhereClause] | None = None,
    *,
    datasources: Sequence[BuildDatasource],
    scan_filtered_roots: frozenset[str] = frozenset(),
    coarse_rolled_roots: frozenset[str] = frozenset(),
) -> tuple[nx.DiGraph, dict[str, ConceptAttrs], EdgeMap]:
    """Build the concept-level DAG. Constraint edges (d1->d0) record the
    invariant that filter inputs must be available above any row-shape barrier
    that consumes their filtered output.

    ``datasources`` are the scope's bindings this graph is built over: the
    reference graph's for a plan, the bindings as authored for the pin-heal
    that decides them.

    A ROWSET concept is walked as a leaf (no lineage edges) by `_add_concept`:
    its inner select is a self-contained sub-query planned recursively by
    `gen_rowset`, so the inner lineage never enters this graph and the outer
    query's BASIC groups stay independent of any rowset's internal BASICs
    (which `partition_basics_by_signature` would otherwise bucket together,
    forming a group-level cycle through the rowset)."""
    walk = _graph_walk(
        mandatory_list,
        environment,
        conditions,
        materialized_roots,
        datasources,
        scan_filtered_roots,
    )
    graph, edges, attrs = walk.graph, walk.edges, walk.attrs
    # Outer SELECT: blank-phase label "".
    for concept in mandatory_list:
        _add_concept(concept, walk)
    _host_outputs_on_row_preserving_aggregates(mandatory_list, walk)
    staged_labels = _staged_condition_labels(conditions, staged_conditions)
    _walk_conditions(conditions, staged_labels, walk)
    # Unreferenced rowset-handle key-group mates of demanded members (see
    # `_unsourced_relation_mates`): without a node here the mate's rowset never
    # enters the plan and the relation axis collapses to one side's domain.
    for mate in _unsourced_relation_mates(mandatory_list, conditions, environment):
        _add_concept(mate, walk)
    if environment.scoped_join_key_groups:
        _walk_collapsed_relation_origins(mandatory_list, conditions, walk)
        _add_rowset_handle_relations(mandatory_list, conditions, walk)
    # A ROWSET concept stays a leaf in the outer graph (see `_add_concept`):
    # its inner select is a self-contained sub-query that `gen_rowset` plans
    # recursively through v4's own `search_concepts`, so the inner lineage
    # never enters the outer concept/group graph (an inner walk here would
    # miss the inner HAVING and multiselect arms).
    _walk_existence_sources(walk)

    # Collapse pseudonym hubs to a single arm now: after every `_add_concept`
    # call (so all hubs exist) but before the constraint/existence EDGE passes
    # below, which must see the winning origin node exactly as substitution would
    # have left it. Sinks anchor hub-sink remapping and protect demanded nodes
    # from the losing-arm prune.
    sink_ids = _sink_ids(mandatory_list, conditions, staged_labels, walk)
    resolve_alternatives(
        graph, edges, attrs, environment, walk.datasource_addresses, sink_ids
    )
    _stamp_determining_key_roots(attrs, environment)

    uses = _atom_uses(conditions)
    _mark_existence_only(mandatory_list, uses, sink_ids, walk)
    for n in graph.nodes:
        if attrs[n].address in scan_filtered_roots:
            attrs[n].scan_filtered = True
        if attrs[n].address in coarse_rolled_roots:
            attrs[n].coarse_rolled = True
    nodes_by_scope_phase = _add_constraint_edges(uses.row_args, walk)
    _constrain_aggregates_by_root_conditions(walk, uses.row_args)
    _feed_scalars_beside_rows(mandatory_list, walk, conditions)
    _add_existence_edges(uses.existence_pairs, staged_labels, walk)
    _backfill_condition_edges(
        mandatory_list, nodes_by_scope_phase.get(("", True), []), uses, walk
    )
    _stamp_datasource_bindings(walk)
    return graph, attrs, edges


def _joined_datasources(
    datasources: Sequence[BuildDatasource],
) -> dict[str, frozenset[str]]:
    """Each datasource's component under joins on shared keys."""
    joins = nx.Graph()
    for ds in datasources:
        joins.add_node(ds.identifier)
        for out in ds.output_concepts:
            if out.purpose == Purpose.KEY:
                joins.add_edge(ds.identifier, f"key~{out.address}")
    names = {ds.identifier for ds in datasources}
    return {
        name: frozenset(component & names)
        for component in nx.connected_components(joins)
        for name in component & names
    }


def _stamp_datasource_bindings(walk: _Walk) -> None:
    """Stamp ROOT-leaf nodes with the datasources binding them, so
    `partition_roots` can relate two roots that share a physical row stream
    even when the demanded lineage graph never connects them (a fact FK
    column beside a fact property, each consumed only by its own rename)."""
    binding_map: dict[str, set[str]] = defaultdict(set)
    columns: dict[str, frozenset[str]] = {}
    for ds in walk.datasources:
        columns[ds.identifier] = frozenset(o.address for o in ds.output_concepts)
        for out in ds.output_concepts:
            binding_map[out.address].add(ds.identifier)
    joined = _joined_datasources(walk.datasources)
    for n in walk.graph.nodes:
        node_attrs = walk.attrs[n]
        bound_concept = walk.environment.concepts.get(node_attrs.address)
        if bound_concept is not None and bound_concept.lineage is not None:
            continue
        bindings = set(binding_map.get(node_attrs.address, set()))
        for pseudonym in node_attrs.pseudonyms:
            bindings |= binding_map.get(pseudonym, set())
        if bindings:
            node_attrs.datasource_bindings = frozenset(bindings)
            node_attrs.datasource_columns = frozenset().union(
                *(columns[b] for b in bindings)
            )
            node_attrs.joined_datasources = frozenset().union(
                *(joined[b] for b in bindings)
            )
