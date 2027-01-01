"""A source network's inputs: what each node emits, the probes it offers and
the columns it owes."""

from __future__ import annotations

from dataclasses import dataclass

from trilogy.core.enums import Granularity
from trilogy.core.graph_models import ReferenceGraph, is_concept_node, node_address
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    filter_finer_row_args,
    holds_every_kept_row,
    joined_condition_columns,
    source_rollup_concepts,
)
from trilogy.core.processing.node_generators.presence_probe import is_presence_probe
from trilogy.core.processing.v4_helper.network_coalescing import probe_owners
from trilogy.core.processing.v4_helper.network_model import datasource_identifiers
from trilogy.core.processing.v4_helper.projection import default_reads
from trilogy.utility import unique


def _emitted_addresses(graph: ReferenceGraph, node: str) -> set[str]:
    """Every address the scan can produce: stored columns plus values it can
    derive inline from complete columns (the graph already carries both as
    datasource edges)."""
    return {
        node_address(neighbor)
        for neighbor in graph.neighbors(node)
        if is_concept_node(neighbor)
    }


def rollup_concepts_by_node(
    terminals: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    deferred_conditions: BuildWhereClause | None = None,
) -> dict[str, list[BuildConcept]]:
    """Datasource node -> the requested rollable aggregates it rolls up to
    at THIS request's grain. The graph's own rollup edges were drawn at each
    metric's declared grain, so a summary at (origin, destination, date) never
    offers `flight_count` to a request at (origin, date) through them; only a
    per-request check sees that the dropped component is safe to sum away.
    The candidate binds them as non-stored columns; `_network_source` draws
    the same edges into the bridge graph so the emitter can attach them, and
    the scan / merge nodes apply the GROUP BY."""
    if not any(concept.is_aggregate for concept in terminals):
        return {}
    datasources = graph.scope.datasources
    target_grain = BuildGrain.from_concepts(terminals)
    # A filter FINER than the target grain splits the groups the roll would sum,
    # so the summary has to be filtered before it is aggregated. A binding says
    # only "this source can produce that address"; it cannot also say "and the
    # predicate must land on this scan", and the emitter routes the predicate on
    # its own -- to whichever source binds the filter column, which for a
    # property of another table's key is not this one. The roll then sums
    # unfiltered rows and joins them to a filtered fact scan, which both drops
    # the filter and fans the aggregate out. `_plan_finer_filter_rollup` is the
    # path that serves this shape safely, by PINNING one datasource that carries
    # the aggregate and the finer column together and pushing the filter into it.
    if any(
        filter_finer_row_args(clause, target_grain, environment.concepts)
        for clause in (conditions, deferred_conditions)
    ):
        return {}
    out: dict[str, list[BuildConcept]] = {}
    for node, datasource in graph.datasources.items():
        if not holds_every_kept_row(datasource, conditions):
            continue
        rolled = source_rollup_concepts(
            datasource=datasource,
            requested_concepts=terminals,
            concepts_by_address=environment.concepts,
            datasources=datasources,
            target_grain=target_grain,
            conditions=conditions,
            joined=True,
        )
        if rolled:
            out[node] = rolled
    return out


def owed_columns(
    datasource: BuildDatasource | BuildUnionDatasource,
    rolled: list[BuildConcept],
    environment: BuildEnvironment,
) -> dict[str, list[BuildConcept]]:
    """Each rolled `agg(x ? c)` -> the columns of `c` a lookup onto
    `datasource`'s rows must supply (`joined_condition_columns`)."""
    if not isinstance(datasource, BuildDatasource):
        return {}
    return {
        concept.address: unique(
            [r for c in columns for r in default_reads(c, environment) or [c]],
            "address",
        )
        for concept in rolled
        if (columns := joined_condition_columns(datasource, concept))
    }


def _probe_offers(
    graph: ReferenceGraph, emitted_by_node: dict[str, set[str]]
) -> dict[str, set[str]]:
    """Presence-probe address -> the datasource identifiers this GRAPH offers it
    off. Distinct from who may legitimately carry it: the graph's offer is what
    the search can actually select."""
    out: dict[str, set[str]] = {}
    for node, datasource in graph.datasources.items():
        if node not in emitted_by_node:
            continue
        for address in emitted_by_node[node]:
            if is_presence_probe(address):
                out.setdefault(address, set()).update(
                    datasource_identifiers(datasource)
                )
    return out


def terminal_addresses(terminals: list[BuildConcept]) -> list[str]:
    """Single-row / abstract-grain concepts join by cross product, never by a
    key, so they must not drive connectivity: sourcing them is a cross join the
    caller adds. The `__preql_internal` concepts are declared single-row, so
    this is also what keeps them out. A grand-total `agg(x ? c)` is sourced
    off a summary's rows, which a column of `c` may have to be joined onto
    (`ObligationKind.JOINED`), so it drives the search, and so does every
    rollable total read off the same rows beside it."""
    filtered = any(c.filtered_rollup is not None for c in terminals)
    return sorted(
        {
            concept.address
            for concept in terminals
            if concept.granularity != Granularity.SINGLE_ROW
            or (filtered and concept.rollup_signature is not None)
        }
    )


@dataclass(frozen=True)
class _NetworkInputs:
    """What every candidate of one request is labeled against: the requested
    addresses, each node's emitted set and rollups, the columns a rolled
    binding owes, the equivalence classes and the probe owners."""

    addresses: list[str]
    all_addresses: set[str]
    rollups: dict[str, list[BuildConcept]]
    owed_by_node: dict[str, dict[str, list[BuildConcept]]]
    owed_addresses: set[str]
    emitted_by_node: dict[str, set[str]]
    equivalence: dict[str, str]
    owners: dict[str, frozenset[str]]


def _emitted_by_node(
    graph: ReferenceGraph, rollups: dict[str, list[BuildConcept]]
) -> dict[str, set[str]]:
    # The one place a node's emitted set is derived; `_probe_offers` and
    # `_candidate_for` read it rather than re-walking the graph's neighbors
    # (three walks per node otherwise, and the graph does not change here).
    return {
        node: _emitted_addresses(graph, node)
        | {concept.address for concept in rollups.get(node, [])}
        for node in graph.datasources
        if node in graph
    }


def _network_inputs(
    terminals: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    deferred_conditions: BuildWhereClause | None,
) -> _NetworkInputs:
    addresses = terminal_addresses(terminals)
    all_addresses = set(addresses)
    rollups = rollup_concepts_by_node(
        terminals, environment, graph, conditions, deferred_conditions
    )
    owed_by_node = {
        node: owed
        for node, rolled in rollups.items()
        if (owed := owed_columns(graph.datasources[node], rolled, environment))
    }
    owed_addresses = {
        c.address for owed in owed_by_node.values() for cs in owed.values() for c in cs
    }
    all_addresses |= owed_addresses
    emitted_by_node = _emitted_by_node(graph, rollups)
    for node_emitted in emitted_by_node.values():
        all_addresses |= node_emitted
    equivalence = environment.address_roots(all_addresses, spellings=True)
    owners = probe_owners(
        environment,
        graph.scope.datasources,
        all_addresses,
        _probe_offers(graph, emitted_by_node),
        {
            identifier
            for node, datasource in graph.datasources.items()
            if node in graph
            for identifier in datasource_identifiers(datasource)
        },
    )
    return _NetworkInputs(
        addresses=addresses,
        all_addresses=all_addresses,
        rollups=rollups,
        owed_by_node=owed_by_node,
        owed_addresses=owed_addresses,
        emitted_by_node=emitted_by_node,
        equivalence=equivalence,
        owners=owners,
    )
