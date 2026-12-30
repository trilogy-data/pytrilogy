"""One group holding a statement's rows, its region domains' among them, the
WHERE's only host.

A region domain and the solid row stream unite below each aggregate the region
feeds. Several aggregates pair at FINAL through the rows they group, and the
unfiltered domain holds pairs the WHERE rejected (the region and climate of a
city it dropped). This group unites the rows once, under the WHERE, and the
aggregates and FINAL read it (`joined_rows` does so for joined rowsets).
"""

from collections.abc import Collection, Iterable
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    strict_fd_determines,
    strict_fd_determines_all,
)
from trilogy.core.models.keyspace import Keyspace, Region

from .constants import FINAL_NODE_ID, EdgeKind
from .edges import EdgeMap, add_edge, remove_edge
from .extent_ownership import aggregates_nothing_on
from .joined_rows import mint_rows_group
from .models import GroupAttrs, GroupBucket, JoinedRows


@dataclass(frozen=True)
class _Stream:
    """The statement's aggregates, the region domains beside them, and the
    columns FINAL pairs them on: what the select shows and they group by."""

    group_graph: nx.DiGraph
    buckets: dict[str, GroupBucket]
    aggregates: list[str]
    domains: list[str]
    shown: frozenset[str]
    keyspace: Keyspace
    environment: BuildEnvironment

    @property
    def paired(self) -> frozenset[str]:
        return self.shown.union(
            *(self.buckets[g].grain_components for g in self.aggregates)
        )

    def pairs_through_rows(self) -> bool:
        """FINAL reads the rows beside the aggregates: to pair two of them, or
        for a column the one there is does not group by."""
        return len(self.aggregates) > 1 or any(
            self.shown - self.buckets[g].grain_components for g in self.aggregates
        )

    @property
    def counts(self) -> bool:
        return any(
            (concept := self.environment.concepts.get(member)) is not None
            and concept.zero_on_empty
            for g in self.aggregates
            for member in self.buckets[g].primary_members
        )

    def keeps_groups_whole(self, gates: Collection[str]) -> bool:
        """Every gate has a value per group of every aggregate, and the groups
        fix what the select shows: FINAL tests each group once, and no row
        under it is needed. A count is: without them it reads the region's."""
        return (
            bool(gates)
            and not self.counts
            and all(
                {self.buckets[gate].grain_components for gate in gates} == {grain}
                and grain <= self.shown
                and strict_fd_determines_all(self.environment, grain, self.shown)
                for grain in (self.buckets[g].grain_components for g in self.aggregates)
            )
        )

    @property
    def unsplit(self) -> list[Region]:
        """The live regions with no domain: their rows come in on the solid
        scan."""
        split = {self.buckets[d].extent_spans for d in self.domains}
        return [
            r for r in self.keyspace.live_regions if r.spans and r.spans not in split
        ]

    def on_solid_rows(self) -> frozenset[str]:
        """The columns of the unsplit regions."""
        return frozenset(
            a
            for a in self.keyspace.keys_by_address
            if any(self.keyspace.carried_on(a, r) for r in self.unsplit)
        )

    def shows(self, region: Region) -> bool:
        """A column FINAL pairs on holds the region's rows: a total alone
        counts a region the select shows nothing of."""
        return any(self.keyspace.held_on(a, region) for a in self.paired)

    def tested_apart(self, gates: Iterable[str]) -> bool:
        """The WHERE tests an unsplit region's rows by a group they are not in:
        on the scan, a region of no city reads as the trees of no city, whose
        NULL `pop` group a gate by `pop` has a value for."""
        return any(
            not self.keyspace.held_on(key, region)
            for region in self.unsplit
            if self.shows(region)
            for gate in gates
            for key in self.buckets[gate].grain_components - {ALL_ROWS_ADDRESS}
        )

    def enters(self, domain: str) -> bool:
        """The domain's rows are rows of the answer and of every aggregate."""
        region = self.keyspace.region_of(self.buckets[domain].extent_spans)
        return (
            region is not None
            and self.shows(region)
            and all(
                self.group_graph.has_edge(domain, g) or self._blind(g, region)
                for g in self.aggregates
            )
        )

    def _blind(self, gid: str, region: Region) -> bool:
        """`gid` aggregates nothing of the region, in groups a column the
        region holds tells from the solid rows' (a customer with no order is
        not in the group of the orders with a NULL bucket)."""
        bucket, environment = self.buckets[gid], self.environment
        grain = bucket.grain_components
        return all(
            aggregates_nothing_on(
                environment.concepts[m], region, self.keyspace, environment
            )
            for m in bucket.primary_members
        ) and (
            grain <= {ALL_ROWS_ADDRESS}
            or any(
                self.keyspace.held_on(a, region)
                and (a in grain or strict_fd_determines(environment, grain, a))
                for a in self.paired
            )
        )

    def totals_beside(
        self, gates: Collection[str], conditions: list[BuildWhereClause]
    ) -> bool:
        """One total over all rows, of nothing the domains hold, each domain
        filtering its own rows: it pairs with them on nothing
        (`where code = 'Y' select code, count(id) by *`)."""
        tested = {a.address for c in conditions for a in c.row_arguments}
        regions = [
            self.keyspace.region_of(self.buckets[d].extent_spans) for d in self.domains
        ]
        return (
            not gates
            and len(self.aggregates) == 1
            and self.buckets[self.aggregates[0]].grain_components <= {ALL_ROWS_ADDRESS}
            and all(r and self._blind(self.aggregates[0], r) for r in regions)
            and all(tested <= {*self.buckets[d].primary_members} for d in self.domains)
        )

    def one_fact(self, solid: Iterable[str]) -> bool:
        """An aggregated value's keys fix every solid column: two facts joined
        row by row multiply (a customer's orders by their returns)."""
        members = {m for p in solid for m in self.buckets[p].primary_members}
        arguments = {
            argument.address
            for g in self.aggregates
            for m in self.buckets[g].primary_members
            for argument in self.environment.concepts[m].concept_arguments
        }
        return any(
            strict_fd_determines_all(
                self.environment, self.keyspace.keys_of(a), members
            )
            for a in arguments
        )


@dataclass(frozen=True)
class _Feeds:
    """What the host reads: the row groups, and the WHERE's aggregates."""

    rows: list[str]
    gates: list[str]


def _feeds(stream: _Stream) -> _Feeds | None:
    """None where the rows are not one stream every aggregate shares: a
    total may scan its own, and a derived value beside the aggregates reads
    the solid rows alone, being NULL on a region's."""
    graph, buckets = stream.group_graph, stream.buckets
    parents = {p for g in stream.aggregates for p in graph.predecessors(g)}
    gates = {p for p in parents if buckets[p].label == "@condition"}
    solid = parents - gates - set(stream.aggregates) - set(stream.domains)
    if (
        len(solid) != 1
        or any(buckets[p].derivation != Derivation.ROOT for p in solid)
        or not stream.one_fact(solid)
    ):
        return None
    rows = solid | set(stream.domains)
    readers = {reader for p in rows for reader in graph.successors(p)}
    if readers - {*gates, *stream.aggregates, FINAL_NODE_ID}:
        return None
    return _Feeds(sorted(rows), sorted(gates))


def _stream_of(
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    mandatory_list: list[BuildConcept],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> _Stream:
    unlabeled = {gid: b for gid, b in buckets.items() if not b.label}
    return _Stream(
        group_graph,
        buckets,
        sorted(g for g, b in unlabeled.items() if b.derivation == Derivation.AGGREGATE),
        sorted(g for g, b in unlabeled.items() if b.extent_spans),
        frozenset(c.address for c in mandatory_list if not c.is_aggregate),
        keyspace,
        environment,
    )


def host_region_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> str | None:
    """Mint the host between the rows and every aggregate over them. Returns
    its id, or None where an aggregate needs rows of its own."""
    stream = _stream_of(group_graph, buckets, mandatory_list, keyspace, environment)
    if (
        not conditions
        or not stream.domains
        or not stream.pairs_through_rows()
        or not all(stream.enters(d) for d in stream.domains)
        or (feeds := _feeds(stream)) is None
        or stream.keeps_groups_whole(feeds.gates)
        or stream.totals_beside(feeds.gates, conditions)
        or stream.tested_apart(feeds.gates)
    ):
        return None
    held = [
        environment.concepts[a] for p in feeds.rows for a in buckets[p].primary_members
    ]
    host = mint_rows_group(
        group_graph,
        attrs,
        buckets,
        frozenset(BuildGrain.from_concepts(held, environment=environment).components),
        JoinedRows.HOST,
        "|".join(feeds.rows),
    )
    attrs[host].solid_region_columns = stream.on_solid_rows()
    for parent, kind in (
        *((p, EdgeKind.LINEAGE) for p in feeds.rows),
        *((p, EdgeKind.CONSTRAINT) for p in feeds.gates),
    ):
        add_edge(group_graph, group_edges, parent, host, kind)
        for reader in (*stream.aggregates, FINAL_NODE_ID):
            if group_graph.has_edge(parent, reader):
                remove_edge(group_graph, group_edges, parent, reader)
    for aggregate in stream.aggregates:
        add_edge(group_graph, group_edges, host, aggregate, EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, host, FINAL_NODE_ID, EdgeKind.MERGE)
    return host
