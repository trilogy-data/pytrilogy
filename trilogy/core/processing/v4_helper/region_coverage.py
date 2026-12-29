"""The WHERE covers the rows a region adds.

A region domain's rows reach FINAL directly, or through the groups that read
them. FINAL takes them from groups past every atom, or tests the atom itself.
One rule (`_gaps_at_final`) holds for every way an atom is placed: it reads the
hosts, never the reason. Placement asks it whether FINAL is a host; then the
edges of the groups FINAL needs nothing of go. FINAL is assembled from the edges
left and nothing else, so no later step pairs an untested row in."""

from collections.abc import Collection, Iterable
from dataclasses import dataclass, replace

from trilogy.core import graph as nx
from trilogy.core.models.build.condition_null_proofs import gather_non_null_proofs
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import build_fd_determines_all

from .constants import FINAL_NODE_ID, EdgeKind
from .edges import EdgeMap, edge_kind, remove_edge
from .models import GroupBucket
from .placement_base import ConditionPlacement, PlacementReason, _emits_group_by

_ROW_EDGES = frozenset({EdgeKind.LINEAGE, EdgeKind.MERGE})


def untested_groups(
    domains: Iterable[str],
    hosts: Collection[str],
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    spared: Collection[tuple[str, str]] = (),
) -> set[str]:
    """The groups below FINAL holding rows of `domains` none of `hosts` tested,
    along every row edge but the `spared` ones."""
    stack = [gid for gid in domains if gid not in hosts]
    seen = set(stack)
    while stack:
        gid = stack.pop()
        for succ in group_graph.successors(gid):
            if (
                succ not in seen
                and succ not in hosts
                and succ != FINAL_NODE_ID
                and (gid, succ) not in spared
                and edge_kind(group_edges, gid, succ) in _ROW_EDGES
            ):
                seen.add(succ)
                stack.append(succ)
    return seen


def _edges_past_hosts(
    atom: BoolExpr,
    hosts: Collection[str],
    domains: Collection[str],
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
) -> set[tuple[str, str]]:
    """The edges handing a domain's rows past a host that holds them, to a group
    testing nothing.
    A host reads them all through the value its atom tests (`up_name` of every
    customer, for `up_name in <set>`), and an atom no NULL passes keeps no row
    without one."""
    args = {a.address for a in atom.row_arguments}
    if not args or not args <= gather_non_null_proofs(atom):
        return set()
    return {
        (domain, reader)
        for host in hosts
        if host != FINAL_NODE_ID
        for gate in group_graph.predecessors(host)
        if edge_kind(group_edges, gate, host) == EdgeKind.CONSTRAINT
        and args.issubset(buckets[gate].primary_members)
        for domain in nx.ancestors(group_graph, gate).intersection(domains)
        if set(buckets[domain].primary_members).issubset(buckets[host].primary_members)
        for reader in nx.descendants(group_graph, host).intersection(
            group_graph.successors(domain)
        )
        if reader not in {*hosts, FINAL_NODE_ID}
    }


def _hosts_by_atom(
    placements: Iterable[ConditionPlacement],
) -> list[tuple[BoolExpr, set[str]]]:
    hosts: dict[str, tuple[BoolExpr, set[str]]] = {}
    for placement in placements:
        atom = placement.atom
        hosts.setdefault(str(atom), (atom, set()))[1].update(placement.group_ids)
    return list(hosts.values())


def _tested_columns(
    gid: str,
    hosts: Collection[str],
    untested: Collection[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
) -> frozenset[str]:
    """What FINAL reads of `gid`'s rows past the hosts. Another group's column
    of the same name holds other rows: a total by city, not the cities it
    counts nothing of."""
    past = set(hosts).union(*(nx.descendants(group_graph, h) for h in hosts))
    readers = past & nx.descendants(group_graph, gid)
    return frozenset().union(
        *(
            {*buckets[g].primary_members, *buckets[g].grain_components}
            for g in readers.intersection(group_graph.predecessors(FINAL_NODE_ID))
            if g not in untested
        )
    )


def _final_reads(
    placements: Iterable[ConditionPlacement], outputs: frozenset[str]
) -> frozenset[str]:
    """What FINAL needs of its groups: the outputs, and the arguments of each
    atom it tests with the keys it pairs them on."""
    args = [
        arg
        for p in placements
        if FINAL_NODE_ID in p.group_ids
        for arg in p.atom.row_arguments
    ]
    return outputs.union((a.address for a in args), *(a.grain.components for a in args))


@dataclass(frozen=True)
class _Gap:
    """A group feeding FINAL rows of a region `atom` never tested, what the
    tested readers of them hold, and what FINAL needs beside that. A value the
    readers' columns fix is a lookup (`state` of a tested `user_id`): it adds no
    row."""

    atom: BoolExpr
    gid: str
    tested: frozenset[str]
    beside: frozenset[str]

    def looked_up(self, environment: BuildEnvironment) -> bool:
        return build_fd_determines_all(environment, self.tested, self.beside)


def _gaps_at_final(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
    placements: list[ConditionPlacement],
    outputs: frozenset[str],
) -> list[_Gap]:
    domains = [gid for gid, b in buckets.items() if b.extent_spans]
    if not domains:
        return []
    reads = _final_reads(placements, outputs)
    feeding = set(group_graph.predecessors(FINAL_NODE_ID))
    gaps: list[_Gap] = []
    for atom, hosts in _hosts_by_atom(placements):
        if FINAL_NODE_ID in hosts:
            continue
        spared = _edges_past_hosts(
            atom, hosts, domains, group_graph, group_edges, buckets
        )
        untested = untested_groups(domains, hosts, group_graph, group_edges, spared)
        for gid in sorted(untested & feeding):
            tested = _tested_columns(gid, hosts, untested, group_graph, buckets)
            beside = reads.intersection(buckets[gid].primary_members) - tested
            gaps.append(_Gap(atom, gid, tested, beside))
    return gaps


def with_final_hosts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
    placements: list[ConditionPlacement],
    outputs: frozenset[str],
    environment: BuildEnvironment,
) -> list[ConditionPlacement]:
    """`placements`, with each atom hosted at FINAL too where FINAL needs a row
    its hosts never met. FINAL cannot undo what a total summed:
    `_uncovered_grouping_placements` hosts the atom on that. A gate FINAL tests
    brings its own columns there, so what one atom needs is read again after
    each."""
    while True:
        uncovered = {
            str(gap.atom): gap.atom
            for gap in _gaps_at_final(
                group_graph, group_edges, buckets, placements, outputs
            )
            if not gap.looked_up(environment) and not _emits_group_by(gap.gid, buckets)
        }
        if not uncovered:
            return placements
        over_domain = {
            str(p.atom)
            for p in placements
            if p.reason is PlacementReason.FINAL_SPAN_DOMAIN
        }
        placements = [
            (
                replace(p, group_ids=(*p.group_ids, FINAL_NODE_ID))
                if p.reason is PlacementReason.FINAL_SPAN_DOMAIN
                and str(p.atom) in uncovered
                else p
            )
            for p in placements
        ] + [
            ConditionPlacement(
                atom, (FINAL_NODE_ID,), PlacementReason.FINAL_SPAN_DOMAIN
            )
            for key, atom in uncovered.items()
            if key not in over_domain
        ]


def read_tested_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
    placements: list[ConditionPlacement],
    outputs: frozenset[str],
    environment: BuildEnvironment,
) -> None:
    """Drop each edge handing a region's rows past a host that holds them, and
    FINAL's read of each group of untested rows it needs nothing of."""
    domains = [gid for gid, b in buckets.items() if b.extent_spans]
    for atom, hosts in _hosts_by_atom(placements):
        for edge in _edges_past_hosts(
            atom, hosts, domains, group_graph, group_edges, buckets
        ):
            remove_edge(group_graph, group_edges, *edge)
    for gap in _gaps_at_final(group_graph, group_edges, buckets, placements, outputs):
        if not gap.looked_up(environment):
            raise ValueError(
                f"[v4] FINAL reads {sorted(gap.beside)} off {gap.gid}, whose rows "
                f"the WHERE atom {gap.atom} never tested. This is a planner bug: "
                "the atom needs a host on them, or FINAL."
            )
        if not gap.beside and group_graph.has_edge(gap.gid, FINAL_NODE_ID):
            remove_edge(group_graph, group_edges, gap.gid, FINAL_NODE_ID)
