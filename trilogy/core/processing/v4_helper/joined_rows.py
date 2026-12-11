"""One group holding a scoped rowset join's rows, the WHERE's only host.

Under a `union`/`subset` join of rowsets the WHERE filters the joined rows:
an aggregate over that population computes over the passing rows, and FINAL
shows exactly them. Placed on the aggregate alone, the WHERE leaves FINAL to
rebuild the joined rows from the unfiltered rowsets, which pads back rows it
rejected. This group joins the rowsets once, under the WHERE, and both the
aggregate and FINAL read it. Without such an aggregate FINAL is that join
already, and no group is minted.
"""

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build import BuildWhereClause
from trilogy.core.models.build_environment import BuildEnvironment

from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS, DepthLabel, EdgeKind
from .edges import EdgeMap, add_edge, remove_edge
from .models import GroupAttrs, GroupBucket

ROWSET_PREFIX = "rowset:"
HOST_PREFIX = "joined_rows:"


def is_joined_rows(gid: str) -> bool:
    return f":{HOST_PREFIX}" in gid


def _rowset_of(address: str) -> str:
    return address.rpartition(".")[0]


def _joined_rowsets(environment: BuildEnvironment) -> frozenset[str]:
    """Rowsets a `union`/`subset` join pads: one whose keys coalesce or
    substitute, never a global `merge`."""
    graph = environment.domain_graph
    padded = graph.padded_members() | graph.subset_hosts()
    return frozenset(
        _rowset_of(a)
        for relation in environment.scoped_join_relations()
        if relation <= padded
        for a in relation
    )


def _boundaries(
    buckets: dict[str, GroupBucket], rowsets: frozenset[str]
) -> dict[str, str]:
    return {
        b.discriminator.removeprefix(ROWSET_PREFIX): gid
        for gid, b in buckets.items()
        if b.derivation == Derivation.ROWSET
        and not b.label
        and b.discriminator.removeprefix(ROWSET_PREFIX) in rowsets
    }


def _barriers(
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    boundaries: dict[str, str],
) -> list[str]:
    """Select-phase aggregates over the joined population (rows of two or more
    of the joined rowsets), and windows numbering those rows."""
    rowsets = frozenset(boundaries)
    return sorted(
        gid
        for gid, b in buckets.items()
        if not b.label
        and (
            (b.derivation in GROUPING_DERIVATIONS and len(b.populations & rowsets) >= 2)
            or (
                b.derivation == Derivation.WINDOW
                and any(group_graph.has_edge(p, gid) for p in boundaries.values())
            )
        )
    )


def _reads_joined_keys_alone(
    conditions: list[BuildWhereClause], environment: BuildEnvironment
) -> bool:
    """Each atom reads only `union` join keys: the joined key, present on
    every joined row, so each side filters its own rows by it before the join
    and no host is needed."""
    keys = environment.domain_graph.coalescing_relation_members()
    return all(
        {c.address for c in clause.row_arguments} <= keys for clause in conditions
    )


def _condition_groups(buckets: dict[str, GroupBucket], read: set[str]) -> list[str]:
    return sorted(
        gid
        for gid, b in buckets.items()
        if b.label == "@condition" and read & set(b.primary_members)
    )


def host_joined_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
) -> str | None:
    """Mint the host between the joined rowsets and every aggregate or
    window over their rows; FINAL reads it too. Returns its id, or None where
    FINAL is the joined rows already."""
    if not conditions:
        return None
    rowsets = _joined_rowsets(environment)
    boundaries = _boundaries(buckets, rowsets)
    if len(boundaries) < 2:
        return None
    if _reads_joined_keys_alone(conditions, environment):
        return None
    barriers = _barriers(group_graph, buckets, boundaries)
    if not any(buckets[g].derivation != Derivation.WINDOW for g in barriers):
        return None
    read = {c.address for clause in conditions for c in clause.row_arguments}
    conds = _condition_groups(buckets, read)
    # a WHERE aggregate over the joined rows reads them unfiltered: the host
    # cannot both feed it and apply it
    if any(len(buckets[g].populations & frozenset(boundaries)) >= 2 for g in conds):
        return None
    grain = frozenset().union(
        *(buckets[g].grain_components for g in boundaries.values())
    )
    host = GroupBucket(
        depth_label=DepthLabel.D0,
        derivation=Derivation.BASIC,
        grain_components=grain,
        discriminator=HOST_PREFIX + "|".join(sorted(boundaries)),
    )
    hid = host.group_id
    group_graph.add_node(hid)
    attrs[hid] = GroupAttrs.from_bucket(host)
    buckets[hid] = host
    for parent in boundaries.values():
        add_edge(group_graph, group_edges, parent, hid, EdgeKind.LINEAGE)
    for parent in conds:
        add_edge(group_graph, group_edges, parent, hid, EdgeKind.CONSTRAINT)
    for barrier in barriers:
        for parent in [*boundaries.values(), *conds]:
            if group_graph.has_edge(parent, barrier):
                remove_edge(group_graph, group_edges, parent, barrier)
        add_edge(group_graph, group_edges, hid, barrier, EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, hid, FINAL_NODE_ID, EdgeKind.MERGE)
    return hid
