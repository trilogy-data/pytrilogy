"""One group holding a scoped rowset join's rows, the WHERE's only host.

Under a `union`/`subset` join of rowsets the WHERE filters the joined rows:
an aggregate over that population computes over the passing rows, and FINAL
shows exactly them. Placed on the aggregate alone, the WHERE leaves FINAL to
rebuild the joined rows from the unfiltered rowsets, which pads back rows it
rejected. This group joins the rowsets once, under the WHERE, and both the
aggregate and FINAL read it. Without such an aggregate FINAL is that join
already, and no group is minted.

A WHERE aggregate over the joined rows (`min(r.v0) by t.city`) reads them
unfiltered: a second group joins the rowsets for it, and the host filters
that join. At the joined rows' own grain the aggregate holds one row per
joined row, and the host reads the rows through it.
"""

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build import BuildRowsetItem, BuildWhereClause
from trilogy.core.models.build_environment import BuildEnvironment

from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS, DepthLabel, EdgeKind
from .edges import EdgeMap, add_edge, remove_edge
from .models import GroupAttrs, GroupBucket

ROWSET_PREFIX = "rowset:"
HOST_PREFIX = "joined_rows:"
PADDED_PREFIX = "padded_rows:"


def is_joined_rows(gid: str) -> bool:
    return f":{HOST_PREFIX}" in gid


def is_padded_rows(gid: str) -> bool:
    return f":{PADDED_PREFIX}" in gid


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
    """Select-phase aggregates over a joined rowset's rows, and windows
    numbering them: under the host they group the rows the WHERE kept."""
    rowsets = frozenset(boundaries)
    return sorted(
        gid
        for gid, b in buckets.items()
        if not b.label
        and (
            (b.derivation in GROUPING_DERIVATIONS and bool(b.populations & rowsets))
            or (
                b.derivation == Derivation.WINDOW
                and any(group_graph.has_edge(p, gid) for p in boundaries.values())
            )
        )
    )


def _needs_joined_rows(
    bucket: GroupBucket, filtering: frozenset[str], boundaries: dict[str, str]
) -> bool:
    """An aggregate over rows of two joined rowsets, or of one under a WHERE
    reading another (`sum(r.v1) by *` under `t.w0 is null`): its rows exist
    only on the join. Without one, each side filters its own rows."""
    read = bucket.populations & frozenset(boundaries)
    return bucket.derivation != Derivation.WINDOW and (
        len(read) >= 2 or bool(filtering - read)
    )


def _filtering_rowsets(
    read: set[str],
    conds: list[str],
    buckets: dict[str, GroupBucket],
    rowsets: frozenset[str],
) -> frozenset[str]:
    """The joined rowsets the WHERE reads: by column, or through an aggregate
    over their rows."""
    direct = {_rowset_of(a) for a in read}
    return rowsets & frozenset(direct.union(*(buckets[g].populations for g in conds)))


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


def _with_mates(
    addresses: frozenset[str], relations: list[frozenset[str]]
) -> frozenset[str]:
    return addresses.union(*(r for r in relations if r & addresses))


def _row_grain(
    bucket: GroupBucket,
    relations: list[frozenset[str]],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The rowset's row grain in its own columns; empty where a grain key is
    neither shown nor a join key (rows per `tree_id`, shown only filtered): no
    key on the joined rows fixes its rows."""
    rowset = bucket.discriminator.removeprefix(ROWSET_PREFIX)
    keys = [a for r in relations for a in r if _rowset_of(a) == rowset]
    shown: dict[str, str] = {}
    grain: set[str] = set()
    for address in [*bucket.primary_members, *keys]:
        lineage = environment.concepts[address].lineage
        if isinstance(lineage, BuildRowsetItem):
            shown[lineage.content.address] = address
            grain |= lineage.rowset.select.grain.components
    if not grain <= shown.keys():
        return frozenset()
    return frozenset(shown[c] for c in grain)


def _holds_a_row_per_joined_row(
    cond: GroupBucket,
    boundaries: list[GroupBucket],
    relations: list[frozenset[str]],
    environment: BuildEnvironment,
) -> bool:
    covered = _with_mates(cond.grain_components, relations)
    return all(
        (grain := _row_grain(b, relations, environment))
        and grain <= covered
        and all(_carried(m, covered, environment) for m in b.primary_members)
        for b in boundaries
    )


def _carried(
    address: str, covered: frozenset[str], environment: BuildEnvironment
) -> bool:
    """An aggregate passes a column through only where its grain keys it: a
    rowset's own key column (`t.city`, no keys) it would drop."""
    if address in covered:
        return True
    keys = environment.concepts[address].keys
    return keys is not None and bool(keys) and keys <= covered


def _side_rows(
    side: str,
    conds: list[str],
    buckets: dict[str, GroupBucket],
    relations: list[frozenset[str]],
    environment: BuildEnvironment,
) -> str:
    """A WHERE aggregate over one side's rows at that side's own grain holds a
    row per side row: the host reads the side through it, not twice."""
    rowset = buckets[side].discriminator.removeprefix(ROWSET_PREFIX)
    return next(
        (
            g
            for g in conds
            if buckets[g].populations == {rowset}
            and _holds_a_row_per_joined_row(
                buckets[g], [buckets[side]], relations, environment
            )
        ),
        side,
    )


def _mint(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    grain: frozenset[str],
    prefix: str,
    boundaries: dict[str, str],
) -> str:
    bucket = GroupBucket(
        depth_label=DepthLabel.D0,
        derivation=Derivation.BASIC,
        grain_components=grain,
        discriminator=prefix + "|".join(sorted(boundaries)),
    )
    gid = bucket.group_id
    group_graph.add_node(gid)
    attrs[gid] = GroupAttrs.from_bucket(bucket)
    buckets[gid] = bucket
    return gid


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
    read = {c.address for clause in conditions for c in clause.row_arguments}
    conds = _condition_groups(buckets, read)
    joined_conds = [
        g for g in conds if len(buckets[g].populations & frozenset(boundaries)) >= 2
    ]
    filtering = _filtering_rowsets(read, conds, buckets, frozenset(boundaries))
    barriers = _barriers(group_graph, buckets, boundaries)
    if not any(_needs_joined_rows(buckets[g], filtering, boundaries) for g in barriers):
        return None
    grain = frozenset().union(
        *(buckets[g].grain_components for g in boundaries.values())
    )
    relations = environment.scoped_join_relations()
    rows = list(boundaries.values())
    if joined_conds:
        padded = _mint(group_graph, attrs, buckets, grain, PADDED_PREFIX, boundaries)
        for parent in rows:
            add_edge(group_graph, group_edges, parent, padded, EdgeKind.LINEAGE)
        for cond in joined_conds:
            for parent in rows:
                if group_graph.has_edge(parent, cond):
                    remove_edge(group_graph, group_edges, parent, cond)
            add_edge(group_graph, group_edges, padded, cond, EdgeKind.LINEAGE)
        # one at the joined rows' grain holds a row per joined row: the host
        # reads the joined rows through it rather than pairing it back
        sides = [buckets[g] for g in boundaries.values()]
        per_row = [
            g
            for g in joined_conds
            if _holds_a_row_per_joined_row(buckets[g], sides, relations, environment)
        ]
        rows = per_row[:1] or [padded]
    else:
        rows = [_side_rows(g, conds, buckets, relations, environment) for g in rows]
    hid = _mint(group_graph, attrs, buckets, grain, HOST_PREFIX, boundaries)
    for parent in rows:
        add_edge(group_graph, group_edges, parent, hid, EdgeKind.LINEAGE)
    for parent in conds:
        if parent not in rows:
            add_edge(group_graph, group_edges, parent, hid, EdgeKind.CONSTRAINT)
    for barrier in barriers:
        for parent in [*boundaries.values(), *conds]:
            if group_graph.has_edge(parent, barrier):
                remove_edge(group_graph, group_edges, parent, barrier)
        add_edge(group_graph, group_edges, hid, barrier, EdgeKind.LINEAGE)
    add_edge(group_graph, group_edges, hid, FINAL_NODE_ID, EdgeKind.MERGE)
    return hid
