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

from collections.abc import Mapping

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    joined_fd_closure,
    strict_fd_closure,
)
from trilogy.core.models.build.lineage import BuildRowsetItem

from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS, DepthLabel, EdgeKind
from .edges import EdgeMap, add_edge, remove_edge
from .models import GroupAttrs, GroupBucket, JoinedRows


def joined_rows_group(
    groups: Mapping[str, GroupBucket] | Mapping[str, GroupAttrs],
    role: JoinedRows = JoinedRows.HOST,
) -> str | None:
    return next((gid for gid, g in groups.items() if g.joined_rows == role), None)


def _joined_rowsets(environment: BuildEnvironment) -> frozenset[str]:
    """Rowsets a `union`/`subset` join pads: one whose keys coalesce or
    substitute, never a global `merge`."""
    graph = environment.domain_graph
    padded = graph.padded_members() | graph.subset_hosts()
    return frozenset(
        environment.rowsets_of(
            a
            for relation in environment.scoped_join_relations()
            if relation <= padded
            for a in relation
        )
    )


def _boundaries(
    buckets: dict[str, GroupBucket], rowsets: frozenset[str]
) -> dict[str, str]:
    return {
        b.boundary: gid
        for gid, b in buckets.items()
        if b.boundary is not None and b.boundary in rowsets and not b.label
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
    bucket: GroupBucket,
    filtering: frozenset[str],
    boundaries: dict[str, str],
    environment: BuildEnvironment,
) -> bool:
    """An aggregate over rows of two joined rowsets, or of one under a WHERE
    reading another (`sum(r.v1) by *` under `t.w0 is null`): its rows exist
    only on the join. A group keyed by another rowset's column, or by a join
    key, reads that rowset's rows too (`count(r.city) by t.species` counts 0
    on a species `r` pads). Without one, each side filters its own rows."""
    keys = _with_mates(bucket.grain_components, environment.scoped_join_relations())
    read = (bucket.populations | environment.rowsets_of(keys)) & frozenset(boundaries)
    if bucket.derivation == Derivation.WINDOW:
        # a window ranks the rows the WHERE kept: one that reads another
        # rowset filters them only on the joined rows (208609)
        return bool(filtering - read)
    return len(read) >= 2 or bool(filtering - read)


def _filtering_rowsets(
    read: set[str],
    conds: list[str],
    buckets: dict[str, GroupBucket],
    rowsets: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The joined rowsets the WHERE reads: by column, or through an aggregate
    over their rows."""
    direct = environment.rowsets_of(read)
    return rowsets & frozenset(direct.union(*(buckets[g].populations for g in conds)))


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
    """The rowset's row identity; empty where a key of it is neither shown
    nor a join key (rows per `tree_id`, shown only filtered): no key on the
    joined rows fixes its rows."""
    held = set(bucket.primary_members).union(*relations)
    lineage = next(
        (
            c.lineage.rowset
            for a in bucket.primary_members
            if isinstance((c := environment.concepts[a]).lineage, BuildRowsetItem)
        ),
        None,
    )
    if lineage is None:
        return frozenset()
    identity = {c.address for c in environment.rowset_row_identity(lineage)}
    return frozenset(identity) if identity <= held else frozenset()


def _holds_a_row_per_joined_row(
    cond: GroupBucket,
    boundaries: list[GroupBucket],
    relations: list[frozenset[str]],
    environment: BuildEnvironment,
) -> bool:
    """An aggregate at the rowsets' own row grain passes through the columns
    that grain determines: one that drops a column (`t.city` beside rows per
    `t.tree_id` it does not fix) holds no row of it. One side's rows alone
    hold no padding, so there a column fixes its side's join key too."""
    covered = _with_mates(cond.grain_components, relations)
    closure = joined_fd_closure if len(boundaries) > 1 else strict_fd_closure
    carried = covered | closure(environment, cond.grain_components)
    return all(
        (grain := _row_grain(b, relations, environment))
        and grain <= covered
        and carried.issuperset(b.primary_members)
        for b in boundaries
    )


def _side_rows(
    side: str,
    conds: list[str],
    buckets: dict[str, GroupBucket],
    relations: list[frozenset[str]],
    environment: BuildEnvironment,
) -> str:
    """A WHERE aggregate over one side's rows at that side's own grain holds a
    row per side row: the host reads the side through it, not twice."""
    rowset = buckets[side].boundary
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


def mint_rows_group(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    grain: frozenset[str],
    role: JoinedRows,
    reads: str,
) -> str:
    bucket = GroupBucket(
        depth_label=DepthLabel.D0,
        derivation=Derivation.BASIC,
        grain_components=grain,
        discriminator=f"{role.value}:{reads}",
        joined_rows=role,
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
    read = {c.address for clause in conditions for c in clause.row_arguments}
    conds = _condition_groups(buckets, read)
    joined_conds = [
        g for g in conds if len(buckets[g].populations & frozenset(boundaries)) >= 2
    ]
    filtering = _filtering_rowsets(
        read, conds, buckets, frozenset(boundaries), environment
    )
    barriers = _barriers(group_graph, buckets, boundaries)
    if not any(
        _needs_joined_rows(buckets[g], filtering, boundaries, environment)
        for g in barriers
    ):
        return None
    grain = frozenset().union(
        *(buckets[g].grain_components for g in boundaries.values())
    )
    relations = environment.scoped_join_relations()
    rows = list(boundaries.values())
    joined = "|".join(sorted(boundaries))
    if joined_conds:
        padded = mint_rows_group(
            group_graph, attrs, buckets, grain, JoinedRows.PADDED, joined
        )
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
    hid = mint_rows_group(group_graph, attrs, buckets, grain, JoinedRows.HOST, joined)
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
