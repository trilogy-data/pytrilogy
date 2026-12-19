"""The hosts a relation atom is placed on: the sides of a scoped join and
the groups read after a post-merge coalescing axis."""

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_null_proofs import padding_disjuncts
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines_all,
)
from trilogy.core.models.build.functions import (
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
)
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
)

from .constants import (
    FINAL_NODE_ID,
    NESTED_DEPTHS,
)
from .models import (
    GroupBucket,
)
from .placement_base import (
    _EMITS_GROUP_BY,
    ConditionPlacement,
    PlacementReason,
    _coalescing_scope,
    _emits_group_by,
    _is_global,
    _PlacementScope,
    _producer_groups,
    _reads_post_merge_axis,
)


def _at_final(atom: BoolExpr, reason: PlacementReason) -> ConditionPlacement:
    return ConditionPlacement(atom=atom, group_ids=(FINAL_NODE_ID,), reason=reason)


def _window_over_rows(gid: str, scope: "_PlacementScope") -> bool:
    """A window numbering rows by row values (`row_number() over (partition by
    city order by species)`): one over an aggregate, or at the grain of the
    select's own aggregates, numbers groups, which the aggregate's placement
    gates (187656)."""
    buckets = scope.buckets
    bucket = buckets[gid]
    if bucket.derivation != Derivation.WINDOW or any(
        _emits_group_by(g, buckets)
        and buckets[g].depth_label == bucket.depth_label
        and buckets[g].grain_components == bucket.grain_components
        and g in nx.ancestors(scope.host_graph, gid)
        for g in scope.main_lineage
    ):
        return False
    concepts = scope.environment.concepts
    return all(_numbers_rows(concepts.get(a), scope) for a in bucket.primary_members)


def _ranks_past_coalesced_key(
    gid: str, row_inputs: set[str], scope: "_PlacementScope"
) -> bool:
    """A window over an aggregate's groups under `union`, the atom on the
    coalesced join key: the key exists only past the merge, which the window
    reads, so the atom is its input filter (2553)."""
    bucket = scope.buckets[gid]
    return (
        bucket.derivation == Derivation.WINDOW
        and bool(row_inputs & scope.scoped_join_member_addresses)
        and _coalescing_scope(scope)
        and not row_inputs <= _partitions(bucket, scope.environment)
    )


def _reads_stored_aggregate(gid: str, scope: "_PlacementScope") -> bool:
    """A window over an aggregate a scan stores: no group gates its rows, so
    it hosts the gate even one reading a set (40037)."""
    concepts = scope.environment.concepts
    return any(
        isinstance(c, BuildConcept) and c.is_aggregate and _stored(c, scope)
        for a in scope.buckets[gid].primary_members
        if (concept := concepts.get(a)) is not None
        and isinstance(
            lineage := concept.lineage,
            (BuildNavigationWindowItem, BuildNumberingWindowItem),
        )
        for c in [*lineage.concept_arguments, *(o.expr for o in lineage.order_by)]
    )


def _numbers_rows(concept: BuildConcept | None, scope: "_PlacementScope") -> bool:
    lineage = concept.lineage if concept is not None else None
    return isinstance(
        lineage, (BuildNavigationWindowItem, BuildNumberingWindowItem)
    ) and not any(
        isinstance(c, BuildConcept) and c.is_aggregate and not _stored(c, scope)
        for c in [*lineage.concept_arguments, *(o.expr for o in lineage.order_by)]
    )


def _stored(concept: BuildConcept, scope: "_PlacementScope") -> bool:
    """An aggregate a scan serves (a summary's column): no group computes
    it, so none hosts the gate for the rows it sits on (40037)."""
    producers = _producer_groups({concept.address}, scope.buckets, scope.group_outputs)
    return bool(producers) and all(
        scope.buckets[g].derivation == Derivation.ROOT for g in producers
    )


def _grouping_barrier_host(
    candidates: list[str],
    dropped_hosts: list[str],
    row_inputs: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    row_windows: frozenset[str] = frozenset(),
    ranked: frozenset[str] = frozenset(),
) -> tuple[str, ...]:
    """The last groups at which the atom's inputs still exist as raw columns.

    A GROUP BY candidate downstream of EVERY dropped boundary host has the
    completion merge as its own input, so the coalesced axis is a real column
    there. Above it the axis is gone: a grouping group can only emit a column
    it groups by, and this one's grain excludes the inputs, so routing to FINAL
    makes FINAL demand an un-grouped column and the binder rejects the CTE
    (`by rollup` + a multi-key `subset join`).

    This is about column SURVIVAL, and so applies to any GROUP BY, standard or
    not. It is a different question from `nulls_grouping_keys` (which is about
    subtotal rows NULLing keys that do survive); rollup happens to fail both.

    ``dropped_hosts`` may be empty: an atom spanning two probe producers (`w.wk
    is not null or c.ck is not null`) is hostable at neither boundary alone, so
    nothing gets dropped and the only candidate left is the GROUP BY where both
    probes reconverge as raw columns. That group is still the right host: the
    `all(...)` below is vacuously true, and the GROUP BY / grain checks carry
    the decision on their own.

    A window over the joined rows (`row_windows`) is such a barrier too: it
    ranks the rows the WHERE kept, so the atom is its pre-window input filter
    (`Rowsets.window_ranks_kept_joined_rows`).

    Of several barriers, each one no other feeds: a coarser aggregate rolled
    up from a finer one's groups (`sum(t.w0) by r.v0` off `sum(t.w0)` at
    `r.v0, t.w0`) reads them filtered, and FINAL shows the finer one too
    (`Rollup.reaggregated_sum_is_partial`); two sibling aggregates over the
    joined rows each filter their own input.

    An aggregate whose groups a window numbers (`ranked`) is a barrier even
    where it groups by the atom's inputs: the window ranks every group, so
    the atom filters its input (`Rowsets.window_ranks_kept_groups`)."""
    barriers = [
        gid
        for gid in candidates
        if _is_barrier(
            gid, dropped_hosts, row_inputs, group_graph, buckets, row_windows, ranked
        )
    ]
    return tuple(
        gid for gid in barriers if not nx.ancestors(group_graph, gid) & set(barriers)
    )


def _ranked_aggregates(
    candidates: list[str],
    row_windows: frozenset[str],
    row_inputs: set[str],
    scope: "_PlacementScope",
) -> frozenset[str]:
    """The groups a window over an aggregate's groups reads. An atom on a join
    key too, under `union` as well: the window renders as its own CTE, so left
    to FINAL it filters the ranks, not the rows ranked (1891, 2553)."""
    buckets = scope.buckets
    return frozenset(
        p
        for gid in candidates
        if gid in buckets
        and buckets[gid].derivation == Derivation.WINDOW
        and gid not in row_windows
        and not row_inputs <= _partitions(buckets[gid], scope.environment)
        for p in scope.group_graph.predecessors(gid)
    )


def _partitions(bucket: GroupBucket, environment: BuildEnvironment) -> set[str]:
    """The columns every window of the group partitions by: a WHERE on them
    keeps or drops whole partitions, so ranks hold either side of it."""
    overs = [
        {c.address for c in lineage.over}
        for a in bucket.primary_members
        if (c := environment.concepts.get(a)) is not None
        and isinstance(
            lineage := c.lineage, (BuildNavigationWindowItem, BuildNumberingWindowItem)
        )
    ]
    return set.intersection(*overs) if overs else set()


def _is_barrier(
    gid: str,
    dropped_hosts: list[str],
    row_inputs: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    row_windows: frozenset[str],
    ranked: frozenset[str] = frozenset(),
) -> bool:
    ancestors = nx.ancestors(group_graph, gid)
    if gid in row_windows:
        return bool(dropped_hosts) and all(h in ancestors for h in dropped_hosts)
    bucket = buckets.get(gid)
    return (
        bucket is not None
        and bucket.derivation in _EMITS_GROUP_BY
        # a WHERE aggregate's input reads every row, whatever the WHERE keeps
        and bucket.depth_label not in NESTED_DEPTHS
        and (gid in ranked or not row_inputs <= set(bucket.grain_components))
        and all(host in ancestors for host in dropped_hosts)
    )


def _final_reads_unfiltered_aggregate(
    barriers: tuple[str, ...], group_graph: nx.DiGraph, buckets: dict[str, GroupBucket]
) -> bool:
    """An aggregate besides the barrier feeds FINAL: it read the joined
    rows the barrier never filtered, so a FINAL reapply filters its output,
    not its input (`count(r.city)` beside a `by *` total, under a WHERE on
    `r.v0`). A WHERE on the join key reaches it through either side."""
    return any(
        node not in barriers
        and node in buckets
        and buckets[node].derivation == Derivation.AGGREGATE
        for node in group_graph.predecessors(FINAL_NODE_ID)
    )


def _barrier_keyed_by_shown(
    barriers: tuple[str, ...],
    shown: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    scope: "_PlacementScope",
) -> bool:
    """A barrier grouped by every column FINAL shows and does not compute
    beside it: FINAL's rows are that barrier's, filtered already (202). Not
    under `union`, several barriers may do so between them, and determine a
    column of a side each was computed over: FINAL reads it as a lookup on
    their keys (24171, 1887). A side a barrier never read pads rows it never
    kept (88998). Under `union` one barrier holds FINAL's rows alone
    (`_looked_up_beside`), as `union` FULL-joins a side back (9315, 96).
    Ones grouped coarser (`by r.tag` beside `t.w0`) leave FINAL reading a
    side's unfiltered rows (122736)."""
    computing = [
        node
        for node in group_graph.predecessors(FINAL_NODE_ID)
        if node in buckets and buckets[node].derivation != Derivation.ROWSET
    ]
    computed = {a for node in computing for a in buckets[node].primary_members}
    read = shown - computed
    grains = [set(buckets[b].grain_components) for b in barriers]
    if any(read <= grain for grain in grains):
        return True
    if _coalescing_scope(scope):
        # a window beside the barriers ranks the sides' unfiltered rows (92125)
        return set(computing) <= set(barriers) and any(
            all(other <= grain for other in grains)
            and _looked_up_beside(read - grain, grain, buckets[b], scope)
            for b, grain in zip(barriers, grains)
        )
    grains = [_with_join_peers(g, scope.scoped_join_key_groups) for g in grains]
    if any(read <= grain for grain in grains):
        return True
    grouped = set().union(*grains)
    looked_up = _rowset_names(read - grouped, scope)
    return all(
        None not in looked_up and looked_up <= buckets[b].populations for b in barriers
    ) and build_fd_determines_all(scope.environment, grouped, read)


def _looked_up_beside(
    rest: set[str], grain: set[str], bucket: GroupBucket, scope: "_PlacementScope"
) -> bool:
    """Under `union`, each column FINAL reads past one barrier's grain is a
    lookup of a side that barrier was computed over, on that side's own keys
    in it (116492): a join key determines nothing across sides (117030 reads
    `r.city` off `t.city`). Every other barrier must be keyed within its
    grain: one keyed by a looked-up column joins FINAL through that side's
    unfiltered rows (9315: `min(t.w1) by t.w1`)."""
    names = _rowset_names(rest, scope)
    return (
        None not in names
        and names <= bucket.populations
        and all(
            build_fd_determines_all(
                scope.environment,
                _of_rowset(grain, name, scope),
                _of_rowset(rest, name, scope),
            )
            for name in names
        )
    )


def _of_rowset(
    addresses: set[str], name: str | None, scope: "_PlacementScope"
) -> set[str]:
    return {a for a in addresses if _rowset_names({a}, scope) == {name}}


def _with_join_peers(columns: set[str], join_groups: dict[str, set[str]]) -> set[str]:
    """`columns` and every key joined to one of them: FINAL reads a join's
    keys as one column (5613: `r.tag` beside a barrier grouped by `t.tag`)."""
    return columns.union(*(group for group in join_groups.values() if group & columns))


def _siblings_keyed_by_rows(
    barriers: tuple[str, ...],
    shown: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
) -> bool:
    """Every aggregate beside the barrier groups by each column the select
    shows, so its rows are the select's and the key WHERE reaches its input
    through either side; one grouped coarser (`max(r.v0) by t.w0` beside
    `r.v0`) read rows FINAL never filtered."""
    aggregates = [
        buckets[node]
        for node in group_graph.predecessors(FINAL_NODE_ID)
        if node not in barriers
        and node in buckets
        and buckets[node].derivation == Derivation.AGGREGATE
    ]
    computed = {a for bucket in aggregates for a in bucket.primary_members}
    computed |= {a for b in barriers for a in buckets[b].primary_members}
    return all(shown - computed <= bucket.grain_components for bucket in aggregates)


def _null_holds_at_final(
    scope: "_PlacementScope",
    row_inputs: set[str],
    barriers: tuple[str, ...],
    buckets: dict[str, GroupBucket],
    shown: set[str],
) -> bool:
    """An atom holding on NULL reads FINAL's rows as the joined rows under a
    coalescing (`union`) relation. Under `subset`, a join key or a presence
    probe reads them too, and so does an atom over the subset side's columns:
    FINAL joins it on its key, padded only where the joined rows pad it
    (`Rowsets.subset_side_null_test_holds`). Reapplied there it costs a join,
    so it is skipped where FINAL can bring back no row the barriers rejected:
    no kept side pads it and the barriers' grain determines every shown column.
    The superset side's holds only
    where every other side's shown column comes off the filtered rows
    (`superset_side_null_test_holds`)."""
    if _coalescing_scope(scope):
        return True
    graph = scope.environment.domain_graph
    supersets = {
        a for anchors in graph.declared_subset_anchors().values() for a in anchors
    }
    # a presence probe is NULL exactly where FINAL pads its side
    if bool(row_inputs) and (
        row_inputs <= supersets | scope.scoped_join_member_addresses
        or all(is_presence_probe(a) for a in row_inputs)
    ):
        return True
    names = _rowset_names(row_inputs, scope)
    # one rowset's columns alone, on a side of the join
    sides = scope.environment.rowset_relation_keys(names) if len(names) == 1 else set()
    if sides and not sides <= supersets:
        return _pads_kept_side(
            shown, names, supersets, scope, barriers, buckets
        ) or not shown <= (_barrier_closure(barriers, buckets, scope))
    # the superset side's own columns, every other side's shown off the
    # filtered rows: FINAL pads none of its rows back (54051). Past `by *`
    # totals alone FINAL's rows are the joined rows, which never pad that side
    # (`Rowsets.superset_side_null_test_holds`, 20230).
    others = {
        a
        for a in shown - scope.scoped_join_member_addresses
        if not _rowset_names({a}, scope) <= names
    }
    return bool(sides) and (
        others <= _barrier_columns(barriers, buckets, frozenset())
        or all(_is_global(buckets[gid]) for gid in barriers)
    )


def _pads_kept_side(
    shown: set[str],
    names: set[str | None],
    supersets: set[str],
    scope: "_PlacementScope",
    barriers: tuple[str, ...],
    buckets: dict[str, GroupBucket],
) -> bool:
    """FINAL shows a column of a side the relation keeps every row of (the
    superset side of a `subset`) beside a barrier computed over the filtered
    side's rows alone: where it rejected all of a key's rows, FINAL keeps the
    kept side's row and pads the filtered one (85933: `min(r.v1)` over `r`).
    A barrier over the joined rows holds the kept side's rows already (13438)."""
    kept = {
        name
        for a in shown - scope.scoped_join_member_addresses
        if not (n := _rowset_names({a}, scope)) <= names
        and (sides := scope.environment.rowset_relation_keys(n))
        and sides <= supersets
        for name in n
        if name is not None
    }
    return any(not kept <= buckets[gid].populations for gid in barriers)


def _barrier_closure(
    barriers: tuple[str, ...], buckets: dict[str, GroupBucket], scope: "_PlacementScope"
) -> set[str]:
    """What the barriers' grain determines: every column of a group whose grain
    it holds, and each join key's other spellings. A column outside it splits a
    barrier's group, so a rejected row comes back as a row of its own (93431:
    `r.v0` beside groups by `t.w0`). A rowset boundary claiming no grain (its
    filtered value `species ? c` alone) holds rows no grain determines
    (`Rowsets.grainless_boundary_is_no_constant`)."""
    held = set(_held_join_keys(_barrier_columns(barriers, buckets, frozenset()), scope))
    held |= _barrier_columns(barriers, buckets, frozenset())
    grown = True
    while grown:
        grown = False
        for bucket in buckets.values():
            members = set(bucket.primary_members)
            if (
                set(bucket.grain_components) <= held
                and not members <= held
                and (bucket.grain_components or bucket.derivation != Derivation.ROWSET)
            ):
                held |= members | _held_join_keys(members, scope)
                grown = True
    return held


def _held_join_keys(columns: set[str], scope: "_PlacementScope") -> frozenset[str]:
    """Every spelling of each join key `columns` hold one of."""
    return frozenset(
        addr
        for canonical, members in scope.scoped_join_key_groups.items()
        if (group := {canonical, *members}) & columns
        for addr in group
    )


def _rowset_names(addresses: set[str], scope: "_PlacementScope") -> set[str | None]:
    """The rowset of each address, None for one that is no handle."""
    return {scope.environment.rowset_of(a) for a in addresses}


def _shown_past_barriers(
    barriers: tuple[str, ...],
    shown: set[str],
    hosts: list[str],
    buckets: dict[str, GroupBucket],
    keys: frozenset[str],
) -> bool:
    """A shown column of a rowset no barrier computes or groups by: FINAL
    reads it off rows no barrier filtered (`r.v1` beside `max(r.v0)` by the
    join key)."""
    rows = {a for h in hosts if h in buckets for a in buckets[h].primary_members}
    return bool(shown & rows - _barrier_columns(barriers, buckets, keys))


def _keys_barriers_hold(
    barriers: tuple[str, ...], buckets: dict[str, GroupBucket], scope: "_PlacementScope"
) -> frozenset[str]:
    """The join keys some barrier holds a spelling of: past the barrier, FINAL
    reads them off its filtered rows (`r.tree_id` beside `max(t.w0) by t.w0`
    is read off `r`'s unfiltered rows)."""
    return _held_join_keys(_barrier_columns(barriers, buckets, frozenset()), scope)


def _barrier_columns(
    barriers: tuple[str, ...], buckets: dict[str, GroupBucket], keys: frozenset[str]
) -> set[str]:
    covered = set(keys)
    for gid in barriers:
        covered |= set(buckets[gid].primary_members) | set(
            buckets[gid].grain_components
        )
    return covered


def _reaches_final_past(
    barriers: tuple[str, ...], hosts: list[str], group_graph: nx.DiGraph
) -> bool:
    """Some of `hosts` no barrier feeds reaches FINAL by a path that avoids
    them all: a host a barrier feeds reads its filtered rows."""
    if FINAL_NODE_ID not in group_graph:
        return False
    rest = group_graph.subgraph(n for n in group_graph if n not in barriers)
    return any(
        not any(nx.has_path(group_graph, b, host) for b in barriers)
        and nx.has_path(rest, host, FINAL_NODE_ID)
        for host in hosts
    )


def _boundary_of(addr: str, scope: "_PlacementScope") -> str | None:
    """The boundary `addr` is planned inside: its node's, or for an address
    the graph holds no node of, the rowset it is a handle of."""
    ca = scope.attrs_by_address.get(addr)
    return ca.boundary if ca is not None else scope.environment.rowset_of(addr)


def _relation_side_keys(gid: str, b: GroupBucket, scope: _PlacementScope) -> set[str]:
    """The scoped-join members `gid` is a relation side through.

    A ROWSET boundary's key handle can live in the axis bucket rather
    than its own member list, but always names the boundary's grain; a
    plain group participates through a member's key (`a.aw` keyed by
    relation member `a.aid`). Own-side identity deliberately excludes
    pseudonyms (see `group_own_keys`) and for a ROWSET boundary also
    excludes member KEYS: a handle's key resolves through the OUTER
    scoped join's canonical (the mate's address), which would swallow
    the relation and un-flag the boundary."""
    scoped_join_member_addresses = scope.scoped_join_member_addresses
    own_rowset = b.boundary
    if own_rowset is None:
        # A rowset handle a plain group emits is its own key relabelled as
        # the axis (`t as r_filtered_r_ticket`), never that side's rows:
        # owning it would put both sides in one scan. A handle declared a
        # subset of this side brings no rows of its own, so it may stay.
        members = scope.group_own_keys.get(gid, set()) | set(b.grain_components)
        return {
            addr
            for addr in members & scoped_join_member_addresses
            if _boundary_of(addr, scope) is None or addr in scope.subset_sources
        }
    members = scope.group_members.get(gid, set()) | set(b.grain_components)
    # A boundary participates through its member HANDLE even when the
    # select never demands it (`union join return_demos.demo_id =
    # c_demo` selecting only grain keys): the handle lives on this
    # boundary by rowset identity, and the completion merge still
    # null-extends these rows.
    members |= {
        addr
        for addr in scoped_join_member_addresses
        if _boundary_of(addr, scope) == own_rowset
    }
    # Own-side identity is the boundary's OWN handles only: scoped-merge
    # canonicalization relabels a collapsed handle to the OTHER side's
    # address, and that foreign canonical rides this boundary's GRAIN as
    # the axis handle. Counting it as a key swallows the relation (empty
    # mates) the same way a pseudonym would: the boundary reads as
    # self-contained and hosts a post-join predicate locally, narrowing
    # one side of a preserving relation.
    return {
        addr
        for addr in members & scoped_join_member_addresses
        if _boundary_of(addr, scope) == own_rowset
    }


def _group_in_active_relation(
    gid: str, scope: _PlacementScope, reads_pin: bool, producers: set[str]
) -> bool:
    """True when ``gid`` is one SIDE of a scoped relation whose mate lives
    in a DIFFERENT group of THIS graph, i.e. the completion merge that
    null-extends this group's rows happens above it in this query. A WHERE
    atom over such a group's outputs is a post-join predicate: hosting it
    at the group pre-filters one side of a preserving relation (an `is not
    null` intersection idiom becomes a tautology, a filtered side breaks
    the EQUAL-declaration narrowing evidence downstream, and a preserved
    anchor re-admits the filtered rows NULL-extended). A group whose
    relation mate is outside this scope (a nested arm reading one rowset)
    or INSIDE itself (a single ROOT scan covering the whole join) keeps
    local hosting; its own SELECT applies the WHERE post-join."""
    b = scope.buckets.get(gid)
    if b is None:
        return False
    # A non-ROWSET group only defers when its rows flow STRAIGHT to the
    # FINAL merge; that merge is then the relation's completion merge and
    # the atom is genuinely post-join. A group feeding any intermediate
    # consumer (a scan feeding a joined aggregation) must keep local
    # hosting: its atoms are pre-aggregation predicates, and a
    # FINAL-deferred copy would filter aggregated rows instead of input
    # rows. So are an aggregate's own, wherever its mate is hosted: FINAL
    # reapplies the atom to the merged rows, but only the aggregate's input
    # can gate what it sums (84357: `sum(t.w0) by t.tree_form` beside `r`).
    # One reading another aggregate's output reads rows gated there (5276).
    if _aggregate_over_rows(gid, scope, producers) or (
        b.derivation != Derivation.ROWSET
        and any(succ != FINAL_NODE_ID for succ in scope.group_graph.successors(gid))
    ):
        return False
    keys = _relation_side_keys(gid, b, scope)
    if not keys:
        return False
    mates: set[str] = set()
    for canonical, group in scope.scoped_join_key_groups.items():
        relation = set(group) | {canonical}
        if not (keys & relation):
            continue
        # A group only counts as a preserved SIDE of a STATEMENT-scoped
        # join: a global `merge` is an identity declaration (INNER pairing,
        # no null-extension), so pre-filtering a scan that shares a merged
        # key is sound, and required, or a rowset body's own WHERE floats
        # above its aggregate.
        if not (relation & scope.statement_relation_addresses):
            continue
        mates |= relation - keys
    mates -= keys
    if not mates:
        return False
    # an atom over the row stream alone never meets a pinned value's
    # relations, which complete inside the pin (`_pin_sealed_relatable`)
    group_relatable = (
        scope.group_relatable
        if reads_pin
        else scope.group_relatable | scope.pin_sealed_relatable
    )
    return any(
        other_gid != gid and (mates & other_relatable)
        for other_gid, other_relatable in group_relatable.items()
    )


def _never_padded_side(gid: str, scope: _PlacementScope) -> bool:
    """A relation side no join pads (a `subset join`'s superset, itself a
    subset of nothing): the joined rows are its rows, so an atom over its own
    columns filters it there, as it would a table's scan. An `equal` side is
    padded wherever the declaration does not hold."""
    b = scope.buckets.get(gid)
    keys = _relation_side_keys(gid, b, scope) if b is not None else set()
    return bool(keys) and keys <= scope.kept_side_keys


def _filters_its_own_scan(gid: str, scope: _PlacementScope) -> bool:
    """A group holding a root read under the WHERE on its own scan
    (`ConceptAttrs.scan_filtered`): hosted anywhere else, the atom never
    gates the summary rows the root re-sums."""
    return any(
        (attrs := scope.attrs_by_address.get(member)) is not None
        and attrs.scan_filtered
        for member in scope.group_members.get(gid, ())
    )


def _aggregate_over_rows(gid: str, scope: _PlacementScope, producers: set[str]) -> bool:
    """An aggregate whose rows no aggregate below it gates: one computing the
    atom's own inputs (84357's `min(t.w0) by t.tree_id`) or another WHERE
    atom's (128899's `sum(t.w0) by *`) gates none."""
    filter_values = producers | scope.condition_producers
    return scope.buckets[gid].derivation in _EMITS_GROUP_BY and not any(
        a in scope.buckets
        and a not in filter_values
        and scope.buckets[a].derivation in _EMITS_GROUP_BY
        for a in nx.ancestors(scope.group_graph, gid)
    )


def _rowset_boundaries(
    row_inputs: set[str],
    dropped_hosts: list[str],
    probes: bool,
    scope: _PlacementScope,
) -> list[str]:
    # every rowset boundary, not only the atom's: FINAL shows `t.w0` off
    # `t`'s unfiltered rows beside `r.big = true` too. Not for a probe,
    # nor a `subset` key, which FINAL reads off one side's padding
    buckets = scope.buckets
    return dropped_hosts + [
        g
        for g in scope.group_graph
        if g in buckets
        and g not in dropped_hosts
        and buckets[g].derivation == Derivation.ROWSET
        and not probes
        and (
            _coalescing_scope(scope)
            or not row_inputs & scope.scoped_join_member_addresses
        )
    ]


def _shown_past_every_barrier(
    row_inputs: set[str],
    barriers: tuple[str, ...],
    shown: set[str],
    boundaries: list[str],
    rejects_null: bool,
    scope: _PlacementScope,
) -> bool:
    # FINAL shows a rowset's column past every barrier: the atom must
    # reach it, holding on NULL or not (where FINAL's rows are joined)
    buckets = scope.buckets
    return _shown_past_barriers(
        barriers,
        shown,
        boundaries,
        buckets,
        _keys_barriers_hold(barriers, buckets, scope),
    ) and (
        rejects_null
        or _null_holds_at_final(scope, row_inputs, barriers, buckets, shown)
    )


def _final_reads_barrier_rows(
    row_inputs: set[str],
    probes: bool,
    barriers: tuple[str, ...],
    shown: set[str],
    scope: _PlacementScope,
) -> bool:
    # an atom on a join key or its presence, every shown column off a
    # barrier: FINAL reads only filtered rows (re-read there, `r.k` is
    # `r`'s own key, not the joined one)
    members = scope.scoped_join_member_addresses
    return (probes or row_inputs <= members) and (
        shown <= _barrier_columns(barriers, scope.buckets, members)
    )


def _unfiltered_rows_reach_final(
    row_inputs: set[str],
    barriers: tuple[str, ...],
    shown: set[str],
    scope: _PlacementScope,
) -> bool:
    buckets, group_graph = scope.buckets, scope.group_graph
    return (
        _is_global(buckets[barriers[0]])
        and row_inputs <= scope.scoped_join_member_addresses
        and _siblings_keyed_by_rows(barriers[:1], shown, group_graph, buckets)
        or not _final_reads_unfiltered_aggregate(barriers, group_graph, buckets)
        and not _barrier_keyed_by_shown(barriers, shown, group_graph, buckets, scope)
    )


def _barrier_placement(
    atom: BoolExpr,
    row_inputs: set[str],
    barriers: tuple[str, ...],
    dropped_hosts: list[str],
    probes: bool,
    scope: _PlacementScope,
) -> list[ConditionPlacement]:
    """An atom hosted at the grouping barriers its dropped boundary hosts
    flow through, and at FINAL too where FINAL shows rows the barriers never
    filtered."""
    buckets = scope.buckets
    # a boundary showing an output that reaches FINAL past the barrier
    # (two joined rowsets beside a `by *` total over them) brings FINAL
    # rows the barrier never filtered. FINAL reads NULL where the plan
    # padded, so only an atom rejecting NULL reapplies there.
    shown = {c.address for c in scope.mandatory_list}
    # decided past the first barrier alone, as before its siblings were
    # hosted: reapplied at FINAL a relation key reads one side's
    # padding (767), and elsewhere it costs FINAL a join
    rejects_null = bool(padding_disjuncts(atom))
    boundaries = _rowset_boundaries(row_inputs, dropped_hosts, probes, scope)
    shown_past = _shown_past_every_barrier(
        row_inputs, barriers, shown, boundaries, rejects_null, scope
    )
    from_barriers = _final_reads_barrier_rows(
        row_inputs, probes, barriers, shown, scope
    )
    past = (
        shown_past
        or rejects_null
        and not from_barriers
        and _unfiltered_rows_reach_final(row_inputs, barriers, shown, scope)
    ) and _reaches_final_past(
        barriers,
        [
            h
            for h in boundaries
            if h in buckets and shown & set(buckets[h].primary_members)
        ],
        scope.group_graph,
    )
    return [
        ConditionPlacement(
            atom=atom,
            group_ids=(*barriers, FINAL_NODE_ID) if past else barriers,
            reason=PlacementReason.UPSTREAM_MOST,
        )
    ]


def _active_relation_hosts(
    row_inputs: set[str], candidates: list[str], scope: _PlacementScope
) -> set[str]:
    """The candidates an active preserving relation (or a deferred rowset
    boundary) rules out as hosts."""
    reads_pin = scope.reads_pin(row_inputs)
    producers = _producer_groups(row_inputs, scope.buckets, scope.group_outputs)
    own_columns = not row_inputs & scope.scoped_join_member_addresses
    return {
        gid
        for gid in candidates
        if not (own_columns and _never_padded_side(gid, scope))
        and not _filters_its_own_scan(gid, scope)
        and (
            _group_in_active_relation(gid, scope, reads_pin, producers)
            or scope.rowset_boundary_deferred(gid)
        )
    }


def _relation_barriers(
    relation_candidates: list[str],
    dropped_hosts: list[str],
    row_inputs: set[str],
    scope: _PlacementScope,
) -> tuple[str, ...]:
    # A GROUP BY candidate every dropped boundary must flow THROUGH
    # to reach FINAL is where the coalesced axis last exists as a
    # raw column: routing past it makes FINAL demand the axis from
    # an aggregate that cannot group by it (`by rollup` + a
    # multi-key `subset join`: the axis columns come out ungrouped
    # and the binder rejects them). Host it there instead, a
    # pre-aggregation WHERE above the completion merge.
    row_windows = frozenset(
        g
        for g in relation_candidates
        if _window_over_rows(g, scope)
        or _ranks_past_coalesced_key(g, row_inputs, scope)
    )
    return _grouping_barrier_host(
        relation_candidates,
        dropped_hosts,
        row_inputs,
        scope.group_graph,
        scope.buckets,
        row_windows,
        _ranked_aggregates(relation_candidates, row_windows, row_inputs, scope),
    )


def _post_merge_axis_placement(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    relation_candidates: list[str],
    scope: _PlacementScope,
) -> tuple[list[str], list[ConditionPlacement] | None]:
    """The non-rowset candidates once boundary hosts are dropped, or the
    atom's barrier/FINAL placement where that decides it."""
    non_rowset_candidates = [
        gid
        for gid in candidates
        if buckets_derivation(scope.buckets, gid) != Derivation.ROWSET
    ]
    # A member of a scoped join whose producer is a ROWSET
    # boundary reads as the coalesced axis above the completion
    # merge; once a boundary host is off the table the surviving
    # candidates are downstream derivations of the OTHER side (a
    # derived-key group over the mate), which can neither see the
    # axis nor be pushed past their own boundary. Route straight
    # to FINAL. Same for a probe whose only hosts are
    # condition-only side branches (the mixed
    # root-member-vs-rowset-anchor shape): applying the atom there
    # filters a group FINAL never merges, silently dropping the
    # WHERE; FINAL pulls the probe's producer in as a keyed side
    # input instead.
    dropped_rowset_host = len(non_rowset_candidates) != len(candidates)
    dropped_hosts = [gid for gid in candidates if gid not in non_rowset_candidates]
    candidates = non_rowset_candidates
    # a presence probe reads one side's padding past a barrier (4920, 50292)
    probes = any(is_presence_probe(a) for a in row_inputs)
    barriers = _relation_barriers(relation_candidates, dropped_hosts, row_inputs, scope)
    # An atom spanning two boundaries (`w.wk is not null or c.ck is
    # not null`) is hostable at neither one, so every candidate can
    # leave as an active-relation host and the pool empties. Falling
    # through then lands it at FINAL, but FINAL is only "above
    # every barrier" for a ROW-shaped output. With an aggregate
    # below, a WHERE hosted above it filters post-aggregation AND
    # forces the aggregate to carry row keys it cannot group by,
    # collapsing it to the per-row grain-match formula (`count(x)`
    # -> `CASE WHEN x IS NOT NULL THEN 1 ELSE 0`) and silently
    # under-counting. The barrier group is where both probes
    # still exist as raw columns, pre-aggregation: host there.
    if (
        dropped_rowset_host
        or not candidates
        # under `union` every side pads: a candidate that is itself a
        # barrier still reads unfiltered rows past it
        or _coalescing_scope(scope)
        and not probes
        and set(candidates) <= set(barriers)
    ) and barriers:
        return candidates, _barrier_placement(
            atom, row_inputs, barriers, dropped_hosts, probes, scope
        )
    if dropped_rowset_host or (
        candidates and not any(gid in scope.main_lineage for gid in candidates)
    ):
        return candidates, [_at_final(atom, PlacementReason.FINAL_RECONVERGENCE)]
    return candidates, None


def _relation_hosts(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    scope: _PlacementScope,
) -> tuple[list[str], list[ConditionPlacement] | None]:
    """The candidates left once the hosts an active preserving relation (or
    a post-merge axis) rules out are dropped, or the atom's placement where
    that decides it."""
    # A presence probe's null test is only meaningful ABOVE the merge
    # that null-extends it: hosting it at the member's own rowset
    # boundary reads the probe one-sided (never NULL for `is not
    # null`, all-NULL for `is null`, so the anti-join filters the wrong
    # side). Drop boundary hosts; the atom lands at FINAL (or a ROOT
    # group, whose plan itself contains the completion merge). The
    # same applies to a scoped-join KEY-GROUP MEMBER itself: a member
    # reference reads as the coalesced group axis, which only exists
    # post-merge (`WHERE coalesce(b_store, a_store) is not null`
    # renders at the final select); filtering one boundary by its own
    # key both no-ops locally and perturbs the anchor-LEFT join shape.
    active_relation_hosts = _active_relation_hosts(row_inputs, candidates, scope)
    # A flagged NON-rowset host (a FINAL contributor that is one side
    # of an active preserving relation, such as the aligns read-back's
    # enrichment scan) leaves the pool quietly: any surviving upstream
    # host still wins (its SELECT applies the WHERE pre-merge within
    # the pipeline), and when nothing survives the tail routes the
    # atom to FINAL.
    relation_candidates = list(candidates)
    candidates = [
        gid
        for gid in candidates
        if gid not in active_relation_hosts
        or buckets_derivation(scope.buckets, gid) == Derivation.ROWSET
    ]
    if _reads_post_merge_axis(row_inputs, scope.scoped_join_member_addresses) or any(
        gid in active_relation_hosts for gid in candidates
    ):
        return _post_merge_axis_placement(
            atom, row_inputs, candidates, relation_candidates, scope
        )
    return candidates, None


def buckets_derivation(buckets: dict[str, GroupBucket], gid: str) -> Derivation | None:
    bucket = buckets.get(gid)
    return bucket.derivation if bucket is not None else None
