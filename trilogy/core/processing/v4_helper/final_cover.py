"""The FINAL merge's cover: which group supplies each requested concept.

Elected from stage-2 facts (group attrs, the group graph and the statement's
extent ownership), never from built nodes, so the join plan is stated over
the contributors that actually merge. See `docs/join_axis_audit_2026_10.md`.
"""

from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Granularity, Purpose
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines,
    build_fd_determines_all,
)
from trilogy.core.processing.condition_absence import args_holding_on_absent

from .constants import (
    AGGREGATING_DERIVATIONS,
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    DepthLabel,
)
from .edges import EdgeKind, EdgeMap, edges_of_kind, feeds_only_sets, only_a_set
from .group_graph_base import read_row_parents
from .joined_rows import joined_rows_group
from .models import ExtentOwnership, GroupAttrs


def exposes(group: GroupAttrs, environment: BuildEnvironment) -> frozenset[str]:
    """What a group's rows present to FINAL: its outputs; a row stream also
    the grain it is computed at, and the key of a property grain (`label`
    keyed by `tree_id`): the columns it carries its rows by. Only what its
    rows hold: a grain key it is computed at but never reads is no column of
    it, and a one-value filter (`avg(x) by * ? yr = 1999`) is one row."""
    outputs = frozenset(group.output_concepts)
    if (
        group.derivation in GROUPING_DERIVATIONS
        or group.derivation in (Derivation.ROOT, Derivation.ROWSET)
        or _single_valued(group, environment)
    ):
        return outputs
    keys = {
        key
        for address in group.grain_components
        if (c := environment.concepts.get(address)) is not None
        and c.purpose == Purpose.PROPERTY
        for key in c.keys or ()
    }
    return outputs | group.emitted_grain | (keys & group.row_columns)


def record_twin_reuse(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    order: Sequence[str],
    attrs: dict[str, GroupAttrs],
) -> None:
    """Set each aggregate's `twin_reused`: the values a grouping group at the
    SAME grain, built before it in `order` and upstream of it, already outputs
    (its pre-condition twin). Grain equality gates out a coarser
    re-aggregation (avg-of-sum), which genuinely recomputes. A twin it does
    not read is no source: a condition-phase copy built after its select-phase
    twin reads only its own rows. Nor is a twin upstream only through a set:
    a set feeds no rows, so its value never reaches the consumer
    (`Filters.set_twin_feeds_no_value`)."""
    row_graph = _row_graph(group_graph, group_edges)
    gate_grains = _gate_grains(attrs)
    earlier: list[str] = []
    for gid in order:
        group = attrs.get(gid)
        if group is None or gid == FINAL_NODE_ID:
            continue
        if group.derivation in AGGREGATING_DERIVATIONS:
            upstream = nx.ancestors(row_graph, gid)
            group.twin_reused = frozenset(
                address
                for address in group.primary_members
                if any(
                    other in upstream
                    and _same_rows(attrs[other], group, gate_grains)
                    and attrs[other].grain_components == group.grain_components
                    and address in attrs[other].output_concepts
                    for other in earlier
                )
            )
        if group.derivation in GROUPING_DERIVATIONS:
            earlier.append(gid)


def _gate_grains(attrs: dict[str, GroupAttrs]) -> list[frozenset[str]]:
    return [
        frozenset(c.grain.components)
        for group in attrs.values()
        for atom in group.condition_atoms
        for c in atom.row_arguments
    ]


def _same_rows(
    twin: GroupAttrs, group: GroupAttrs, gate_grains: list[frozenset[str]]
) -> bool:
    """A condition-phase twin read every row; a select-phase group reads the
    rows the WHERE kept, which split a group wherever the WHERE reads a finer
    column (`Filters.condition_twin_reads_other_rows`). A WHERE reading only
    the group's grain or coarser keeps or drops whole groups. An aggregate
    inside a set keeps its address in both phases, so the two meet only there."""
    if twin.depth_label != DepthLabel.D1 or group.depth_label == DepthLabel.D1:
        return True
    return all(g <= group.grain_components for g in gate_grains)


def _single_valued(group: GroupAttrs, environment: BuildEnvironment) -> bool:
    concepts = [environment.concepts.get(a) for a in group.primary_members]
    return bool(concepts) and all(
        c is not None and c.granularity == Granularity.SINGLE_ROW for c in concepts
    )


def coalescing_mates(environment: BuildEnvironment, address: str) -> frozenset[str]:
    """The other members of the COALESCING key group `address` belongs to.

    Only a coalescing relation (`union`/`full`) fuses its members onto one axis
    that the merge emits under every member's own alias, which is what lets a
    mate answer for the address. A subset or global-merge member keeps its own
    column name, so reading it under the other member's address dangles."""
    coalescing = environment.domain_graph.coalescing_relation_members()
    if address not in coalescing:
        return frozenset()
    for group in environment.scoped_join_relations():
        if address in group:
            return frozenset(group - {address}) & coalescing
    return frozenset()


def output_covers(output: BuildConcept, concept: BuildConcept) -> bool:
    """Whether a node output supplies `concept`, directly or via pseudonym.

    A struct field selected as `unnest_array.a` parses to the bare key
    `local.a` but is produced under its derivable pseudonym `unnest_array.a`;
    the CTE layer maps the two by pseudonym, so coverage matching must too."""
    return (
        output.address == concept.address
        or output.address in concept.pseudonyms
        or concept.address in output.pseudonyms
    )


def _carried_below_grain(
    group: GroupAttrs, address: str, environment: BuildEnvironment
) -> bool:
    """A filter group carrying a column its grain (the filtered value's keys)
    does not determine holds it per row, not per grain: paired with another
    row stream on that grain, it fans out
    (`Filters.carried_column_fans_out`)."""
    return (
        group.derivation == Derivation.FILTER
        and bool(group.grain_components)
        and address not in group.primary_members
        and not build_fd_determines(environment, group.grain_components, address)
    )


def _steered_off(
    gid: str,
    candidates: Sequence[str],
    address: str,
    attrs: dict[str, GroupAttrs],
    row_graph: nx.DiGraph,
    suppliers: set[str],
    environment: BuildEnvironment,
) -> bool:
    """`gid` carries `address` below its grain and a contributor the FINAL
    joins anyway (`suppliers`) holds it on rows of its own. Not one `gid`
    reads: it holds the same rows, and moving a column there splits one row
    over two streams."""
    if not _carried_below_grain(attrs[gid], address, environment):
        return False
    upstream = nx.ancestors(row_graph, gid)
    return any(
        other != gid
        and other in suppliers
        and other not in upstream
        and not _carried_below_grain(attrs[other], address, environment)
        for other in candidates
    )


def _sole_suppliers(
    exposed: dict[str, frozenset[str]],
    groups: Collection[str],
    mandatory_list: Sequence[BuildConcept],
) -> set[str]:
    """The groups that alone expose some mandatory concept."""
    out: set[str] = set()
    for concept in mandatory_list:
        holders = [gid for gid in groups if concept.address in exposed[gid]]
        if len(holders) == 1:
            out.add(holders[0])
    return out


def _selected_keys(
    concept: BuildConcept, mandatory_list: Sequence[BuildConcept]
) -> frozenset[str]:
    if concept.purpose != Purpose.PROPERTY or not concept.keys:
        return frozenset()
    return frozenset(concept.keys) & {c.address for c in mandatory_list}


def _row_atoms(attrs: dict[str, GroupAttrs], groups: Collection[str]) -> set[str]:
    """The WHERE atoms over row columns alone (`city = 'B'`) the groups host."""
    return {
        str(atom)
        for gid in groups
        for atom in attrs[gid].condition_atoms
        if atom.row_arguments and not any(c.is_aggregate for c in atom.row_arguments)
    }


def _rows_pass(
    gid: str,
    atom: object,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    memo: dict[str, bool],
    rowset_of: Mapping[str, str] | None = None,
    subset_pairs: Sequence[tuple[str, str]] = (),
) -> bool:
    """Whether every row `gid` presents passed `atom`: it hosts it, or the rows
    it is built over did. An aggregate value joined beside a row stream filters
    none of its rows (`SelectGrain.gate_host_skips_select_rows`). Rows joined
    off a `subset join` anchor are the anchor's: its passing is theirs."""
    if atom in attrs[gid].condition_atoms:
        return True
    if gid in memo:
        return memo[gid]
    memo[gid] = False
    parents = [
        p
        for p in read_row_parents(group_graph, group_edges, attrs, gid)
        if p in attrs and p != FINAL_NODE_ID
    ]
    rows = [p for p in parents if attrs[p].derivation not in GROUPING_DERIVATIONS]
    anchor = _subset_anchor(rows, rowset_of or {}, subset_pairs)
    memo[gid] = bool(rows or parents) and all(
        _rows_pass(
            p, atom, group_graph, group_edges, attrs, memo, rowset_of, subset_pairs
        )
        for p in ([anchor] if anchor else rows or parents)
    )
    return memo[gid]


def _subset_anchor(
    rows: Sequence[str],
    rowset_of: Mapping[str, str],
    subset_pairs: Sequence[tuple[str, str]],
) -> str | None:
    """The row parent every other row parent `subset join`s onto: rowsets
    named by `subset_pairs` (subset side, anchor)."""
    if len(rows) < 2:
        return None
    names = {gid: rowset_of.get(gid) for gid in rows}
    for gid in rows:
        if any(
            names[gid] == anchor and all(names[p] == sub for p in rows if p != gid)
            for sub, anchor in subset_pairs
        ):
            return gid
    return None


def _subset_rowsets(
    attrs: dict[str, GroupAttrs], environment: BuildEnvironment
) -> tuple[list[tuple[str, str]], dict[str, str]]:
    """The statement's `subset join`s between rowsets, by (subset, anchor)
    rowset name, and each group's rowset."""
    pairs = [
        (sub, anchor)
        for s, a in environment.domain_graph.statement_subset_pairs()
        if (sub := environment.rowset_of(s)) and (anchor := environment.rowset_of(a))
    ]
    if not pairs:
        return [], {}
    rowset_of: dict[str, str] = {}
    for gid, attr in attrs.items():
        names = {environment.rowset_of(a) for a in attr.output_concepts}
        if len(names) == 1 and (name := names.pop()):
            rowset_of[gid] = name
    return pairs, rowset_of


def _single_row_value(concept: BuildConcept) -> bool:
    """A total (`count_distinct(tag) by *`): one row, which adds none wherever
    it is read."""
    return concept.is_aggregate and set(
        concept.grain.components if concept.grain else ()
    ) <= {ALL_ROWS_ADDRESS}


def _where_atoms(attrs: dict[str, GroupAttrs], groups: Collection[str]) -> list:
    seen: list = []
    for gid in groups:
        if attrs[gid].is_condition:
            continue
        for atom in attrs[gid].condition_atoms:
            if atom not in seen:
                seen.append(atom)
    return seen


def ranked(candidates: list[str], rank: Callable[[str], tuple]) -> list[str]:
    """`candidates` best first under `rank`, ties in their given order."""
    return sorted(candidates, key=rank, reverse=True)


@dataclass(frozen=True)
class _CoverReads:
    """What each concept's election reads: the candidates' graph and facts,
    and the statement's row atoms, gates and selection. `memos` cache
    `_rows_pass` per WHERE atom across every concept."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    groups: Collection[str]
    mandatory_list: Sequence[BuildConcept]
    environment: BuildEnvironment
    coalescing: set[str]
    exposed: dict[str, frozenset[str]]
    row_graph: nx.DiGraph
    row_atoms: set[str]
    suppliers: set[str]
    where_atoms: list
    absent_args: set[str]
    final_gated: bool
    row_values: set[str]
    memos: list[dict[str, bool]]
    subset_pairs: list[tuple[str, str]]
    rowset_of: dict[str, str]
    selected: set[str]


def _row_graph(group_graph: nx.DiGraph, group_edges: EdgeMap) -> nx.DiGraph:
    """A side-channel set feeds no rows: reading a host through one is not
    reading that host's side."""
    row_graph = group_graph.copy()
    row_graph.remove_edges_from(edges_of_kind(group_edges, EdgeKind.EXISTENCE))
    return row_graph


def _absent_args(attrs: dict[str, GroupAttrs]) -> set[str]:
    """A FINAL re-applying an atom that holds on an absent group reads no output
    off a group producing that atom's arguments: joined as a side, its rows
    meet the select's padded and pass."""
    absent_args: set[str] = set()
    if FINAL_NODE_ID in attrs:
        for atom in attrs[FINAL_NODE_ID].condition_atoms:
            absent_args |= args_holding_on_absent(atom)
    return absent_args


def _final_gated(attrs: dict[str, GroupAttrs], groups: Collection[str]) -> bool:
    """One gate is read off its own group's rows; two pair only on the
    statement's."""
    gate_groups = [gid for gid in groups if attrs[gid].is_condition]
    return (
        FINAL_NODE_ID in attrs
        and bool(attrs[FINAL_NODE_ID].condition_atoms)
        and len(gate_groups) > 1
    )


def _cover_reads(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    groups: Collection[str],
    mandatory_list: Sequence[BuildConcept],
    environment: BuildEnvironment,
) -> _CoverReads:
    coalescing = environment.domain_graph.coalescing_relation_members()
    exposed = {gid: exposes(attrs[gid], environment) for gid in groups}
    row_graph = _row_graph(group_graph, group_edges)
    row_atoms = _row_atoms(attrs, groups)
    suppliers = _sole_suppliers(exposed, groups, mandatory_list)
    where_atoms = _where_atoms(attrs, groups)
    absent_args = _absent_args(attrs)
    final_gated = _final_gated(attrs, groups)
    row_values = {c.address for c in mandatory_list if not c.is_aggregate}
    memos: list[dict[str, bool]] = [{} for _ in where_atoms]
    subset_pairs, rowset_of = _subset_rowsets(attrs, environment)
    return _CoverReads(
        group_graph,
        group_edges,
        attrs,
        groups,
        mandatory_list,
        environment,
        coalescing,
        exposed,
        row_graph,
        row_atoms,
        suppliers,
        where_atoms,
        absent_args,
        final_gated,
        row_values,
        memos,
        subset_pairs,
        rowset_of,
        {c.address for c in mandatory_list},
    )


def _gate_group_under_final(reads: _CoverReads, gid: str) -> bool:
    # a WHERE the FINAL applies pairs each gate with the statement's rows:
    # a gate's own group holds its grain alone, so the gates join on nothing
    return reads.final_gated and reads.attrs[gid].is_condition


def _feeds_absent_atom(reads: _CoverReads, gid: str) -> bool:
    # a gate whose grain holds the select's row values is read as the
    # select's own rows; finer rows (`tree_id` beside a gate by `city,
    # species`) it pairs back through a copy of the row stream
    attrs = reads.attrs
    return (
        attrs[gid].is_condition
        and bool(reads.absent_args & set(attrs[gid].output_concepts))
        and not build_fd_determines_all(
            reads.environment, attrs[gid].grain_components, reads.row_values
        )
    )


def _only_sets_read(reads: _CoverReads, gid: str) -> bool:
    # a group whose own members are selected holds the statement's rows too
    return reads.selected.isdisjoint(
        reads.attrs[gid].primary_members
    ) and feeds_only_sets(reads.group_graph, reads.group_edges, gid)


def _rows_filtered(reads: _CoverReads, gid: str) -> bool:
    return all(
        _rows_pass(
            gid,
            atom,
            reads.group_graph,
            reads.group_edges,
            reads.attrs,
            memo,
            reads.rowset_of,
            reads.subset_pairs,
        )
        for atom, memo in zip(reads.where_atoms, reads.memos)
    )


def _skips_row_atoms(reads: _CoverReads, gid: str) -> bool:
    attrs = reads.attrs
    if not reads.row_atoms or not attrs[gid].is_condition:
        return False
    held = {
        str(atom)
        for g in nx.ancestors(reads.group_graph, gid) | {gid}
        if g in attrs
        for atom in attrs[g].condition_atoms
    }
    return not reads.row_atoms <= held


def _cover_candidates(reads: _CoverReads, concept: BuildConcept) -> list[str]:
    """The groups that could supply `concept`, empty when none exposes it."""
    attrs, groups, exposed = reads.attrs, reads.groups, reads.exposed
    environment = reads.environment
    addr = concept.address
    mates = coalescing_mates(environment, addr)
    candidates = [gid for gid in groups if exposed[gid] & (mates | {addr})]
    # Only fall back to pseudonym coverage (struct fields produced under
    # their derivable origin address) when nothing provides the concept
    # directly; a plain alias keeps its own contributor.
    if not candidates:
        candidates = [
            gid
            for gid in groups
            if any(
                output_covers(c, concept)
                for address in exposed[gid]
                if (c := environment.concepts.get(address)) is not None
            )
        ]
    if not candidates:
        return candidates
    # a set supplies no output another group holds: its rows are the ones
    # its own condition kept (`SelectGrain.set_supplies_no_output`)
    candidates = [
        gid
        for gid in candidates
        if not only_a_set(reads.group_graph, reads.group_edges, gid)
    ] or candidates
    # an aggregate of a key's members lacks the group naming none
    candidates = [
        g for g in candidates if not attrs[g].lacks_unnamed(addr)
    ] or candidates
    # A COALESCING mate carries only its own side's domain: a group that
    # never read the one hosting the concept itself misses that side's rows.
    if addr in reads.coalescing:
        hosts = {gid for gid in candidates if addr in attrs[gid].members}
        if hosts:
            candidates = [
                gid
                for gid in candidates
                if gid in hosts or hosts & nx.ancestors(reads.row_graph, gid)
            ]
    return candidates


def _cover_ranks(
    reads: _CoverReads, concept: BuildConcept, candidates: list[str]
) -> dict[str, tuple]:
    """A dim peeled off a row stream decorates the stream's keys; its own
    key carries every entity, not the rows the stream's WHERE kept.
    A property read beside its selected key (`tree_form` beside
    `species`) comes with the key: a group holding it without the key
    (`max(x) by city, tree_form`) pairs it with the key's rows on the
    other columns alone (`SelectGrain.property_without_its_key_misjoins`).
    A WHERE aggregate's own group reads every row, never the rows the
    WHERE kept: an output read off it skips the row atoms placed on the
    select's rows (`SelectGrain.gate_group_skips_row_atoms`)."""
    attrs, environment, group_graph = reads.attrs, reads.environment, reads.group_graph
    addr = concept.address
    keyed = _selected_keys(concept, reads.mandatory_list)
    steered = {
        gid
        for gid in candidates
        if _steered_off(
            gid, candidates, addr, attrs, reads.row_graph, reads.suppliers, environment
        )
    }
    return {
        gid: (
            keyed <= reads.exposed[gid],
            not _skips_row_atoms(reads, gid),
            not _gate_group_under_final(reads, gid),
            _rows_filtered(reads, gid)
            or (_single_row_value(concept) and _single_valued(attrs[gid], environment)),
            not _feeds_absent_atom(reads, gid),
            # an aggregate only a set reads holds the set's rows
            # (`Filters.set_input_supplies_no_output`)
            not _only_sets_read(reads, gid),
            gid not in steered,
            sum(1 for a in nx.ancestors(group_graph, gid) if a in reads.groups),
            addr not in attrs[gid].dim_keys,
            addr in attrs[gid].members,
        )
        for gid in candidates
    }


def _cover_winner(
    reads: _CoverReads, ownership: ExtentOwnership, addr: str, candidates: list[str]
) -> str:
    """The top-ranked candidate, unless a holder of `addr`'s extent decides:
    a group that READ a holder carries its rows too, and more besides: the
    reader furthest down stands in for a source holding its region (a domain
    is read off itself)."""
    group_graph = reads.group_graph
    winner = candidates[0]
    holders = ownership.holders_of(addr)
    readers = [g for g in candidates if holders & nx.ancestors(group_graph, g)]
    if not readers and (held := [g for g in candidates if g in holders]):
        winner = held[0]
    elif readers and not any(reads.attrs[g].extent_spans for g in holders):
        winner = max(readers, key=lambda g: len(nx.ancestors(group_graph, g)))
    return winner


def elect_cover(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    groups: Collection[str],
    mandatory_list: Sequence[BuildConcept],
    environment: BuildEnvironment,
    ownership: ExtentOwnership,
) -> dict[str, list[BuildConcept]]:
    """For each mandatory concept, the most-downstream of `groups` exposing it
    (more ancestors among `groups` = further downstream). Returns `{gid:
    [concepts that group provides]}` in discovery order, so the merge renders
    with a stable join layout.

    A group carrying the concept's authored scoped-join MATE counts as exposing
    it: the merge coalesces the two members onto one axis, and the mate is
    surfaced under the concept's own address once the merge resolves.

    A ``~``-licensed key comes from its elected owner and nowhere else: that
    group is the one built with permission to manufacture the key's extension
    rows, so any other candidate exposes only the members the fact bound.
    """
    per_group: dict[str, list[BuildConcept]] = defaultdict(list)
    reads = _cover_reads(
        group_graph, group_edges, attrs, groups, mandatory_list, environment
    )
    for concept in mandatory_list:
        candidates = _cover_candidates(reads, concept)
        if not candidates:
            continue
        ranks = _cover_ranks(reads, concept, candidates)
        candidates = ranked(candidates, ranks.__getitem__)
        winner = _cover_winner(reads, ownership, concept.address, candidates)
        per_group[winner].append(concept)
    per_group = _keys_off_one_tuple(
        per_group, reads.exposed, mandatory_list, groups, group_graph, group_edges
    )
    return _rowset_columns_off_own_rows(
        per_group, attrs, reads.exposed, mandatory_list, groups, environment
    )


def _with_mates(
    addresses: Iterable[str], relations: Sequence[frozenset[str]]
) -> set[str]:
    """`addresses` with every member of an authored relation they meet: one
    joined key under each side's name."""
    held = set(addresses)
    return held.union(*(r for r in relations if r & held))


def _handle_closure(
    seed: Iterable[str],
    relations: Sequence[frozenset[str]],
    environment: BuildEnvironment,
) -> set[str]:
    """What `seed` determines among rowset handles: a handle is fixed by its
    rowset's keys. Local to the handles, so no base column crosses rowsets
    (`tree_id -> city` would tie `t.tree_id` to `r.city`)."""
    closure = _with_mates(seed, relations)
    while True:
        grown = _with_mates(
            closure
            | {
                address
                for address, c in environment.concepts.items()
                if c.derivation == Derivation.ROWSET
                and c.keys
                and set(c.keys) <= closure
            },
            relations,
        )
        if grown == closure:
            return closure
        closure = grown


def _pairs_losslessly(
    held: Mapping[str, set[str]],
    gid: str,
    other: str,
    exposed: dict[str, frozenset[str]],
    relations: Sequence[frozenset[str]],
    environment: BuildEnvironment,
) -> bool:
    """Two groups paired on the columns they share hold the joined rows'
    tuples only where those columns fix one group's shown columns: the pairing
    is then a lookup. Otherwise it crosses every value of one with every value
    of the other per shared key (`Rowsets.group_key_read_off_the_aggregate`)."""
    shared = _with_mates(exposed[gid], relations) & _with_mates(
        exposed[other], relations
    )
    if not shared:
        return False
    fixed = _handle_closure(shared, relations, environment)
    return held[gid] <= fixed or held[other] <= fixed


def _unapplied_at_final(attrs: dict[str, GroupAttrs], gid: str) -> bool:
    final = attrs.get(FINAL_NODE_ID)
    reapplied = final.condition_atoms if final else []
    return any(a not in reapplied for a in attrs[gid].condition_atoms)


def _rowset_columns_off_own_rows(
    per_group: dict[str, list[BuildConcept]],
    attrs: dict[str, GroupAttrs],
    exposed: dict[str, frozenset[str]],
    mandatory_list: Sequence[BuildConcept],
    groups: Collection[str],
    environment: BuildEnvironment,
) -> dict[str, list[BuildConcept]]:
    """Selected columns of two rowsets are one joined row's
    (`Rowsets.shown_columns_are_one_rows`). An aggregate grouped by one of
    them holds its groups, not the rows beside it: where no pairing with
    another group holding shown columns is a lookup, the plan cannot reach it
    losslessly, so its rowset columns are read off their own rowsets'
    boundaries, which pair through the relation."""
    columns = {
        c.address
        for c in mandatory_list
        if c.derivation == Derivation.ROWSET and not c.is_aggregate
    }
    held = {
        gid: columns & {c.address for c in concepts}
        for gid, concepts in per_group.items()
    }
    holders = [gid for gid, cs in held.items() if cs]
    if len(holders) < 2:
        return per_group
    boundaries = {
        a: gid
        for gid in groups
        if attrs[gid].derivation == Derivation.ROWSET
        for a in attrs[gid].primary_members
    }
    relations = environment.scoped_join_relations()
    # the joined rows, past the WHERE, hold every boundary column paired
    host = joined_rows_group({gid: attrs[gid] for gid in groups})
    if host is not None:
        boundaries |= {a: host for a in exposed[host] if a in boundaries}
    padded = bool(environment.domain_graph.padded_members())
    apart = {
        gid
        for gid in holders
        if attrs[gid].derivation in GROUPING_DERIVATIONS
        # a WHERE host's rows are the kept ones; a padded boundary's never
        # passed it, unless FINAL applies it again
        and not (padded and _unapplied_at_final(attrs, gid))
        and (
            attrs[gid].is_condition
            or not any(
                _pairs_losslessly(held, gid, o, exposed, relations, environment)
                for o in holders
                if o != gid
            )
        )
    }
    out: dict[str, list[BuildConcept]] = defaultdict(list)
    for gid, concepts in per_group.items():
        for c in concepts:
            moved = (
                gid in apart
                and c.address in columns
                and c.address not in attrs[gid].primary_members
                and c.address in boundaries
            )
            out[boundaries[c.address] if moved else gid].append(c)
    return out


def _keys_off_one_tuple(
    per_group: dict[str, list[BuildConcept]],
    exposed: dict[str, frozenset[str]],
    mandatory_list: Sequence[BuildConcept],
    groups: Collection[str],
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
) -> dict[str, list[BuildConcept]]:
    """The selected keys come off one group's rows when no winner holds them
    all: `city` off a group by `(city, tree_form)` and `species` off one by
    `species` pair every city with every species of a form, tuples no row
    holds (`SelectGrain.keys_off_two_groups_pair_unheld`). A set holds only
    the rows its own condition kept, so it is no holder."""
    selected = {c.address for c in mandatory_list}
    keys = [
        c
        for c in mandatory_list
        if not c.is_aggregate
        and (
            c.purpose == Purpose.KEY
            # a row column shown without its key is a key of the select's rows
            or c.derivation == Derivation.ROOT
            and c.purpose == Purpose.PROPERTY
            and not (c.keys or set()) & selected
        )
    ]
    addrs = frozenset(c.address for c in keys)
    winners = {
        gid for gid, concepts in per_group.items() for c in concepts if c in keys
    }
    if len(winners) < 2 or any(addrs <= exposed[gid] for gid in winners):
        return per_group
    holders = [
        gid
        for gid in groups
        if addrs <= exposed[gid] and not only_a_set(group_graph, group_edges, gid)
    ]
    if not holders:
        return per_group
    holder = max(
        holders,
        key=lambda gid: (
            sum(1 for a in nx.ancestors(group_graph, gid) if a in groups),
            gid,
        ),
    )
    out: dict[str, list[BuildConcept]] = defaultdict(list)
    for gid, concepts in per_group.items():
        for c in concepts:
            out[holder if c.address in addrs else gid].append(c)
    return out
