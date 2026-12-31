"""The group graph's shared reads: a group's row parents and grouped-row
reads, the statement's demand, the bridge shaping a consumer reads
through, and the records the build passes between its steps."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from functools import cached_property

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import (
    BuildEnvironment,
)
from trilogy.core.models.build.functional_dependency import (
    strict_fd_determines_all,
)
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing import plan_trace

from .concept_graph_base import _statement_scoped_relation_members
from .concept_graph_relations import computed_origin_relation_members
from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    edge_kind,
    lineage_edges,
    lineage_predecessors,
)
from .functional_dependency import AttrClosures
from .models import (
    ConceptAttrs,
    GroupAttrs,
    GroupBucket,
)


def _statement_relation_addresses(environment: BuildEnvironment) -> frozenset[str]:
    """Endpoints of query-scoped join declarations and global `merge union`s:
    the relations whose completion merge can null-extend a side in this
    query. Global identity merges are excluded; they pair INNER and never
    null-extend.
    Computed-origin merges (which DO null-extend) are widened in per-query
    row-level statements by `plan_condition_placements`, not here: with a
    grouping contributor the completion merge sits below the aggregate and a
    FINAL-deferred side WHERE would filter aggregated rows."""
    return frozenset(
        addr
        for e in environment.domain_graph.edges
        if e.null_extends
        for addr in (e.source, e.target)
    )


def _scan_columns(ds: BuildDatasource, environment: BuildEnvironment) -> frozenset[str]:
    """The addresses `ds` holds as this plan's concept, not a namesake: a
    select-pinned value is not the column persisting it (`grain_pin`)."""
    out: set[str] = set()
    for c in ds.output_concepts:
        planned = environment.concepts.get(c.address)
        if planned is None or planned.canonical_address == c.canonical_address:
            out.add(c.address)
    return frozenset(out)


def _grain_determines(
    environment: BuildEnvironment,
    determinants: frozenset[str],
    targets: frozenset[str],
) -> bool:
    """Every key of `targets` is a function of `determinants` together."""
    if not determinants or not targets:
        return False
    return strict_fd_determines_all(environment, determinants, targets)


def row_parents(group_graph: nx.DiGraph, group_edges: EdgeMap, gid: str) -> list[str]:
    """`gid`'s parents that feed it rows, not a subselect."""
    return [
        pred
        for pred in group_graph.predecessors(gid)
        if pred != FINAL_NODE_ID
        and edge_kind(group_edges, pred, gid) != EdgeKind.EXISTENCE
    ]


# The condition-phase row streams an UNNEST or a WINDOW is never built over.
_SKIPPED_CONDITION_STREAMS: dict[Derivation | None, tuple[Derivation, ...]] = {
    Derivation.UNNEST: (Derivation.BASIC, Derivation.FILTER, Derivation.WINDOW),
    Derivation.WINDOW: (Derivation.WINDOW,),
}


def read_row_parents(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> list[str]:
    """The row parents `gid` is built over: an UNNEST or a WINDOW skips a
    condition-phase row stream, whose rows the condition already narrowed.
    One whose value an atom `gid` applies reads is kept when another atom
    thinned `gid`'s rows: the WHERE-scope rank ranks every row, and computed
    inline it would rank only the rows kept."""
    skipped = _SKIPPED_CONDITION_STREAMS.get(attrs[gid].derivation, ())
    gated = {
        arg.address for atom in attrs[gid].condition_atoms for arg in atom.row_arguments
    }
    return [
        pgid
        for pgid in row_parents(group_graph, group_edges, gid)
        if not (
            attrs[pgid].depth_label == DepthLabel.D1
            and attrs[pgid].derivation in skipped
            and not (
                gated & set(attrs[pgid].primary_members)
                and _thinned_past(group_graph, attrs, gid, pgid)
            )
        )
    ]


def tests_beside_grouping(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: Mapping[str, GroupAttrs | GroupBucket],
    gid: str,
) -> bool:
    """`gid` is a scalar reading an aggregate or a window beside a value the
    WHERE tests, so it applies the test on its own rows."""
    feeders = [p for p in group_graph.predecessors(gid) if p in attrs]
    return (
        attrs[gid].derivation == Derivation.BASIC
        and any(edge_kind(group_edges, p, gid) == EdgeKind.CONSTRAINT for p in feeders)
        and any(
            edge_kind(group_edges, p, gid) == EdgeKind.LINEAGE
            and attrs[p].derivation in ROW_SHAPE_BARRIER_DERIVATIONS
            for p in feeders
        )
    )


def _thinned_past(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str, twin: str
) -> bool:
    """An atom outside `twin`'s lineage filters the rows `gid` reads. One
    reading the twin's value is the gate itself, tested after."""
    twin_side = nx.ancestors(group_graph, twin) | {twin}
    twin_values = set(attrs[twin].primary_members)
    return any(
        not {arg.address for arg in atom.row_arguments} & twin_values
        for other in (nx.ancestors(group_graph, gid) | {gid}) - twin_side
        if other in attrs
        for atom in attrs[other].condition_atoms
    )


GroupedRowMemo = dict[str, tuple[frozenset[str], bool] | None]


def reads_grouped_rows_only(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    memo: GroupedRowMemo,
) -> bool:
    """`gid` is built off aggregates alone, so its rows are one per their
    grain and carry no row parent's columns (`_grouped_row_grain`)."""
    found = _grouped_rows(group_graph, group_edges, attrs, gid, memo)
    return found is not None and found[1]


def _grouped_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    memo: GroupedRowMemo,
) -> tuple[frozenset[str], bool] | None:
    if gid in memo:
        return memo[gid]
    memo[gid] = None
    memo[gid] = _walk_grouped_rows(group_graph, group_edges, attrs, gid, memo)
    return memo[gid]


def _walk_grouped_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    memo: GroupedRowMemo,
) -> tuple[frozenset[str], bool] | None:
    if attrs[gid].derivation in GROUPING_DERIVATIONS:
        return attrs[gid].grain_components, True
    if attrs[gid].derivation != Derivation.BASIC:
        return None
    parents = [p for p in row_parents(group_graph, group_edges, gid) if p in attrs]
    found = {
        p: _grouped_rows(group_graph, group_edges, attrs, p, memo) for p in parents
    }
    grouped = {p: f for p, f in found.items() if f is not None}
    if not grouped:
        return None
    supplied = frozenset().union(*(attrs[p].output_concepts for p in grouped))
    reads = set(attrs[gid].input_concepts)
    if any(
        not supplied.issuperset(reads.intersection(attrs[p].output_concepts))
        for p in parents
        if p not in grouped
    ):
        return attrs[gid].grain_components, False
    return (
        frozenset().union(*(grain for grain, _ in grouped.values())),
        all(pure for _, pure in grouped.values()),
    )


def shape_through_bridges(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    order: Sequence[str],
) -> None:
    """A group whose merge plan elects a shaped bridge holds that bridge's
    rows (q64: a rowset across a `union join`), and so does every group its
    rows flow to. `order` is the build order, which puts a bridge before its
    consumer though no edge does."""
    bridged: set[str] = set()
    for gid in (g for g in order if g in attrs):
        if any(b in attrs and attrs[b].shapes_rows for b in attrs[gid].bridges) or (
            bridged & set(lineage_predecessors(group_graph, group_edges, gid))
        ):
            bridged.add(gid)
            attrs[gid].shapes_rows = True


def _lineage_parents_by_address(
    concept_edges: EdgeMap, concept_attrs: dict[str, ConceptAttrs]
) -> dict[str, set[str]]:
    lineage_parents: dict[str, set[str]] = {}
    for u, v in lineage_edges(concept_edges):
        u_addr = concept_attrs[u].address
        v_addr = concept_attrs[v].address
        lineage_parents.setdefault(v_addr, set()).add(u_addr)
    return lineage_parents


def _source_grain_by_address(
    concept_graph: nx.DiGraph, concept_attrs: dict[str, ConceptAttrs]
) -> dict[str, frozenset[str]]:
    source_grain: dict[str, frozenset[str]] = {}
    for node in concept_graph.nodes:
        address = concept_attrs[node].address
        grain = concept_attrs[node].grain_components
        if grain:
            source_grain[address] = frozenset(grain)
    return source_grain


def _scoped_axis_mates(environment: BuildEnvironment) -> dict[str, frozenset[str]]:
    """Each STATEMENT-scoped join axis member -> the OTHER sides' members. They
    are alternative physical columns for one logical axis, so a group that owns
    one of them owns the axis. Global `merge` identities are excluded (they pair
    INNER and never redefine row identity) EXCEPT a merge whose collapsed
    member keeps a computed origin (`merge recursive_parent into
    root_parent.id`): that is the same axis-equality-between-different-lineages
    as a statement relation, and the concept graph re-injects it with RELATION
    edges, so its members must count as axis mates or the computing group never
    exposes the axis and is dropped from the FINAL cover."""
    scoped = set(_statement_scoped_relation_members(environment)) | set(
        computed_origin_relation_members(environment)
    )
    mates: dict[str, set[str]] = {}
    for canonical, members in environment.scoped_join_key_groups.items():
        relation = {canonical, *members} & scoped
        for address in relation:
            mates.setdefault(address, set()).update(relation - {address})
    return {address: frozenset(other) for address, other in mates.items()}


@dataclass(frozen=True)
class Demand:
    """What every demand pass over one statement reads besides the group
    graph: the concept graph, the select, and the axes the statement relates.
    Both passes, before the rehome and after injection, read the same one."""

    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    rollup_padded: frozenset[str]
    scoped_axis_mates: dict[str, frozenset[str]] = field(default_factory=dict)
    relation_edge_members: frozenset[str] = frozenset()
    keyspace: Keyspace = field(default_factory=Keyspace)

    # Read off the concept graph, the select and the environment, which no
    # step after the concept graph is built changes: each is stated once,
    # whichever step reads it first.
    @cached_property
    def attr_closures(self) -> AttrClosures:
        return AttrClosures(self.concept_attrs)

    @cached_property
    def output_addresses(self) -> frozenset[str]:
        return frozenset(c.address for c in self.mandatory_list)

    @cached_property
    def key_addresses(self) -> frozenset[str]:
        return frozenset(
            a.address for a in self.concept_attrs.values() if a.purpose == Purpose.KEY
        )

    @cached_property
    def lineage_parents(self) -> dict[str, set[str]]:
        return _lineage_parents_by_address(self.concept_edges, self.concept_attrs)

    @cached_property
    def source_grain(self) -> dict[str, frozenset[str]]:
        return _source_grain_by_address(self.concept_graph, self.concept_attrs)

    @cached_property
    def pseudonym_mates(self) -> dict[str, frozenset[str]]:
        mates: dict[str, set[str]] = {}
        for ca in self.concept_attrs.values():
            for twin in ca.pseudonyms:
                mates.setdefault(twin, set()).add(ca.address)
                mates.setdefault(ca.address, set()).add(twin)
        return {k: frozenset(v) for k, v in mates.items()}

    @cached_property
    def null_extending_relations(self) -> frozenset[str]:
        return _statement_relation_addresses(self.environment)

    @cached_property
    def scan_relation_members(self) -> tuple[str, ...]:
        """Non-ROWSET members of the statement's authored relations, the axis
        vocabulary a fresh scan may advertise (`_concept_sets`)."""
        environment = self.environment
        out: list[str] = []
        for member in sorted(_statement_scoped_relation_members(environment)):
            concept = environment.concepts.get(member)
            if concept is not None and concept.derivation != Derivation.ROWSET:
                out.append(member)
        return tuple(out)


@dataclass(frozen=True)
class _GroupGraphInputs:
    """The statement every group-graph step reads."""

    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    conditions: list[BuildWhereClause]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    datasources: Sequence[BuildDatasource]
    staged_conditions: list[BuildWhereClause] | None
    keyspace: Keyspace
    demand: Demand
    condition_arg_addresses: frozenset[str]


@dataclass(frozen=True)
class _BuiltGroups:
    """The group graph the later steps rewrite in place."""

    graph: nx.DiGraph
    edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    buckets: dict[str, GroupBucket]


@plan_trace.off_clock
def trace_group_graph(
    title: str,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    elections: Mapping[str, object] | None = None,
) -> None:
    if plan_trace.active():
        plan_trace.record(
            title,
            plan_trace.GroupGraphStep(
                graph=plan_trace.graph(group_graph, group_edges, attrs),
                elections={
                    k: plan_trace.jsonable(v) for k, v in (elections or {}).items()
                },
            ),
        )
