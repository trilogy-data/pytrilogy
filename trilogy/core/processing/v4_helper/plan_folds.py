"""The build order, the plan before any fold, and the inline fold: which
groups every reader computes inline, read through their parents in place."""

from collections.abc import (
    Mapping,
)
from dataclasses import dataclass
from dataclasses import replace as dc_replace

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.processing.grain_utility import grain_claim_unheld
from trilogy.utility import unique

from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    dependency_subgraph,
    edge_kind,
    existence_predecessors,
    feeds_existence,
)
from .existence_wiring import (
    _lineage_existence_arg_groups,
)
from .final_cover import record_twin_reuse
from .group_build import planned_span_scope
from .group_graph_base import (
    read_row_parents,
    row_parents,
)
from .history import V4History
from .models import (
    GroupAttrs,
)
from .projection import (
    concept_satisfiable,
    filter_row_predicate,
    lineage_crosses_row_shape_barrier,
    satisfiable_from,
)
from .renders import renders
from .source_request import SourceRequest
from .source_search import scan_regroups
from .strategy_common import (
    _aggregate_row_preserving_inputs,
    _concept_at,
    _concepts_at,
    _filter_intrinsic_pushdown_safe,
    _FoldPlan,
    _Plan,
    _read_parents_in_place,
    _readers,
    _row_argument_addresses,
    _row_lineage_closure,
    _select_addresses,
    _shown_by_statement,
    under_span_scope,
)


def _nonstandard_grouping_key_addresses(
    environment: BuildEnvironment, attrs: dict[str, GroupAttrs], gid: str
) -> set[str]:
    """Grouping-key addresses of this group's non-standard (ROLLUP/CUBE/
    GROUPING SETS) aggregate members, across the `by` spec and every grouping
    set."""
    for addr in attrs[gid].primary_members:
        concept = _concept_at(environment, addr)
        grouping = environment.pass_of(concept) if concept else None
        if grouping is not None:
            return set(grouping.keys)
    return set()


def _provider_feeds_other_grouping(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    provider: str,
    consumer: str,
) -> bool:
    return any(
        successor not in (consumer, FINAL_NODE_ID)
        and attrs[successor].derivation in GROUPING_DERIVATIONS
        for successor in group_graph.successors(provider)
    )


@dataclass
class _PlannedReads:
    """The fold read off stage-2 facts: what each group renders, and the
    derivations above it."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    rendered: dict[str, frozenset[str]]
    decided: set[str]
    environment: BuildEnvironment
    g: ReferenceGraph
    history: V4History
    # a ROOT's scan verdict: the search behind it is asked once per plan
    scans: dict[str, bool]
    arms_delivered: bool
    mandatory_list: list[BuildConcept]

    def over(
        self, rendered: dict[str, frozenset[str]], before: list[str]
    ) -> "_PlannedReads":
        """These reads once the plan renders `rendered`, the groups of `before`
        still in it decided. The scan verdicts stay shared."""
        return dc_replace(
            self,
            rendered=rendered,
            decided={gid for gid in before if gid in self.attrs},
        )

    def has(self, gid: str) -> bool:
        return gid in self.rendered

    def outputs(self, gids: list[str]) -> set[str]:
        return set().union(*(self.rendered[gid] for gid in gids))

    def barrier(self, gid: str) -> bool:
        return any(
            self.attrs[g].derivation in _BARRIER_DERIVATIONS
            or (self.attrs[g].derivation == Derivation.ROOT and self._scan_groups(g))
            for g in {gid, *nx.ancestors(self.group_graph, gid)}
            if g in self.attrs
        )

    def _scan_groups(self, gid: str) -> bool:
        """Whether a ROOT's scan dedups its rows (`scan_regroups`), asked under
        the scope its build searches under."""
        if gid not in self.scans:
            scope = planned_span_scope(
                self.group_graph, self.attrs, gid, self.environment
            )
            with under_span_scope(self.environment, scope):
                self.scans[gid] = self._scan(self.attrs[gid], self.arms_delivered)
        return self.scans[gid]

    def _scan(self, group: GroupAttrs, arm_local: bool) -> bool:
        return scan_regroups(
            SourceRequest(
                outputs=_concepts_at(self.environment, _select_addresses(group)),
                environment=self.environment,
                graph=self.g,
                history=self.history,
                conditions=where_of(group.condition_atoms),
                arm_local=arm_local,
            )
        )

    def regroups(self, outputs: list[BuildConcept], gids: list[str]) -> bool:
        if len(gids) != 1:
            return False
        environment = self.environment
        held = self.rendered[gids[0]]
        concepts = _concepts_at(environment, sorted(held))
        grain = set(
            BuildGrain.from_concepts(concepts, environment=environment).components
        )
        by_address = {c.address: c for c in concepts}
        widened = list(outputs) + [
            by_address[k]
            for o in outputs
            if o.lineage is not None and o.grain is not None
            for k in sorted(o.grain.components)
            if k in by_address and k not in {c.address for c in outputs}
        ]
        return grain_claim_unheld(
            unique(widened, "address"), grain, set(held), environment
        )

    def twin_emits(
        self, attrs: dict[str, GroupAttrs], addresses: set[str], skip: str | None
    ) -> bool:
        return any(
            other != skip
            and other in self.rendered
            and attrs[other].depth_label == DepthLabel.D1
            and self._computes(other, addresses & self.rendered[other])
            for other in self.decided
        )

    def _computes(self, gid: str, addresses: set[str]) -> bool:
        """Whether `gid`'s node computes any of `addresses`: a row stream
        computes a member only off what its row parents render."""
        if self.attrs[gid].derivation in (Derivation.ROOT, *_BARRIER_DERIVATIONS):
            return bool(addresses)
        available = self.outputs(
            read_row_parents(self.group_graph, self.group_edges, self.attrs, gid)
        )
        return any(
            (concept := _concept_at(self.environment, a)) is None
            or concept_satisfiable(concept, available)
            for a in addresses
        )


_BARRIER_DERIVATIONS = {*GROUPING_DERIVATIONS, Derivation.ROWSET}


def _projects_parent_rows(
    plan: _Plan, reads: _PlannedReads, gid: str, parents: list[str]
) -> bool:
    """Whether `gid`'s node would project its parents' rows as they stand: no
    WHERE, no regroup, no subselect. Read off the graph and what `reads` says
    of the parents, the way its generator would, so the answer needs no node
    of `gid`'s own."""
    group_graph, group_edges, environment = (
        plan.group_graph,
        plan.group_edges,
        reads.environment,
    )
    a = plan.attrs[gid]
    if a.condition_atoms or existence_predecessors(group_graph, group_edges, gid):
        return False
    available = reads.outputs(parents)
    outputs = satisfiable_from(
        _concepts_at(environment, _select_addresses(a)), available
    )
    if _lineage_existence_arg_groups(outputs):
        return False
    if a.derivation == Derivation.FILTER:
        # a semijoin RHS is built as the set it feeds
        if feeds_existence(group_graph, group_edges, gid):
            return False
        narrows = _filter_intrinsic_pushdown_safe(
            group_graph, plan.attrs, gid, outputs, reads.mandatory_list, environment
        )
        sets = _shown_by_statement(reads.mandatory_list, environment)
        return filter_row_predicate(outputs, available, narrows, sets) is None
    return not reads.regroups(outputs, parents)


def _aggregate_inlines(
    plan: _Plan, reads: _PlannedReads, consumer: str, gid: str
) -> bool:
    """Whether aggregate `consumer` computes its row-preserving input `gid`
    inline, reading `gid`'s parents in its place. Decided from the graph and
    those parents' nodes and never from a node of `gid`'s own, so a group
    every reader inlines is not built (`_inlined_by_every_reader`)."""
    attrs, environment = plan.attrs, reads.environment
    a = attrs[gid]
    members = set(a.primary_members)
    if (
        a.derivation not in ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS
        or a.derivation == Derivation.ROOT
        # Preserve a provider shared by grouping consumers. Re-rooting only
        # this aggregate forces the other grouping branch to retain the
        # projection, then rejoin it. Row-preserving consumers can still
        # inline independently and fold later.
        or _provider_feeds_other_grouping(plan.group_graph, attrs, gid, consumer)
        or _group_filter_has_existence(attrs, environment, gid)
    ):
        return False
    if not members <= _aggregate_row_preserving_input_addresses(
        _concepts_at(environment, attrs[consumer].primary_members),
        environment.partial_sources,
    ):
        return False
    # A derived key of the consumer's ROLLUP/CUBE/GROUPING SETS spec must stay
    # materialized by its own projection: folding it re-renders the key inline
    # from its source columns, and grouping(<key>) then names an expression
    # the GROUP BY clause doesn't.
    if members & _nonstandard_grouping_key_addresses(environment, attrs, consumer):
        return False
    # Don't fold a row-preserving group whose output is also produced by
    # another already-built node (a condition-phase twin materialized as its
    # own CTE). Folding re-roots the aggregate on the grandparent, but the
    # resolver then binds the folded column to that sibling CTE, which isn't
    # in the aggregate's FROM: a dangling reference.
    if reads.twin_emits(attrs, members, skip=gid):
        return False
    parents = [
        pgid
        for pgid in row_parents(plan.group_graph, plan.group_edges, gid)
        if reads.has(pgid)
    ]
    if not parents or any(reads.barrier(pgid) for pgid in parents):
        return False
    return _projects_parent_rows(plan, reads, gid, parents) and _group_renderable_from(
        attrs, environment, gid, reads.outputs(parents)
    )


def _aggregate_input_groups(plan: _Plan, reads: _PlannedReads, gid: str) -> list[str]:
    """The groups aggregate `gid` reads: in place of each input it computes
    inline, that input's own parents; to a fixed point, since those may be
    inlined too."""
    group_graph, group_edges = plan.group_graph, plan.group_edges
    candidates = [
        pgid
        for pgid in read_row_parents(group_graph, group_edges, plan.attrs, gid)
        if reads.has(pgid)
    ]
    while True:
        expanded: list[str] = []
        for pgid in candidates:
            if _aggregate_inlines(plan, reads, gid, pgid):
                expanded.extend(
                    fgid
                    for fgid in row_parents(group_graph, group_edges, pgid)
                    if reads.has(fgid)
                )
            else:
                expanded.append(pgid)
        deduped = list(dict.fromkeys(expanded))
        if deduped == candidates:
            return candidates
        candidates = deduped


def _raise_if_inlined_input_is_unreadable(
    reads: _PlannedReads, gid: str, inputs: list[str]
) -> None:
    """The groups folded into aggregate `gid` are never built, so nothing else
    can supply their members: the groups it reads must render each, and no
    condition-phase twin built before it may compute one."""
    available = reads.outputs([pgid for pgid in inputs if reads.has(pgid)])
    unreadable = [
        address
        for address in reads.attrs[gid].inlined_members
        if reads.twin_emits(reads.attrs, {address}, skip=None)
        or (concept := _concept_at(reads.environment, address)) is None
        or not concept_satisfiable(concept, available)
    ]
    if unreadable:
        raise ValueError(
            f"[v4] {gid} was planned to compute {unreadable} inline, but its "
            "parents cannot render them. This is a planner bug."
        )


def _condition_twins(attrs: dict[str, GroupAttrs], gid: str) -> list[str]:
    """The condition-phase groups the graph shows carrying `gid`'s members."""
    members = set(attrs[gid].primary_members)
    return [
        other
        for other, o in attrs.items()
        if other not in (gid, FINAL_NODE_ID)
        and o.depth_label == DepthLabel.D1
        and members & {*_select_addresses(o), *o.primary_members}
    ]


def _reader_inlines(plan: _Plan, reads: _PlannedReads, reader: str, gid: str) -> bool:
    """Whether `reader` computes `gid` inline: an aggregate that does, or an
    input its own aggregates inline, and `gid` with it."""
    group_graph, group_edges, attrs = plan.group_graph, plan.group_edges, plan.attrs
    if edge_kind(group_edges, gid, reader) == EdgeKind.EXISTENCE:
        return False
    above = (
        [reader]
        if attrs[reader].derivation == Derivation.AGGREGATE
        else _readers(group_graph, reader)
    )
    if not above or not all(
        attrs[aggregate].derivation == Derivation.AGGREGATE
        and _aggregate_inlines(plan, reads, aggregate, gid)
        for aggregate in above
    ):
        return False
    if above == [reader]:
        return True
    # the reader's fold is decided off its parents' nodes, `gid`'s in its place
    if any(
        pgid != gid and not reads.has(pgid)
        for pgid in row_parents(group_graph, group_edges, reader)
    ):
        return False
    return _inlined_by_every_reader(_folded(plan, gid), reads, reader)


def _inlined_by_every_reader(plan: _Plan, reads: _PlannedReads, gid: str) -> bool:
    """Whether no node of `gid`'s own would ever be read: every group reading
    it computes it inline (`_reader_inlines`), and the FINAL takes what it
    exposes from those readers or from its parents."""
    group_graph, group_edges, attrs = plan.group_graph, plan.group_edges, plan.attrs
    a = attrs[gid]
    readers = _readers(group_graph, gid)
    if not readers:
        return False
    # the cheap set tests first: the reader checks below recurse, and copy the
    # group graph to judge a fold
    final_reads = {c.address for c in reads.mandatory_list} | _row_argument_addresses(
        attrs[FINAL_NODE_ID].condition_atoms
    )
    # its rows are its parents' rows, so what it passes through they carry
    carried: set[str] = set().union(
        *(attrs[r].output_concepts for r in readers),
        *(attrs[p].output_concepts for p in row_parents(group_graph, group_edges, gid)),
    )
    if not set(a.output_concepts) & final_reads <= carried:
        return False
    if not all(_reader_inlines(plan, reads, reader, gid) for reader in readers):
        return False
    # a condition-phase twin built between here and a reader would veto the
    # reader's fold, unless it is folded too: a reader folded with `gid`, or a
    # twin its own readers inline
    folded = {r for r in readers if attrs[r].derivation != Derivation.AGGREGATE}
    twins = [t for t in _condition_twins(attrs, gid) if t not in folded]
    if twins and a.depth_label == DepthLabel.D1:
        return False
    return all(_inlined_by_every_reader(plan, reads, twin) for twin in twins)


def _folded(plan: _Plan, gid: str) -> _Plan:
    """The plan as it would stand with `gid` folded; the plan's own is left as
    it is. A fold rewrites only its readers' attrs."""
    graph, edges = plan.group_graph.copy(), dict(plan.group_edges)
    folded = dict(plan.attrs)
    for reader in _readers(plan.group_graph, gid):
        folded[reader] = dc_replace(plan.attrs[reader])
    _read_parents_in_place(graph, edges, folded, gid)
    return _Plan(graph, edges, folded)


def _aggregate_row_preserving_input_addresses(
    outputs: list[BuildConcept], partials: Mapping[str, BuildConcept]
) -> set[str]:
    addresses: set[str] = set()
    for concept in outputs:
        for input_concept in _aggregate_row_preserving_inputs(concept, partials):
            addresses.update(arg.address for arg in _row_lineage_closure(input_concept))
    return addresses


def _group_filter_has_existence(
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    gid: str,
) -> bool:
    for addr in attrs[gid].primary_members:
        concept = _concept_at(environment, addr)
        if not concept or not isinstance(concept.lineage, BuildFilterItem):
            continue
        if any(concept.lineage.where.existence_arguments):
            return True
    return False


def _group_renderable_from(
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    gid: str,
    available: set[str],
) -> bool:
    for addr in attrs[gid].primary_members:
        concept = _concept_at(environment, addr)
        if (
            concept is None
            or lineage_crosses_row_shape_barrier(concept)
            or not concept_satisfiable(concept, available)
        ):
            return False
    return True


def _topological_order(group_graph: nx.DiGraph, group_edges: EdgeMap) -> list[str]:
    """Topological order across all dependency edge kinds (lineage /
    constraint / existence). Each kind expresses a different dataflow
    relationship downstream, but all of them require the source group to
    be built before the consumer: a constraint sibling has to be
    JOIN-ready, an existence source has to be subselect-ready.

    A cycle means no build order exists, which is always a planner bug.
    Raising is deliberate: an empty order would build nothing, fall through
    to a partial plan, and return rows, turning an unorderable dependency
    into a silently dropped filter."""
    dep_graph = dependency_subgraph(group_graph, group_edges)
    try:
        return list(nx.topological_sort(dep_graph))
    except nx.NetworkXUnfeasible as exc:
        cycle = nx.find_cycle(dep_graph)
        raise UnresolvableQueryException(
            "Query planning produced a circular dependency between group nodes, "
            f"so there is no valid build order: {cycle}"
        ) from exc


def _inlined_groups(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    order: list[str],
    environment: BuildEnvironment,
    mandatory_list: list[BuildConcept],
    g: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> "_FoldPlan":
    """The inline fold, decided before anything is built. Each group is
    judged in build order off what the groups before it render, over a copy of
    the plan the folds before it are applied to; each aggregate's inputs over
    the plan every fold is applied to."""
    graph, edges = group_graph.copy(), dict(group_edges)
    planned = {gid: dc_replace(a) for gid, a in attrs.items()}
    rendered = renders(graph, edges, planned, environment)
    base = _PlannedReads(
        graph,
        edges,
        planned,
        rendered,
        set(),
        environment,
        g,
        history,
        {},
        arms_delivered,
        mandatory_list,
    )
    plan = _Plan(graph, edges, planned)
    inlined: set[str] = set()
    for idx, gid in enumerate(order):
        if gid == FINAL_NODE_ID:
            continue
        reads = base.over(rendered, order[:idx])
        if _inlined_by_every_reader(plan, reads, gid):
            inlined.add(gid)
            _read_parents_in_place(graph, edges, planned, gid)
            rendered = renders(graph, edges, planned, environment)
    aggregate_inputs: dict[str, list[str]] = {}
    for idx, gid in enumerate(order):
        if gid not in planned or planned[gid].derivation != Derivation.AGGREGATE:
            continue
        reads = base.over(rendered, order[:idx])
        aggregate_inputs[gid] = _aggregate_input_groups(plan, reads, gid)
        _raise_if_inlined_input_is_unreadable(reads, gid, aggregate_inputs[gid])
    return _FoldPlan(inlined, aggregate_inputs, rendered)


def _build_plan_folds(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> tuple[list[str], _Plan, _FoldPlan]:
    """The build order, the plan before any fold, and the inline fold."""
    order = _topological_order(group_graph, group_edges)
    record_twin_reuse(group_graph, group_edges, order, attrs)
    readers = _Plan(
        group_graph.copy(),
        dict(group_edges),
        {gid: dc_replace(a) for gid, a in attrs.items()},
    )
    folds = _inlined_groups(
        group_graph,
        group_edges,
        attrs,
        order,
        environment,
        mandatory_list,
        g,
        history,
        arms_delivered,
    )
    return order, readers, folds
