"""The reads the group graph elects and applies: grouping providers, folds,
regrafts onto a candidate parent and the projections placed for them."""

from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.environment import (
    BuildEnvironment,
)
from trilogy.core.models.keyspace import Keyspace

from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    add_edge,
    edge_kind,
    feeds_only_sets,
    lineage_predecessors,
    only_a_set,
    remove_edge,
)
from .functional_dependency import (
    concept_attr_fd_determines,
)
from .group_graph_base import (
    _BuiltGroups,
    _grain_determines,
    _GroupGraphInputs,
    trace_group_graph,
)
from .group_graph_sets import _concept_sets
from .models import (
    ConceptAttrs,
    ConceptSets,
    GroupAttrs,
    GroupBucket,
    RootReason,
    pairing_keys,
)
from .network_nulls import takes_a_default

_REGRAFTABLE_DERIVATIONS: set[Derivation] = {
    Derivation.BASIC,
    Derivation.WINDOW,
}


def _elect_and_apply_reads(stmt: _GroupGraphInputs, built: _BuiltGroups) -> ConceptSets:
    """State the concept sets, elect folds, grouping providers and projections,
    then apply them; return the stated sets."""
    graph, edges, attrs, buckets = built.graph, built.edges, built.attrs, built.buckets
    sets = _concept_sets(graph, edges, attrs, buckets, stmt.demand)
    folds = _elect_folds(graph, edges, attrs, sets, stmt.concept_attrs)
    grouping = _elect_grouping_providers(graph, attrs, sets, stmt.environment, folds)
    placed = _place_projections(graph, edges, attrs, buckets, grouping)
    trace_group_graph(
        "concept sets stated, window folds and grouping providers elected,"
        " projections placed",
        graph,
        edges,
        attrs,
        {
            "concept sets": sets,
            "window folds": folds,
            "grouping providers": grouping,
            "projections placed": placed,
        },
    )
    _fold_groups(graph, edges, attrs, buckets, folds)
    if folds:
        trace_group_graph("window folds absorbed", graph, edges, attrs)
    _apply_reads(
        graph,
        edges,
        attrs,
        sets,
        buckets,
        stmt.concept_attrs,
        stmt.environment,
        placed,
    )
    trace_group_graph("sources regrafted", graph, edges, attrs)
    _read_through_groupings(graph, edges, attrs, sets, stmt)
    trace_group_graph("sources read through groupings", graph, edges, attrs)
    return sets


def _read_through_groupings(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    stmt: _GroupGraphInputs,
) -> None:
    """Drop an aggregate's edge from the rows a grouping it re-aggregates was
    built from, where that grouping's grain fixes what it takes off them and a
    region of the rows carries it (`max(x) by pop` over `max(x) by city`): the
    grouping carries it (`pop`) up, and the region's rows group once. What no
    region carries would only widen the rows the grouping reads."""
    for gid in list(group_graph.nodes):
        if gid == FINAL_NODE_ID or attrs[gid].derivation != Derivation.AGGREGATE:
            continue
        parents = lineage_predecessors(group_graph, group_edges, gid)
        groupings = [p for p in parents if attrs[p].derivation == Derivation.AGGREGATE]
        if len(groupings) != 1 or attrs[groupings[0]].label != attrs[gid].label:
            continue
        grouping = groupings[0]
        rest = (sets.inputs_of(gid) | attrs[gid].grain_components) - (
            attrs[grouping].grain_components.union(attrs[grouping].primary_members)
        )
        rows = lineage_predecessors(group_graph, group_edges, grouping)
        if not (
            _grain_determines(stmt.environment, attrs[grouping].grain_components, rest)
            and _a_region_carries(stmt.keyspace, rest)
        ):
            continue
        for parent in parents:
            if (
                parent in rows
                and attrs[parent].derivation == Derivation.ROOT
                and (
                    rest <= sets.outputs_of(parent) | set(attrs[parent].primary_members)
                )
            ):
                remove_edge(group_graph, group_edges, parent, gid)


def _a_region_carries(keyspace: Keyspace, addresses: frozenset[str]) -> bool:
    return any(
        region.has_own_rows and all(keyspace.carried_on(a, region) for a in addresses)
        for region in keyspace.live_regions
    )


@dataclass(frozen=True)
class RowProvider:
    """The row source a group is re-homed onto: the parent it reads, the
    lineage parents that parent replaces, and the dimension ROOT minted for
    it. A placement drops; a dimension read drops and mints; a sibling or
    spine read holds only the parent."""

    parent: str | None
    drop: frozenset[str] = frozenset()
    minted: GroupBucket | None = None


def _feeds_a_set(group_graph: nx.DiGraph, group_edges: EdgeMap, gid: str) -> bool:
    """Some reader of `gid` is a set or feeds only sets."""
    return any(
        only_a_set(group_graph, group_edges, reader)
        or feeds_only_sets(group_graph, group_edges, reader)
        for reader in group_graph.successors(gid)
        if reader != FINAL_NODE_ID
    )


@dataclass(frozen=True)
class _Regraft:
    """The group being re-sourced and what a sibling must hold to source it."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    sets: ConceptSets
    gid: str
    needed: frozenset[str]
    # Concepts a partial-coverage spine may lean on for the inputs it lacks.
    pred_outputs: set[str]
    ancestors: set[str]
    paired_downstream: bool
    allow_partial: bool
    environment: BuildEnvironment | None

    @property
    def current(self) -> GroupAttrs:
        return self.attrs[self.gid]


def _regraft(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    gid: str,
    needed: frozenset[str],
    allow_partial: bool,
    environment: BuildEnvironment | None,
) -> _Regraft:
    pred_outputs: set[str] = set()
    if allow_partial:
        for pred in lineage_predecessors(group_graph, group_edges, gid):
            pred_outputs |= sets.outputs_of(pred)
    return _Regraft(
        group_graph,
        group_edges,
        attrs,
        sets,
        gid,
        needed,
        pred_outputs,
        nx.ancestors(group_graph, gid),
        any(reader != FINAL_NODE_ID for reader in group_graph.successors(gid)),
        allow_partial,
        environment,
    )


def _sibling_kind(req: _Regraft, candidate: str) -> bool:
    """A non-ROOT/BASIC group of `gid`'s label that holds rows of its own."""
    if candidate in (req.gid, FINAL_NODE_ID):
        return False
    cattrs = req.attrs[candidate]
    if cattrs.derivation in {Derivation.ROOT, Derivation.BASIC}:
        return False
    if cattrs.label != req.current.label:
        return False
    # a set holds only the rows its own condition kept, and a group only
    # sets read the rows the set reads
    return not (
        only_a_set(req.group_graph, req.group_edges, candidate)
        or feeds_only_sets(req.group_graph, req.group_edges, candidate)
    )


def _drops_paired_keys(req: _Regraft, candidate: str) -> bool:
    # a redirect onto grouped rows keeps only their keys: a reader pairing
    # `gid` with other rows on its own grain finds none of it there
    # Nor for FINAL off a group a set reads: its keys are the set's
    # grouping, not `gid`'s (`Filters.regraft_keeps_paired_key`)
    return (
        (
            req.paired_downstream
            or _feeds_a_set(req.group_graph, req.group_edges, candidate)
        )
        and req.attrs[candidate].derivation in GROUPING_DERIVATIONS
        and not pairing_keys(req.current.grain_components)
        <= req.sets.outputs_of(candidate)
    )


def _partial_spine(req: _Regraft, candidate: str, covered: frozenset[str]) -> bool:
    # Partial spine: join-bearing, so gate for safety only. Any
    # non-ROOT/BASIC sibling at the BASIC's exact grain (1:1, no fan-out)
    # is eligible iff the inputs it lacks are already built upstream; the
    # right one is chosen by depth below, not by derivation type.
    current = req.current
    return (
        req.allow_partial
        and current.derivation == Derivation.BASIC
        and _same_rows(
            req.attrs[candidate].grain_components,
            current.grain_components,
            req.environment,
        )
        and (req.needed - covered) <= req.pred_outputs
    )


def _regraft_score(req: _Regraft, candidate: str) -> tuple[int, ...] | None:
    """How well `candidate` sources `gid`'s inputs, or None if it cannot."""
    if not _sibling_kind(req, candidate):
        return None
    candidate_ancestors = nx.ancestors(req.group_graph, candidate)
    if not (req.ancestors & candidate_ancestors) or req.gid in candidate_ancestors:
        return None
    covered = req.needed & req.sets.outputs_of(candidate)
    if not covered:
        return None
    full = covered >= req.needed
    if full and _drops_paired_keys(req, candidate):
        return None
    if not full and not _partial_spine(req, candidate, covered):
        return None
    # Selection: full coverage (a single redirect, no join) always wins.
    # Among partial spines, prefer the DEEPEST same-grain candidate (most
    # ancestors), the most-derived stream at that grain: every shallower
    # same-grain node folds into it and nothing downstream remains to
    # re-join, so a window built over the base aggregate beats the bare
    # aggregate without naming a type. Coverage then breaks ties (fewer
    # remainder joins), then grouping, then richness.
    return (
        int(full),
        len(candidate_ancestors),
        len(covered),
        int(req.attrs[candidate].derivation in GROUPING_DERIVATIONS),
        len(req.sets.outputs_of(candidate)),
    )


def _regraft_candidate(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    gid: str,
    *,
    allow_partial: bool,
    environment: BuildEnvironment | None = None,
) -> str | None:
    """Find the richest row-compatible sibling to source `gid`'s inputs.

    A candidate must share an ancestor with `gid` (row-compatible), carry `gid`'s
    label, not be a descendant of `gid`, and cover some of its inputs.

    With `allow_partial=False` the candidate must cover *all* of `gid`'s inputs:
    `gid` is redirected onto it as a single parent, no join, so grain is
    irrelevant.

    With `allow_partial=True` a candidate covering a non-empty *proper subset*
    is also eligible: it becomes the SPINE and the remaining inputs join onto
    it. This lets a scalar BASIC over two sibling aggregates
    (`sum_minus_avg = sum_sales - avg_monthly_sales`) source its spine through
    the most-derived same-grain stream, while the coarser `avg` rides in via
    the BASIC's existing lineage parents, collapsing a redundant intermediate
    merge into a single inline join. The partial case is join-bearing, so it
    is gated: the BASIC's grain must equal the spine's (1:1, no fan-out) and
    every remaining input must already be built by `gid`'s current lineage
    parents. Among eligible spines the DEEPEST (most ancestors) wins, not the
    one with the most coverage: a lag window that exposes only the grain keys
    is preferred over the bare `sum_sales` aggregate it sits downstream of, so
    the aggregate folds in and the window, itself a required output, never
    has to be re-joined.

    Grains are the same rows when each determines the other (`environment`
    given): an aggregate by (item, order) beside a pinned BASIC at the item
    holds its rows once per item. A BASIC reading a region domain keeps that
    edge, so a spine the domain does not feed is padded in the BASIC's own
    merge.
    """
    needed = sets.inputs_of(gid)
    if not needed:
        return None
    # a sibling's rows hold a default for the members it kept alone
    if (
        allow_partial
        and environment is not None
        and _defaults_a_null_member(attrs[gid], environment)
    ):
        return None
    req = _regraft(
        group_graph,
        group_edges,
        attrs,
        sets,
        gid,
        needed,
        allow_partial,
        environment,
    )
    best_gid: str | None = None
    best_score: tuple[int, ...] = ()
    for candidate in group_graph.nodes:
        score = _regraft_score(req, candidate)
        if score is not None and score > best_score:
            best_score = score
            best_gid = candidate
    return best_gid


def _same_rows(
    a: frozenset[str], b: frozenset[str], environment: BuildEnvironment | None
) -> bool:
    """Two grains that key the same rows: equal, or each determining the
    other's extra components (an order beside the item that belongs to it)."""
    if a == b:
        return True
    if environment is None or not a or not b:
        return False
    return (not (b - a) or _grain_determines(environment, a, b - a)) and (
        not (a - b) or _grain_determines(environment, b, a - b)
    )


def _grain_needed_by_independent_sibling(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    provider_gid: str,
    grouping: dict[str, str],
) -> bool:
    """Whether an independent FINAL-bound group co-grains on the provider's grain.

    Grafting the projection onto the provider fuses it into that group, which
    re-labels the provider's grouping key as this alias. Groups inside the
    provider's own lineage follow that relabeling, and so does a projection
    placed at the same provider, but one that merges with it as a separate arm
    does not: it would look for a key that no longer exists and the merge
    would degenerate to a cross join.
    """
    provider_grain = attrs[provider_gid].grain_components
    if not provider_grain:
        return False
    related = (
        nx.ancestors(group_graph, provider_gid)
        | nx.descendants(group_graph, provider_gid)
        | {g for g, p in grouping.items() if p == provider_gid}
        | {gid, provider_gid, FINAL_NODE_ID}
    )
    for other in group_graph.nodes:
        if other in related:
            continue
        if FINAL_NODE_ID not in group_graph.successors(other):
            continue
        if attrs[other].grain_components & provider_grain:
            return True
    return False


def _terminal_basic_grouping_provider(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    gid: str,
    environment: BuildEnvironment,
) -> str | None:
    """Choose a shaped provider for a terminal scalar projection.

    A BASIC inherited from a row stream may retain that stream's physical key
    as a grain-only input even when its expression needs only a grouping key.
    When the projection feeds only FINAL, place it at the deepest grouping
    provider that covers its expression inputs and adopt that provider's grain.
    A grain key the expression itself reads (`coalesce(min(id) by cell, id)`)
    is a genuine input that keeps the projection at row grain, not a
    grain-only passenger, so it stays in the inputs the provider must cover.
    """
    current = attrs[gid]
    if current.derivation != Derivation.BASIC or current.condition_atoms:
        return None
    if any(successor != FINAL_NODE_ID for successor in group_graph.successors(gid)):
        return None
    members = [environment.concepts.get(a) for a in current.primary_members]
    read_by_expression = {
        c.address
        for member in members
        if member is not None and member.lineage is not None
        for c in member.lineage.concept_arguments
    }
    expression_inputs = (sets.inputs_of(gid) - current.grain_components) | (
        read_by_expression & current.grain_components
    )
    if not expression_inputs:
        return None
    # a grain key the statement outputs is no passenger: a provider that drops
    # it (a window over a rollup, ranking without its grouping id) strands it
    contract = attrs[FINAL_NODE_ID].final_contract
    demanded = (
        pairing_keys(current.grain_components) & contract.output_addresses
        if contract is not None
        else frozenset()
    )
    my_ancestors = nx.ancestors(group_graph, gid)
    best_gid: str | None = None
    best_score: tuple[int, int] | None = None
    for candidate in group_graph.nodes:
        if candidate in (gid, FINAL_NODE_ID):
            continue
        candidate_attrs = attrs[candidate]
        if candidate_attrs.derivation not in GROUPING_DERIVATIONS:
            continue
        if candidate_attrs.label != current.label:
            continue
        candidate_ancestors = nx.ancestors(group_graph, candidate)
        if not (my_ancestors & candidate_ancestors):
            continue
        if gid in candidate_ancestors:
            continue
        candidate_outputs = sets.outputs_of(candidate)
        if not (expression_inputs | demanded) <= candidate_outputs:
            continue
        if not candidate_attrs.grain_components <= expression_inputs:
            continue
        score = (len(candidate_ancestors), len(candidate_outputs))
        if best_score is None or score > best_score:
            best_score = score
            best_gid = candidate
    return best_gid


def _unfiltered_root_preds(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    concept_attrs: dict[str, ConceptAttrs],
    gid: str,
) -> list[str] | None:
    """`gid`'s lineage parents when every one is a ROOT no WHERE filters."""
    lineage_preds = lineage_predecessors(group_graph, group_edges, gid)
    root_preds = [
        pred for pred in lineage_preds if attrs[pred].derivation == Derivation.ROOT
    ]
    if not root_preds or len(root_preds) != len(lineage_preds):
        return None
    # a parent the WHERE filters holds the statement's rows; a fresh scan of
    # the dimension does not, and an aggregate over this group would count
    # the rows the WHERE rejected
    if any(
        c.where_row_arg
        and c.label == attrs[pred].label
        and c.address in attrs[pred].primary_members
        for pred in root_preds
        for c in concept_attrs.values()
    ) or any(
        edge_kind(group_edges, feeder, pred) == EdgeKind.CONSTRAINT
        for pred in root_preds
        for feeder in group_graph.predecessors(pred)
    ):
        return None
    return root_preds


def _key_lookup_inputs(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    concept_attrs: dict[str, ConceptAttrs],
    gid: str,
    key: set[str],
) -> list[str] | None:
    """`gid`'s inputs when `key` determines each and a grouping reads at a
    grain holding `key`."""
    inputs = sorted(sets.inputs_of(gid))
    if not inputs:
        return None
    if not all(
        concept_attr_fd_determines(concept_attrs, key, address) for address in inputs
    ):
        return None
    # An aggregate is a function of its grain only over the rows the
    # statement's filters keep: no unfiltered lookup holds its value.
    if any(
        attrs_.address in inputs
        and (
            attrs_.derivation in GROUPING_DERIVATIONS
            or attrs_.aggregate_operator is not None
        )
        for attrs_ in concept_attrs.values()
    ):
        return None
    if not any(
        key <= set(attrs[candidate].grain_components)
        for candidate in group_graph.nodes
        if candidate != FINAL_NODE_ID
        and attrs[candidate].derivation in GROUPING_DERIVATIONS
    ):
        return None
    return inputs


def _defaults_a_null_member(group: GroupAttrs, environment: BuildEnvironment) -> bool:
    """A lookup at a key some table binds `?` holds no row for the NULL member,
    where a default still takes its value."""
    return bool(set(group.grain_components) & environment.unnamed_keys) and any(
        takes_a_default(environment.concepts[m])
        for m in group.primary_members
        if m in environment.concepts
    )


def _synthetic_dimension_regraft_parent(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> RowProvider | None:
    current = attrs[gid]
    if current.derivation != Derivation.BASIC:
        return None
    if _defaults_a_null_member(current, environment):
        return None
    # A condition-phase (d1) group's real input demand only lands when atoms
    # are injected AFTER this regraft runs; a synthetic bucket built from its
    # pre-injection inputs would freeze out the lineage columns the
    # condition's derived arg needs.
    if current.depth_label == DepthLabel.D1:
        return None
    # a pinned value is evaluated on the select's rows: a lookup at its reads'
    # own key holds none its anchors pad (`Pin.lookup_drops_padded_anchor`)
    if sets.pin_anchors.get(gid):
        return None
    key = set(current.grain_components)
    if not key:
        return None
    root_preds = _unfiltered_root_preds(
        group_graph, group_edges, attrs, concept_attrs, gid
    )
    if root_preds is None:
        return None
    inputs = _key_lookup_inputs(group_graph, attrs, sets, concept_attrs, gid, key)
    if inputs is None:
        return None

    dimension_root = _covering_dimension_root(root_preds, inputs, attrs, buckets)
    if dimension_root is not None:
        return RowProvider(
            dimension_root, drop=frozenset(root_preds) - {dimension_root}
        )
    bucket = GroupBucket(
        depth_label=DepthLabel.ROOT,
        derivation=Derivation.ROOT,
        grain_components=frozenset(),
        label=current.label,
        discriminator=f"basic_input:{'|'.join(sorted(key))}",
        dim_keys=frozenset(key),
        reason=RootReason.BASIC_INPUT,
        primary_members=list(inputs),
    )
    return RowProvider(bucket.group_id, drop=frozenset(root_preds), minted=bucket)


def _covering_dimension_root(
    root_ids: list[str],
    inputs: list[str],
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
) -> str | None:
    required = set(inputs)
    for root_id in root_ids:
        bucket = buckets.get(root_id)
        if (
            bucket is not None
            and bucket.reason
            in (RootReason.ENTITY, RootReason.BASIC_INPUT, RootReason.REGION)
            and required <= set(attrs[root_id].members)
        ):
            return root_id
    return None


def _absorb_group(
    gid: str,
    parent_gid: str,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
) -> None:
    """Fold group `gid`'s members into `parent_gid` and delete `gid`, so the
    parent node renders `gid`'s outputs in its own SELECT. Repoints `gid`'s
    consumers onto the parent; IO/contract refresh is left to the caller's
    `_concept_sets` rerun."""
    a = attrs[gid]
    pa = attrs[parent_gid]

    pa.primary_members = tuple(dict.fromkeys([*pa.primary_members, *a.primary_members]))
    pa.member_depths = {**a.member_depths, **pa.member_depths}

    pb = buckets.get(parent_gid)
    b = buckets.get(gid)
    if pb is not None and b is not None:
        for addr, node_id in zip(b.primary_members, b.primary_node_ids):
            if addr not in pb.primary_members:
                pb.primary_members.append(addr)
                pb.primary_node_ids.append(node_id)
        pb.member_depths = {**b.member_depths, **pb.member_depths}

    for succ in list(group_graph.successors(gid)):
        if succ == parent_gid or group_graph.has_edge(parent_gid, succ):
            continue
        kind = edge_kind(group_edges, gid, succ) or EdgeKind.LINEAGE
        add_edge(group_graph, group_edges, parent_gid, succ, kind)

    for edge in [e for e in group_edges if gid in e]:
        group_edges.pop(edge, None)
    group_graph.remove_node(gid)
    del attrs[gid]
    buckets.pop(gid, None)


def _renders_inline(
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    gid: str,
    parent: str,
) -> bool:
    """Whether WINDOW `parent` renders scalar BASIC `gid` in its own SELECT, so
    the group folds into it instead of forcing the window to materialize every
    passthrough column for a separate projection node.

    Gated to the one case the optimizer cannot express: `CollapseSingleParent`
    blocks BASIC-into-WINDOW, since a row projection can't ride a window
    node's SELECT through a generic fold (an AGGREGATE parent is its
    `basic_fold_into_group_is_safe`). A post-window filter needs no handling:
    none is injected yet, and placement never hosts a filter on a window
    group's own output."""
    a = attrs[gid]
    pa = attrs[parent]
    if pa.derivation != Derivation.WINDOW:
        return False
    if pa.grain_components != a.grain_components:
        return False
    # the window must already source every input, from its outputs or its
    # inputs: a spine lacking one needs a real join the fold can't create
    return sets.inputs_of(gid) <= sets.outputs_of(parent) | sets.inputs_of(parent)


def _inline_window(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    concept_attrs: dict[str, ConceptAttrs],
    gid: str,
) -> str | None:
    """The WINDOW that renders scalar BASIC `gid` inline, if any."""
    a = attrs[gid]
    if a.derivation != Derivation.BASIC or a.condition_atoms:
        return None
    # an aggregate or window member can't render in the parent's SELECT
    if any(
        m in concept_attrs
        and concept_attrs[m].derivation in ROW_SHAPE_BARRIER_DERIVATIONS
        for m in a.primary_members
    ):
        return None
    # The BASIC may also read a sibling the window already sources
    # (`round(lag(x))` reads `x` directly AND via the lag, so its parents are
    # the window and the BASIC the window reads): fall back to a partial
    # spine, which `_renders_inline` gates on carrying every input.
    parent = _regraft_candidate(
        group_graph, group_edges, attrs, sets, gid, allow_partial=False
    ) or _regraft_candidate(
        group_graph, group_edges, attrs, sets, gid, allow_partial=True
    )
    if parent is None or not _renders_inline(attrs, sets, gid, parent):
        return None
    # a WHERE group's inputs are not stated until its atoms are placed: what it
    # derives from has to feed the window too
    if a.depth_label == DepthLabel.D1 and not set(
        lineage_predecessors(group_graph, group_edges, gid)
    ) <= nx.ancestors(group_graph, parent) | {parent}:
        return None
    return parent


def _elect_folds(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    concept_attrs: dict[str, ConceptAttrs],
) -> dict[str, str]:
    """Each scalar BASIC a WINDOW renders inline, to that WINDOW, elected over
    the graph stage 2 built. A fold target is a WINDOW, so no fold removes
    another's."""
    folds: dict[str, str] = {}
    for gid in group_graph.nodes:
        if gid == FINAL_NODE_ID:
            continue
        window = _inline_window(
            group_graph, group_edges, attrs, sets, concept_attrs, gid
        )
        if window is not None:
            folds[gid] = window
    return folds


def _fold_groups(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    folds: dict[str, str],
) -> None:
    for gid, window in folds.items():
        _absorb_group(gid, window, group_graph, group_edges, attrs, buckets)


def _elect_grouping_providers(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    environment: BuildEnvironment,
    folds: dict[str, str],
) -> dict[str, str]:
    """Each terminal scalar projection's grouping provider, elected over the
    graph stage 2 built. A fold outranks it: that projection keeps its grain
    and renders in its WINDOW."""
    providers: dict[str, str] = {}
    for gid in group_graph.nodes:
        if gid == FINAL_NODE_ID or gid in folds:
            continue
        provider = _terminal_basic_grouping_provider(
            group_graph, attrs, sets, gid, environment
        )
        if provider is not None:
            providers[gid] = provider
    return providers


def _state_projection_grains(
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    grouping: dict[str, str],
) -> None:
    """Place each terminal projection at its grouping provider's grain. No
    provider is a BASIC, so no statement reads another."""
    for gid, provider in grouping.items():
        grain = attrs[provider].grain_components
        attrs[gid].grain_components = grain
        if gid in buckets:
            buckets[gid].grain_components = grain


def _projection_placements(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    grouping: dict[str, str],
) -> dict[str, RowProvider]:
    """Each stated projection's edge onto its grouping provider and the
    lineage parents it replaces, read over the graph stage 2 built. A
    projection whose provider's grain an independent sibling co-grains on is
    not placed: it keeps its parents and takes a read."""
    placements: dict[str, RowProvider] = {}
    for gid, provider in grouping.items():
        if _grain_needed_by_independent_sibling(
            group_graph, attrs, gid, provider, grouping
        ):
            continue
        # Placed at the provider's grain, the projection has no use for a
        # finer relation the provider was built from. Joined back, it pairs
        # the provider's groups on a non-key (a region domain on a nullable
        # description) and drops or multiplies them.
        provider_ancestors = nx.ancestors(group_graph, provider)
        drop = frozenset(
            pred
            for pred in lineage_predecessors(group_graph, group_edges, gid)
            if pred in provider_ancestors
        )
        placements[gid] = RowProvider(provider, drop)
    return placements


def _place_projections(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    grouping: dict[str, str],
) -> frozenset[str]:
    """State each terminal projection's grain and, where no independent
    sibling needs that grain, its lineage: an edge from its grouping provider
    in place of the parents the provider was built from. Every projection
    feeds only FINAL, so no placement moves another group's ancestors.
    Returns the projections placed."""
    _state_projection_grains(attrs, buckets, grouping)
    placements = _projection_placements(group_graph, group_edges, attrs, grouping)
    for gid, placement in placements.items():
        _apply_row_provider(group_graph, group_edges, attrs, buckets, gid, placement)
    return frozenset(placements)


def _rehomeable(attrs: dict[str, GroupAttrs], gid: str, placed: frozenset[str]) -> bool:
    return (
        gid != FINAL_NODE_ID
        and gid not in placed
        and attrs[gid].derivation in _REGRAFTABLE_DERIVATIONS
    )


def _elect_read(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    gid: str,
) -> RowProvider | None:
    """`gid`'s read over the graph, in rank order: a full-coverage sibling,
    the dimension ROOT a BASIC reads its inputs off, a partial spine."""
    sibling = _regraft_candidate(
        group_graph, group_edges, attrs, sets, gid, allow_partial=False
    )
    if sibling is not None:
        return RowProvider(sibling)
    dimension = _synthetic_dimension_regraft_parent(
        group_graph, group_edges, attrs, sets, buckets, concept_attrs, gid, environment
    )
    if dimension is not None:
        return dimension
    spine = _regraft_candidate(
        group_graph,
        group_edges,
        attrs,
        sets,
        gid,
        allow_partial=True,
        environment=environment,
    )
    return RowProvider(spine) if spine is not None else None


def _elect_reads(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    placed: frozenset[str],
) -> dict[str, RowProvider]:
    """Each unplaced regraftable group's read, elected over the folded graph:
    no election reads another's.

    Concrete datasource selection remains in `source_planning` and
    StrategyNode construction in `strategy_builder`.
    """
    reads: dict[str, RowProvider] = {}
    for gid in group_graph.nodes:
        if not _rehomeable(attrs, gid, placed):
            continue
        read = _elect_read(
            group_graph,
            group_edges,
            attrs,
            sets,
            buckets,
            concept_attrs,
            environment,
            gid,
        )
        if read is not None:
            reads[gid] = read
    return reads


def _apply_reads(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    sets: ConceptSets,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    placed: frozenset[str],
) -> None:
    """Re-home each read onto its sibling, dimension ROOT or spine, minting
    the ROOT when none covers its inputs, in place of the ROOT parents it
    replaces. Every read is elected before any is applied."""
    reads = _elect_reads(
        group_graph,
        group_edges,
        attrs,
        sets,
        buckets,
        concept_attrs,
        environment,
        placed,
    )
    for gid, read in reads.items():
        # two siblings that each cover the other's inputs elect each other:
        # the first read applied stands, the second would close a cycle
        # (`Reads.ordered_reads_acyclic`)
        parent = read.parent
        if (
            parent is not None
            and parent in group_graph
            and gid in nx.ancestors(group_graph, parent)
        ):
            continue
        _apply_row_provider(group_graph, group_edges, attrs, buckets, gid, read)


def _apply_row_provider(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    gid: str,
    provider: RowProvider,
) -> None:
    minted = provider.minted
    if minted is not None and minted.group_id not in group_graph:
        group_graph.add_node(minted.group_id)
        attrs[minted.group_id] = GroupAttrs.from_bucket(minted)
        buckets[minted.group_id] = minted
    for pred in provider.drop:
        if group_graph.has_edge(pred, gid):
            remove_edge(group_graph, group_edges, pred, gid)
    parent = provider.parent
    if parent is None or group_graph.has_edge(parent, gid):
        return
    add_edge(group_graph, group_edges, parent, gid, EdgeKind.LINEAGE)
