"""A merge side's planned keys: what each side holds and which group it
came from, the keys its pairings ask it to carry, the widening of a
projection chain to carry them, the elected bridges and the region
domains each side reads."""

from collections.abc import (
    Callable,
    Collection,
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from trilogy.core import graph as nx
from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    JoinType,
)
from trilogy.core.exceptions import UnbuiltGroupException
from trilogy.core.models.build import (
    BoolExpr,
    BuildComparison,
    BuildConcept,
    rowset_of,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.execute import Join
from trilogy.core.processing.aggregate_rollup import reads_partial_coarser
from trilogy.core.processing.condition_utility import decompose_condition
from trilogy.core.processing.functional_dependency import (
    strict_fd_closure,
    strict_fd_determines_all,
)
from trilogy.core.processing.join_resolution import (
    PlannedPairs,
)
from trilogy.core.processing.nodes import (
    FilterNode,
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
    UnionNode,
    UnnestNode,
    WindowNode,
)
from trilogy.core.processing.nodes.base_node import readable_outputs
from trilogy.core.processing.scan_partials import scan_partial_addresses

from .constants import (
    GROUPING_DERIVATIONS,
    ROW_SHAPE_BARRIER_DERIVATIONS,
)
from .join_plan_model import JoinPlan
from .models import GroupAttrs
from .network_build import null_sensitive
from .placement_base import feeder_conditions_implied
from .projection import (
    concept_satisfiable,
    iter_row_lineage,
    lineage_existence_parts,
    parent_output_addresses,
    renderable_addresses,
    renders_at,
    row_lineage_arguments,
    widen_projection,
)
from .strategy_common import (
    _concept_at,
    _concepts_at,
    _projection_over,
    _renamed_addresses,
    _row_lineage_closure,
)


def _may_cover(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    pgid: str,
    other: str,
    row_feeder: bool = True,
) -> bool:
    """Whether parent `other` may stand in for parent `pgid` of consumer `gid`
    when it provides everything `pgid` would. Either `other` is a lineage
    descendant of `pgid`, or `pgid` is a row feeder whose contribution a
    GROUPING sibling at this grouping consumer's grain already carries: the
    consumer reuses the sibling's grouped rows. The sibling must apply every
    row-reducing condition the feeder's subtree does, since `provides` counts
    columns, not rows. A region's rows are covered by nothing that does not
    hold them."""
    covers_as_grouping_sibling = (
        row_feeder
        and attrs[gid].derivation in GROUPING_DERIVATIONS
        and attrs[pgid].derivation not in GROUPING_DERIVATIONS
        and attrs[other].derivation in GROUPING_DERIVATIONS
        and feeder_conditions_implied(group_graph, attrs, pgid, other)
    )
    if not (covers_as_grouping_sibling or pgid in nx.ancestors(group_graph, other)):
        return False
    return _group_region_reads(group_graph, attrs, pgid) <= _group_region_reads(
        group_graph, attrs, other
    )


def _equality_pinned_addresses(condition: BoolExpr | None) -> set[str]:
    """Addresses a conjunctive condition pins to a single literal
    (`channel = 'STORE'`). A pinned column is single-valued and non-null on
    every row that passes, so it cannot contribute distinct rows to a grain
    that omits it."""
    if condition is None:
        return set()
    pinned: set[str] = set()
    for atom in decompose_condition(condition):
        if (
            not isinstance(atom, BuildComparison)
            or atom.operator != ComparisonOperator.EQ
        ):
            continue
        for concept_side, literal_side in (
            (atom.left, atom.right),
            (atom.right, atom.left),
        ):
            if isinstance(concept_side, BuildConcept) and isinstance(
                literal_side, (str, int, float, bool, date, datetime)
            ):
                pinned.add(concept_side.address)
    return pinned


def _subtree_pinned_addresses(
    node: StrategyNode, seen: set[int] | None = None
) -> set[str]:
    """Literal-pinned addresses that hold on every row `node` emits.

    A pin keeps holding downstream through row-preserving or row-reducing
    shapes (select/filter/group/window) and through joins for children on a
    preserved side (each output row embeds one of their rows). It does NOT
    survive a union (other arms are unpinned) or null-extension (an outer
    join's non-preserved side), so those pins are dropped. At a join, a
    child's pin counts only when every sibling exposing the same address
    also pins it non-extended; otherwise the merged column may bind to the
    unpinned (or NULL-padded) source."""
    seen = seen or set()
    if id(node) in seen:
        return set()
    seen.add(id(node))
    pinned = _equality_pinned_addresses(node.conditions)
    if not isinstance(node, (SelectNode, GroupNode, FilterNode, WindowNode, MergeNode)):
        return pinned
    if isinstance(node, MergeNode):
        extended: set[str] = set()
        # A RIGHT_OUTER/FULL with an implicit (None) left side extends the
        # whole accumulated left, so treat every child but the named right
        # side as extended (a superset of the true accumulation: safe).
        implicit_left_rights: list[str] = []
        for join in node.resolve().joins:
            if not isinstance(join, Join):
                continue
            if join.join_type in (JoinType.LEFT_OUTER, JoinType.FULL):
                extended.add(join.right.identifier)
            if join.join_type in (JoinType.RIGHT_OUTER, JoinType.FULL):
                if join.left is None:
                    implicit_left_rights.append(join.right.identifier)
                else:
                    extended.add(join.left.identifier)
        child_pins: list[set[str]] = []
        child_outputs: list[set[str]] = []
        for parent in _row_source_parents(node):
            identifier = parent.resolve().identifier
            null_extended = identifier in extended or any(
                identifier != right for right in implicit_left_rights
            )
            child_pins.append(
                set() if null_extended else _subtree_pinned_addresses(parent, seen)
            )
            child_outputs.append({c.address for c in parent.output_concepts})
        for i, pins in enumerate(child_pins):
            for addr in pins:
                if all(
                    addr not in outputs or addr in child_pins[j]
                    for j, outputs in enumerate(child_outputs)
                    if j != i
                ):
                    pinned.add(addr)
        return pinned
    for parent in _row_source_parents(node):
        pinned |= _subtree_pinned_addresses(parent, seen)
    return pinned


def _row_source_parents(node: StrategyNode) -> list[StrategyNode]:
    """`node`'s parents less a membership's set feeders, which it reads by a
    subselect and never as rows: a scan of a table with one wired feeder has
    no row parent."""
    sets = {c.address for c in node.existence_concepts}
    return [
        p
        for p in node.parents
        if not sets or not {o.address for o in p.output_concepts} <= sets
    ]


# A declared join key is normally one hop from the scan that binds it; the cap
# stops a pathological chain from walking the whole plan per key.
_JOIN_KEY_CHAIN_LIMIT = 4


# Node kinds whose projection can be widened with a column derived from their
# own row inputs without changing which rows they emit: plain projections,
# non-grouping merges, virt-filter/WHERE projections (a FilterNode restricts
# rows, never regroups them) and unions (widened arm-by-arm, all or nothing).
_WIDENABLE_PROJECTIONS = (SelectNode, MergeNode, FilterNode, UnionNode)


def _widen_scan_chain(
    node: StrategyNode,
    concept: BuildConcept,
    depth: int = 0,
    environment: BuildEnvironment | None = None,
) -> bool:
    """Project `concept` off `node`, widening the passthrough projection chain
    beneath it when `node`'s own inputs cannot satisfy it. Returns whether the
    concept ends up on `node`.

    A merge parent can sit one or more projections above the scan that binds the
    key (`count(grain(k) ? ...)` inserts a hash projection under the dedup group,
    itself over the fact merge). Only the scan sees the key's column, so without
    descending to it the declared key stops being carryable and the merge
    cross-joins ON 1=1."""
    if concept.address in {o.address for o in node.output_concepts}:
        # a hidden join handle is carried, but no consumer reads it
        if concept.address in node.hidden_concepts:
            node.unhide_output_concepts([concept])
        return True
    if not isinstance(node, _WIDENABLE_PROJECTIONS) or _pads_null_sensitive(
        node, concept
    ):
        return False
    available = renderable_addresses(node)
    if not renders_at(node, concept, available):
        if depth >= _JOIN_KEY_CHAIN_LIMIT:
            return False
        # A single-stream projection (SelectNode, FilterNode) would change what
        # the widened column means if it descended a fan-in; a MergeNode joins
        # its parents, so any arm that binds the key can supply it. A union is
        # widened only from what every arm already renders: descending its arms
        # one by one could leave some carrying a column the stack lacks. A
        # grain-collapsing parent is never widened: that would move its
        # grouping key.
        if isinstance(node, UnionNode):
            return False
        # A set a membership reads is no stream of this node's rows.
        rows = _row_source_parents(node)
        if isinstance(node, (SelectNode, FilterNode)) and len(rows) != 1:
            return False
        if not any(
            _widen_below(below, concept, depth + 1, environment) for below in rows
        ) and not _widen_inputs_below(node, concept, available, depth):
            return False
        available = renderable_addresses(node)
    # an aggregate or window computed here would read this node's rows, not
    # the statement's (a rank over a scan's raw launches)
    if _carry_needs_own_node(concept, available) or _reads_pending_partial(
        node, concept
    ):
        return False
    widen_projection(
        node,
        [concept],
        input_candidates=_row_lineage_closure(concept),
        available_addresses=available,
    )
    return True


def _reads_pending_partial(node: StrategyNode, concept: BuildConcept) -> bool:
    """A value over a partial `node` holds per finer key is computed once the
    partial is re-summed, never carried here as a key."""
    resolved = node.resolve()
    return reads_partial_coarser([concept], resolved.rollup_concepts, resolved.grain)


def _widen_below(
    node: StrategyNode,
    concept: BuildConcept,
    depth: int,
    environment: BuildEnvironment | None,
) -> bool:
    if isinstance(node, _WIDENABLE_PROJECTIONS) and not node.force_group:
        return _widen_scan_chain(node, concept, depth, environment)
    return environment is not None and _widen_determined_dedup(
        node, concept, depth, environment
    )


def _widen_determined_dedup(
    node: StrategyNode,
    concept: BuildConcept,
    depth: int,
    environment: BuildEnvironment,
) -> bool:
    """A dedup group (every output passed through from its parents) carries a
    column its outputs determine: its rows stay one per group (`tree_form` on
    a dedup holding `species`)."""
    if not isinstance(node, GroupNode) or not node.parents:
        return False
    outputs = {o.address for o in node.output_concepts}
    if not outputs <= parent_output_addresses(node) or not strict_fd_determines_all(
        environment, outputs, {concept.address}
    ):
        return False
    if not any(
        _widen_scan_chain(inner, concept, depth + 1, environment)
        for inner in node.parents
    ):
        return False
    widen_projection(node, [concept], input_candidates=[concept])
    return True


def _pads_null_sensitive(node: StrategyNode, concept: BuildConcept) -> bool:
    """A scan binding `concept` partially computes it on its own rows only; a
    null-sensitive one (a CASE with an ELSE) takes a value on the rows a join
    pads, so it is computed above that join (`network_build._candidate`)."""
    return (
        isinstance(node, SelectNode)
        and node.datasource is not None
        and null_sensitive(concept)
        and bool(
            scan_partial_addresses(
                node.datasource,
                [concept],
                {c.concept.address for c in node.datasource.columns},
                partial_is_full=node.partial_is_full,
            )
        )
    )


def _widen_inputs_below(
    node: StrategyNode, concept: BuildConcept, available: set[str], depth: int
) -> bool:
    """Carry `concept`'s missing row inputs up from `node`'s parents, so a
    merge computes it on its joined rows."""
    if not isinstance(node, MergeNode):
        return False
    for arg in row_lineage_arguments(concept):
        if concept_satisfiable(arg, available):
            continue
        if not any(
            isinstance(below, _WIDENABLE_PROJECTIONS)
            and not below.force_group
            and _widen_scan_chain(below, arg, depth + 1)
            for below in node.parents
        ):
            return False
        available = renderable_addresses(node)
    return concept_satisfiable(concept, available)


def _widen_passthrough_group(
    group: StrategyNode, join_key_concepts: list[BuildConcept]
) -> None:
    group_outputs = {o.address for o in group.output_concepts}
    # `inner` must rebuild per key (it is `group`'s parent, so a stale QDS would
    # be what `group` resolves against); `group` itself only needs one at the end.
    group_dirty = False
    for concept in join_key_concepts:
        if concept.address in group_outputs:
            continue
        for inner in group.parents:
            # `force_group` on the inner scan is fine here: the wrapping
            # GroupNode being widened performs the dedup either way.
            if not _widen_scan_chain(inner, concept):
                continue
            group_dirty |= widen_projection(
                group, [concept], input_candidates=[concept], rebuild=False
            )
            group_outputs.add(concept.address)
            break
    if group_dirty:
        group.rebuild_cache()


def _carried_handle_is_partial(
    environment: BuildEnvironment, concept: BuildConcept, available: set[str]
) -> bool:
    """A rowset handle carried onto a non-rowset scan is a PARTIAL binding
    when the scan's own member of the handle's scoped relation spans only
    part of the handle's domain: the member is a declared SUBSET side, or the
    relation is coalescing (`union`) so any single arm under-covers the axis.
    The anchor of a subset relation still carries the handle complete. Without
    the marking the scan's spelling of the handle reads as a full binding, the
    boundary dedups away as extraneous, and the readback adopts the scan's own
    key domain."""
    if concept.derivation != Derivation.ROWSET:
        return False
    subset_sides = environment.domain_graph.subset_sources()
    coalescing = environment.domain_graph.coalescing_relation_members()
    for canonical, members in environment.scoped_join_key_groups.items():
        if concept.address != canonical and concept.address not in members:
            continue
        bound = ((members | {canonical}) - {concept.address}) & available
        if not bound:
            continue
        if bound & subset_sides or members & coalescing:
            return True
    return False


def _carry_needs_own_node(
    concept: BuildConcept, available: Collection[str] = frozenset()
) -> bool:
    """True when synthesizing ``concept`` from a parent's row stream would need
    a row-shaping node of its own (aggregate, window, recursion, ...), so it
    cannot be widened onto a scan.

    A ROWSET handle terminates the walk: its value arrives materialized at the
    rowset boundary rather than being recomputed here, so a derived key over one
    (`agg.period + 53`) stays carryable onto a scan its relation binds. So
    does a column already ``available``: its value is the statement's, and an
    expression over it (`rank > 1`) is computed per row.
    """
    stack = [concept]
    seen: set[str] = set()
    while stack:
        current = stack.pop()
        if current.address in seen:
            continue
        seen.add(current.address)
        if (
            current.derivation == Derivation.ROWSET
            or current.address in available
            or not current.pseudonyms.isdisjoint(available)
        ):
            continue
        if current.derivation in ROW_SHAPE_BARRIER_DERIVATIONS:
            return True
        if current.lineage:
            stack.extend(current.lineage.concept_arguments)
    return False


def _carry_reads_a_set(concept: BuildConcept, parent: StrategyNode) -> bool:
    """Synthesizing ``concept`` on ``parent`` probes a set by address, and the
    rows the parent reads passed a condition probing a set of that address. A
    set's text is two sets where a WHERE reads every row and a select target
    the rows it kept (`Filters.kept_set_is_no_where_set`): the probe would read
    the WHERE's (`Filters.carried_key_reads_kept_set`)."""
    probed = set().union(
        *(lineage_existence_parts(c)[0] for c in iter_row_lineage(concept))
    )
    return bool(probed) and not probed.isdisjoint(_ancestor_sets(parent))


def _ancestor_sets(node: StrategyNode) -> set[str]:
    """The sets a condition gating the rows `node` reads probes."""
    out: set[str] = set()
    seen: set[int] = set()
    stack = list(node.parents)
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if current.conditions is not None:
            out |= {
                c.address
                for group in current.conditions.existence_arguments
                for c in group
            }
        stack.extend(current.parents)
    return out


def _join_key_concepts(
    parents: list[StrategyNode], environment: BuildEnvironment, addresses: set[str]
) -> list[BuildConcept]:
    sibling_outputs: dict[str, BuildConcept] = {}
    for parent in parents:
        for concept in parent.output_concepts:
            sibling_outputs.setdefault(concept.address, concept)
    out: list[BuildConcept] = []
    for address in sorted(addresses):
        join_key = sibling_outputs.get(address) or _concept_at(environment, address)
        if join_key is not None:
            out.append(join_key)
    return out


def _owed_keys(
    parent: StrategyNode, keys: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """The planned keys `parent` must be widened to: an alias of a column it
    holds is the same column (`team_id` beside `game_tall_team_id`). Only a
    rename: a merged or related name can differ in rows or NULLs."""
    held = {o.address for o in parent.output_concepts}
    return frozenset(
        k
        for k in keys
        if k in held
        or not (
            (c := environment.concepts.get(k)) is not None
            and (renamed := _renamed_addresses(c)) is not None
            and renamed <= held
        )
    )


def _carry_planned_keys(
    parents: list[StrategyNode],
    origin: dict[int, str],
    plan: JoinPlan,
    environment: BuildEnvironment,
    sides: Sequence[frozenset[str]] | None = None,
) -> None:
    """Widen each parent with the keys its own side of its planned pairings
    holds and its consumer's contract asks it to carry. An expression relation member two parents pair on is a
    planned key, so it is carried with them. `sides` are the groups each
    parent holds; a side merged below owes what its groups pair on here."""
    if len(parents) <= 1:
        return
    if sides is None:
        sides = [_origin_singleton(p, origin) or frozenset() for p in parents]
    crossing = plan.across(sides)
    for parent, members in zip(parents, sides):
        owed = (
            plan.owed_by(next(iter(members)))
            if len(members) == 1
            else frozenset().union(*(crossing.owed_by(gid) for gid in members))
        )
        if not (keys := _owed_keys(parent, owed, environment)):
            continue
        concepts = _join_key_concepts(parents, environment, set(keys))
        # a gate that hid the key it was joined on still holds the column
        hidden = [
            c
            for c in parent.output_concepts
            if c.address in keys and c.address in parent.hidden_concepts
        ]
        if hidden:
            parent.unhide_output_concepts(hidden)
        _carry_join_keys([parent], concepts, environment)
        # a merge whose scans were built without a stored key reads it off the
        # scan; a derived key re-derived below would mean another relation's
        held = {o.address for o in parent.output_concepts}
        for concept in concepts:
            if (
                concept.address not in held
                and concept.derivation == Derivation.ROOT
                and not parent.force_group
            ):
                _widen_scan_chain(parent, concept, environment=environment)


@dataclass(frozen=True)
class _KeySources:
    """Where `_project_planned_keys` finds a parent's planned keys: the plan,
    its sibling sides, built producers (`gated` ones keep a condition's rows)
    and a scan `source`."""

    parents: list[StrategyNode]
    plan: JoinPlan
    environment: BuildEnvironment
    producers: Sequence[StrategyNode]
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None
    gated: Collection[int]
    # the authored relations' members
    authored: frozenset[str]


def _rendered_planned_keys(
    parent: StrategyNode,
    owed: list[BuildConcept],
    outputs: set[str],
    authored: frozenset[str],
) -> list[BuildConcept]:
    """The owed keys a projection over `parent` renders off its outputs."""
    # a projection only stands in for the in-place widening an aggregate
    # cannot take; anything widenable already declined what it skipped
    return [
        c
        for c in owed
        if isinstance(parent, GroupNode)
        and c.address not in authored
        and concept_satisfiable(c, outputs)
        and not _carry_needs_own_node(c, outputs)
    ]


def _planned_key_lookups(
    ks: _KeySources,
    parent: StrategyNode,
    owed: list[BuildConcept],
    rendered: list[BuildConcept],
    outputs: set[str],
) -> list[tuple[StrategyNode, frozenset[str]]]:
    """A lookup per owed key the parent's rows determine but do not render."""
    environment = ks.environment
    # what the parent's rows determine: its outputs, and a column pinned
    # to one literal on every row (`city = 'X'`), a constant there
    determined = (
        strict_fd_closure(
            environment, frozenset(outputs | _subtree_pinned_addresses(parent))
        )
        if len(owed) > len(rendered)
        else frozenset()
    )
    # an authored relation's member or a rowset handle pairs as authored,
    # never through a producer of it or a rendering off its mate's column
    return [
        lookup
        for c in owed
        if c not in rendered
        and c.address in determined
        and c.address not in ks.authored
        and c.derivation != Derivation.ROWSET
        and (
            lookup := _key_lookup(
                c,
                parent,
                determined,
                [
                    p
                    for p in ks.producers
                    if c.derivation != Derivation.ROOT or id(p) not in ks.gated
                ],
                environment,
            )
            or _sourced_lookup(
                c,
                parent,
                determined,
                outputs,
                ks.source if not _held_beside_keys(c, parent, ks.parents) else None,
                environment,
            )
        )
        is not None
    ]


def _lookup_merge(
    parent: StrategyNode,
    owed: list[BuildConcept],
    rendered: list[BuildConcept],
    lookups: list[tuple[StrategyNode, frozenset[str]]],
    environment: BuildEnvironment,
) -> StrategyNode:
    """`parent` merged with its key lookups' producers, one value per row."""
    # nodes carry no `identifier`: dedupe the producers by identity
    spokes = list({id(p): (p, keys) for p, keys in lookups}.values())
    looked_up = [
        c
        for c in owed
        if c not in rendered and any(c.address in p.output_lcl for p, _ in spokes)
    ]
    return MergeNode(
        input_concepts=readable_outputs([parent, *(p for p, _ in spokes)]),
        output_concepts=[*parent.output_concepts, *looked_up],
        environment=environment,
        parents=[parent, *(p for p, _ in spokes)],
        planned_pairs=PlannedPairs.star(parent, spokes),
        # one value looked up per parent row: the rows are the parent's
        grain=parent.resolve().grain,
    )


def _with_planned_keys(
    ks: _KeySources, parent: StrategyNode, origin: dict[int, str]
) -> StrategyNode:
    """`parent`, or a node over it carrying the planned keys it lacks."""
    environment = ks.environment
    gid = _origin_group(parent, origin)
    outputs = {c.address for c in parent.output_concepts}
    owed = _join_key_concepts(
        ks.parents, environment, set(ks.plan.keys_for(gid) if gid else ()) - outputs
    )
    rendered = _rendered_planned_keys(parent, owed, outputs, ks.authored)
    lookups = _planned_key_lookups(ks, parent, owed, rendered, outputs)
    if not rendered and not lookups:
        return parent
    node = parent
    if lookups:
        node = _lookup_merge(parent, owed, rendered, lookups, environment)
    if rendered:
        node = _projection_over(node, rendered, environment)
    if gid is not None:
        origin[id(node)] = gid
    return node


def _project_planned_keys(
    parents: list[StrategyNode],
    origin: dict[int, str],
    plan: JoinPlan,
    environment: BuildEnvironment,
    producers: Sequence[StrategyNode] = (),
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None = None,
    gated: Collection[int] = (),
) -> list[StrategyNode]:
    """Hand each parent the planned keys widening in place could not. One its
    outputs render is projected over it: the plan pairs `min(x) by row_key`
    with an aggregate by `tree_id` on `row_key`. One they determine but do
    not render (`cluster_id`, computed off other aggregates) is looked up from
    a built producer keyed within the parent's outputs; with none, from a
    scan `source` plans of the key beside its own keys the parent holds
    (`tree_form` by `species` beside a summary's rows by `species`). A `gated`
    producer's rows are those a condition kept: it supplies derived keys, never
    a row column it passes through."""
    ks = _KeySources(
        parents,
        plan,
        environment,
        producers,
        source,
        gated,
        environment.all_scoped_join_group_members(),
    )
    return [_with_planned_keys(ks, parent, origin) for parent in parents]


def _held_beside_keys(
    key: BuildConcept, parent: StrategyNode, parents: list[StrategyNode]
) -> bool:
    """Another side holds `key` beside its own keys: the merge pairs through
    it, and a scan of the key would be a second copy of that side."""
    wanted = {key.address, *(key.keys or ())}
    return any(
        wanted <= {o.address for o in other.output_concepts}
        for other in parents
        if other is not parent
    )


def _sourced_lookup(
    key: BuildConcept,
    parent: StrategyNode,
    determined: frozenset[str],
    outputs: set[str],
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None,
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]] | None:
    """A lookup of `key` off a fresh scan of it beside its own keys, when the
    parent holds all of them: each parent row looks one value up."""
    keys: set[str] = set(key.keys or ())
    if (
        source is None
        or key.derivation != Derivation.ROOT
        or not keys
        or not keys <= outputs
    ):
        return None
    producer = source([environment.concepts[k] for k in sorted(keys)] + [key])
    producers = [producer] if producer is not None else []
    return _key_lookup(key, parent, determined, producers, environment)


def _key_lookup(
    key: BuildConcept,
    parent: StrategyNode,
    determined: frozenset[str],
    producers: Sequence[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]] | None:
    """A producer of `key` and the keys to join it on: columns of its grain
    that determine the rest, so each parent row looks one value up (joined on
    less, its rows repeat per value). A key either side lacks is carried onto
    it: the parent determines it, so its rows stay put (`cell` beside a
    per-tree row), and the producer's grain holds it."""
    for producer in producers:
        if key.address not in producer.output_lcl:
            continue
        grain = frozenset(producer.resolve().grain.components)
        keys = _lookup_keys(parent, producer, grain, determined, environment)
        if not keys:
            continue
        carrier = _lookup_carrier(producer, grain, keys, environment)
        if _carry_lookup_keys(parent, carrier, keys, environment):
            return carrier, keys
    return None


def _lookup_carrier(
    producer: StrategyNode,
    grain: frozenset[str],
    keys: frozenset[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """The producer to widen with the lookup's keys: a copy where its outputs
    do not hold its grain, for it renders deduped to them and a key widened in
    place would undo that dedup for every other reader of it (`v0` by `city,
    species` over tree rows, carried on `tree_id` for a filter: FINAL's lookup
    on `city, species` then fans out)."""
    held = frozenset(c.address for c in producer.output_concepts)
    if keys <= held or grain <= strict_fd_closure(environment, held):
        return producer
    return producer.copy()


def _lookup_keys(
    parent: StrategyNode,
    producer: StrategyNode,
    grain: frozenset[str],
    determined: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str] | None:
    """The fewest grain columns the parent determines that determine the whole
    grain; columns both sides already hold are kept over ones to carry."""
    keys = set(grain & determined)
    if not keys or not grain <= strict_fd_closure(environment, keys):
        return None
    held = {o.address for o in parent.output_concepts} & producer.output_lcl.addresses
    for address in sorted(keys, key=lambda a: (a in held, a)):
        if grain <= strict_fd_closure(environment, keys - {address}):
            keys.discard(address)
    return frozenset(keys)


def _carry_lookup_keys(
    parent: StrategyNode,
    producer: StrategyNode,
    keys: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """Project the lookup's keys off both sides; they are the producer's grain
    columns and ones the parent determines, so neither side's rows change."""
    for node in (producer, parent):
        held = {c.address for c in node.output_concepts}
        missing = _join_key_concepts([], environment, set(keys - held))
        if node is producer:
            for concept in missing:
                _widen_scan_chain(producer, concept, environment=environment)
        elif missing:
            _carry_join_keys([parent], missing, environment)
    return all(
        keys <= {c.address for c in node.output_concepts} for node in (producer, parent)
    )


def _carries_join_key(
    parent: StrategyNode,
    concept: BuildConcept,
    available: set[str],
    parent_rowsets: set[str],
) -> bool:
    """Whether leaf projection `parent` can render join key `concept` off
    what it can render (`available`)."""
    # A handle names a column of its own boundary. Another rowset's
    # boundary holding a mate of it (`union join agg.item = ss.item`)
    # would render the mate's value under the handle's address.
    if parent_rowsets and (name := rowset_of(concept)) and name not in parent_rowsets:
        return False
    if not renders_at(parent, concept, available):
        return False
    # Carrying a key the parent does not already emit means SYNTHESIZING
    # it from that parent's row inputs. A grain-collapsing derivation
    # cannot render that way (it needs its own aggregate/window node),
    # so widening a plain scan onto one emits a column nothing can
    # source (`avg(amount) by part` asked of the bare `rows` scan).
    if _carry_needs_own_node(concept, available):
        return False
    if _carry_reads_a_set(concept, parent):
        return False
    return not _reads_pending_partial(parent, concept)


def _widen_with_carried_keys(
    parent: StrategyNode,
    carried: list[BuildConcept],
    input_candidates: list[BuildConcept],
    available: set[str],
    parent_rowsets: set[str],
    environment: BuildEnvironment,
) -> None:
    """Widen `parent` onto the carried keys, partial where it holds them so."""
    # Outputs and partials both feed the same resolve; batch them into
    # one rebuild at the end.
    dirty = widen_projection(
        parent,
        carried,
        input_candidates=input_candidates,
        available_addresses=available,
        rebuild=False,
    )
    if any(o.derivation == Derivation.ROWSET for o in parent.output_concepts):
        existing_partials = {c.address for c in parent.partial_concepts}
        parent.partial_concepts.extend(
            [
                c
                for c in carried
                if c.derivation != Derivation.ROWSET
                and c.address not in existing_partials
            ]
        )
        dirty = True
    if not parent_rowsets:
        existing_partials = {c.address for c in parent.partial_concepts}
        partial_handles = [
            c
            for c in carried
            if c.address not in existing_partials
            and _carried_handle_is_partial(environment, c, available)
        ]
        if partial_handles:
            parent.partial_concepts.extend(partial_handles)
            dirty = True
    if dirty:
        parent.rebuild_cache()


def _carry_join_keys(
    parents: list[StrategyNode],
    join_key_concepts: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    for parent in parents:
        # A pure dedup GroupNode (every output rides through from its parents;
        # nothing aggregated locally, force_group dedups included) can safely
        # carry a declared join key: the key joins its parents' row stream, and
        # the dedup grain widens with it. Widen the inner scan first, then the
        # group's own projection.
        if isinstance(parent, GroupNode):
            inner_available = parent_output_addresses(parent)
            if parent.parents and all(
                o.address in inner_available for o in parent.output_concepts
            ):
                _widen_passthrough_group(parent, join_key_concepts)
            continue
        if isinstance(parent, UnnestNode):
            _widen_unnest_passthrough(parent, join_key_concepts)
            continue
        if parent.force_group or not isinstance(parent, _WIDENABLE_PROJECTIONS):
            continue
        # A leaf datasource scan can still emit any column its datasource binds,
        # so a partial merge key (a fact's `?d1` column that canonicalizes to the
        # declared join key) is carried as the join key instead of the merge
        # cross-joining the sibling that owns the key's complete domain (a
        # date-spine LEFT_OUTER merge: facts.d1->s1 vs the spine's complete s1 ->
        # `FULL JOIN ... on 1=1` cartesian).
        available = renderable_addresses(parent)
        if not available:
            continue
        parent_outputs = {concept.address for concept in parent.output_concepts}
        parent_rowsets = environment.rowsets_of(parent_outputs)
        # An existence concept is consumed via a subselect, not joined as a
        # row column, so it can't be carried as a widenable output.
        existence = {concept.address for concept in parent.existence_concepts}
        carried = [
            concept
            for concept in join_key_concepts
            if concept.address not in parent_outputs
            and concept.address not in existence
            and _carries_join_key(parent, concept, available, parent_rowsets)
        ]
        if carried:
            input_candidates = [
                c for concept in carried for c in _row_lineage_closure(concept)
            ]
            _widen_with_carried_keys(
                parent,
                carried,
                input_candidates,
                available,
                parent_rowsets,
                environment,
            )


def _widen_unnest_passthrough(
    node: UnnestNode, join_key_concepts: list[BuildConcept]
) -> None:
    """An unnest repeats each parent row per element, so it carries any column
    its parent already emits beside the element; it computes nothing else. The
    element is emitted under any merge twin of it too (`ecoregion_id` beside
    `unnest(native_ecoregions)`), which is no parent column to carry."""
    outputs = {
        address for c in node.output_concepts for address in (c.address, *c.pseudonyms)
    }
    from_parents = parent_output_addresses(node)
    carried = [
        c
        for c in join_key_concepts
        if c.address not in outputs and c.address in from_parents
    ]
    if carried:
        widen_projection(node, carried, input_candidates=carried)


def _gates_alone(group: GroupAttrs) -> bool:
    """A WHERE aggregate's own group: its rows are every row's groups."""
    return group.is_condition and group.derivation in GROUPING_DERIVATIONS


def _side_columns(
    side: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> set[str]:
    """What a merge side holds, as stated (`_held_columns`), and what the
    plan widens it to carry (`_carry_planned_keys`)."""
    groups = _held_groups(side, origin, absorbed)
    owed = set().union(*(plan.owed_by(gid) for gid in groups))
    return owed | _held_columns(side, origin, rendered, narrowed, absorbed)


def _held_groups(
    side: StrategyNode,
    origin: dict[int, str],
    absorbed: Mapping[int, list[StrategyNode]],
) -> frozenset[str]:
    return (side_members(side, origin) or frozenset()) | frozenset(
        side_groups(absorbed.get(id(side), []), origin)
    )


def _held_columns(
    side: StrategyNode,
    origin: dict[int, str],
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> set[str]:
    """What a merge side holds before any planned widening, as stated: what
    its groups render, a sibling folded into it included, or what the
    consumer's input contract projected it to."""
    if id(side) in narrowed:
        return set(narrowed[id(side)])
    groups = _held_groups(side, origin, absorbed)
    return set().union(*(rendered.get(gid, frozenset()) for gid in groups))


def _side_cover(
    attrs: dict[str, GroupAttrs],
    sides: Iterable[str],
    wanted: set[str],
    environment: BuildEnvironment,
) -> dict[str, list[BuildConcept]]:
    """What each side of a merge outputs of `wanted`."""
    return {
        side: _concepts_at(
            environment, (a for a in attrs[side].output_concepts if a in wanted)
        )
        for side in sides
    }


def _join_elected_bridges(
    parents: list[StrategyNode],
    bridges: Sequence[tuple[StrategyNode, frozenset[str]]],
    environment: BuildEnvironment,
    keying: frozenset[int] = frozenset(),
) -> list[StrategyNode]:
    """Join the bridges the join plan elected (`join_plan.elect_bridges`),
    each with the keys the plan pairs it on, so the merge below joins on an
    axis instead of `ON 1=1`.

    `select id, min(x) by id, min(y) by cell` leaves two aggregates, one keyed
    on `id` and one on `cell`: the row stream holding both keys bridges them.

    Each bridge joins two of the plan's islands, or keys a pairing
    (`JoinPlan.keying`): the plan states which, so no built side is read. A
    keying bridge also reaches below for a key it holds, which is what it
    exists to hold; an island bridge, for one it does not."""
    if len(parents) < 2:
        return parents
    parents = list(parents)
    for bridge, keys in bridges:
        if any(bridge is parent for parent in parents):
            continue
        if keys:
            concepts = _join_key_concepts([bridge], environment, set(keys))
            _carry_join_keys([bridge], concepts, environment)
            held = {o.address for o in bridge.output_concepts}
            for concept in concepts:
                # an island bridge joins on nothing without its keys
                if concept.derivation == Derivation.ROOT and (
                    id(bridge) in keying or concept.address not in held
                ):
                    _widen_scan_chain(bridge, concept, environment=environment)
        parents.append(bridge)
    return parents


def _planned_side(built: dict[str, StrategyNode], gid: str) -> StrategyNode:
    """The node of a side a join plan elected. A planned group may build
    nothing (a FINAL-only group whose outputs another group delivers, a
    disconnected scan); electing it is a plan that cannot be assembled."""
    if (node := built.get(gid)) is None:
        raise UnbuiltGroupException(
            f"[v4] join plan elected group {gid}, which built nothing."
        )
    return node


def _group_region_reads(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str
) -> frozenset[str]:
    """The region domains `gid` reads, as `region_reads` finds them on its
    built node: a rowset boundary's body reads are the body's."""
    out: set[str] = set()
    stack, seen = [gid], set()
    while stack:
        g = stack.pop()
        if g in seen or g not in attrs:
            continue
        seen.add(g)
        out |= attrs[g].extent_spans
        if attrs[g].derivation == Derivation.ROWSET and g != gid:
            continue
        stack.extend(group_graph.predecessors(g))
    return frozenset(out)


def _region_reads_by_side(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    parents: Sequence[StrategyNode],
    origin: dict[int, str],
) -> dict[int, frozenset[str]]:
    """The region domains each side reads, off the groups it holds
    (`side_members`): a merge assembled below the consumer reads its sides'."""
    reads: dict[int, frozenset[str]] = {}
    for parent in parents:
        if (members := side_members(parent, origin)) is None:
            raise ValueError(
                f"[v4] {type(parent).__name__} parent maps to no planned group; "
                "its region reads are unplanned."
            )
        reads[id(parent)] = frozenset().union(
            *(_group_region_reads(group_graph, attrs, gid) for gid in members)
        )
    return reads


def _planned_region_reads(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    parents: Sequence[StrategyNode],
    origin: dict[int, str],
) -> list[frozenset[str]]:
    """Each of `parents`' region reads, off the group the plan built it for."""
    reads = []
    for parent in parents:
        if (gid := _origin_group(parent, origin)) is None:
            raise ValueError(
                f"[v4] {type(parent).__name__} parent maps to no planned group; "
                "its region reads are unplanned."
            )
        reads.append(_group_region_reads(group_graph, attrs, gid))
    return reads


def _planned_join(
    plan: JoinPlan, sides: dict[int, frozenset[str] | None]
) -> dict[str, Any]:
    """A MergeNode's join plan under `plan`, already read over its sides:
    which two sides pair on which keys."""
    return {
        "planned_pairs": PlannedPairs(
            {key: side for key, side in sides.items() if side is not None},
            plan.pair_keys(),
            order=plan.precedence,
        ),
    }


def _origin_singleton(
    node: StrategyNode, origin: dict[int, str]
) -> frozenset[str] | None:
    gid = _origin_group(node, origin)
    return frozenset({gid}) if gid is not None else None


def _origin_group(node: StrategyNode, origin: dict[int, str]) -> str | None:
    """The group `node` came from, looking through the single-parent wraps
    assembly puts over a contributor."""
    while id(node) not in origin and len(node.parents) == 1:
        node = node.parents[0]
    return origin.get(id(node))


def side_members(node: StrategyNode, origin: dict[int, str]) -> frozenset[str] | None:
    """The planned groups whose rows `node` holds: its own group, or, for a
    merge assembled below the consumer, the groups of every side it joins.
    None when some rows are no group's."""
    gid = _origin_group(node, origin)
    if gid is not None:
        return frozenset({gid})
    if not isinstance(node, MergeNode):
        return None
    members: set[str] = set()
    for parent in node.parents:
        if (held := side_members(parent, origin)) is None:
            return None
        members |= held
    return frozenset(members)


def side_groups(parents: list[StrategyNode], origin: dict[int, str]) -> list[str]:
    """The group each of `parents` came from; a contributor split into several
    wraps appears once per wrap."""
    return [
        gid for parent in parents if (gid := _origin_group(parent, origin)) is not None
    ]
