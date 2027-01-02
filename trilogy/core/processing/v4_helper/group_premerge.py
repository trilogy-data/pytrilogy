"""A group's pre-merge parents: keyed parents, held lookup sides, the merge
plan and node, and the parents pruned or bridged."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_utility import membership_set_addresses
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_closure,
    strict_fd_closure,
)
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.processing.nodes import MergeNode, StrategyNode
from trilogy.core.processing.nodes.base_node import readable_outputs

from .grain_contract import _filter_built_columns, _forced_dedup, _rows_finer_than
from .join_plan import plan_final_join
from .join_plan_model import JoinPlan
from .models import GroupAttrs, pairing_keys
from .parent_folds import (
    _derives_from,
    _fold_constant_parents,
    _fold_into_own_projection,
    _fold_passthrough_parents,
    _is_row_preserving_filter,
)
from .planned_key_lookups import _project_planned_keys
from .planned_key_sides import (
    SideOrigins,
    _gates_alone,
    _held_groups,
    _join_elected_bridges,
    _origin_group,
    _planned_join,
    _planned_side,
    _side_columns,
    _side_cover,
    side_members,
)
from .planned_keys import _carry_planned_keys
from .strategy_common import _required_final_contract


def _read_past(
    node: StrategyNode, needed: frozenset[str], environment: BuildEnvironment
) -> set[str]:
    """What rendering `needed` reads beyond `node`'s outputs: each address and
    what it is computed from, a column `node` shows standing for its own."""
    shown = {c.address for c in node.output_concepts}
    stack = [a for a in needed if a not in shown]
    found: set[str] = set()
    while stack:
        address = stack.pop()
        if address in found or address in shown:
            continue
        found.add(address)
        concept = environment.concepts.get(address)
        if concept is not None and concept.lineage is not None:
            stack.extend(c.address for c in concept.lineage.concept_arguments)
    return found


def _drop_ancestor_parents(
    parents: list[StrategyNode],
    reads: Mapping[int, frozenset[str]],
    consumed: frozenset[str] | None = None,
    environment: BuildEnvironment | None = None,
) -> list[StrategyNode]:
    """Drop a parent that IS the relation another parent derives from.

    The planner can hand a consumer both a derived node and the very relation
    that node was built on, e.g. a virt-filter projection plus the row scan it
    filters. Merging them joins a node back to its own source, and once the
    consumer binds the shared columns to the source side, that source becomes
    load-bearing: a full extra pass over the row-grain relation to re-read
    columns the derived node already carries.

    Sound because the descendant's rows are all built FROM the ancestor, so
    matching them back on their shared columns is a 1:1 self-lookup that can
    neither filter nor fan out. The `<=` guard makes that exact: the
    descendant must already expose every column the ancestor would contribute,
    so dropping it removes a join and nothing else. Never a region's rows: a
    descendant that paired the ancestor on solid keys holds fewer rows.
    `reads` are the regions each parent reads, off its group
    (`_region_reads_by_side`). Below an aggregate given `consumed`, what it
    reads and must render, a filter projection's ancestor owes only what
    rendering those reads past the projection's own columns: not the `weight`
    under a `coalesce(weight, 1)` the projection already computed."""
    if len(parents) <= 1:
        return parents
    dropped: set[int] = set()
    for ancestor in parents:
        if id(ancestor) in dropped:
            continue
        ancestor_outputs = {c.address for c in ancestor.output_concepts}
        for descendant in parents:
            if descendant is ancestor or id(descendant) in dropped:
                continue
            owed = ancestor_outputs
            # a filter projection emits its parents' rows, so only what the
            # consumer reads is owed
            if (
                consumed is not None
                and environment is not None
                and _is_row_preserving_filter(descendant)
            ):
                owed = ancestor_outputs & _read_past(descendant, consumed, environment)
            if not owed <= {c.address for c in descendant.output_concepts}:
                continue
            if not reads[id(ancestor)] <= reads[id(descendant)]:
                continue
            if not _derives_from(descendant, ancestor):
                continue
            dropped.add(id(ancestor))
            break
    return [p for p in parents if id(p) not in dropped]


@dataclass(frozen=True)
class _PreMerge:
    """What a consumer's parents are merged against: the group plan they were
    built in and the columns each side renders."""

    environment: BuildEnvironment
    needed: set[str] | None
    carry_demands: Mapping[str, frozenset[str]]
    group_graph: nx.DiGraph | None
    built: dict[str, StrategyNode] | None
    attrs: dict[str, GroupAttrs] | None
    origin: dict[int, str] | None
    candidates: Sequence[str]
    bridges: Sequence[str]
    joined: Sequence[str]
    keying: frozenset[str]
    rendered: Mapping[str, frozenset[str]] | None
    narrowed: Mapping[int, frozenset[str]]


def _pruned_merge_parents(
    parents: list[StrategyNode],
    reads: Mapping[int, frozenset[str]],
    needed: set[str],
    absorbed: dict[int, list[StrategyNode]],
    consumed: frozenset[str] | None = None,
    environment: BuildEnvironment | None = None,
) -> list[StrategyNode]:
    """`parents` less the constant, passthrough and ancestor parents another
    covers; a passthrough's folds are recorded in `absorbed`."""
    parents = _fold_constant_parents(parents, needed)
    if len(parents) <= 1:
        return parents
    parents = _fold_passthrough_parents(parents, reads, absorbed)
    if len(parents) <= 1:
        return parents
    return _drop_ancestor_parents(parents, reads, consumed, environment)


def _pre_merge_plan(
    parents: list[StrategyNode],
    ctx: _PreMerge,
    rows_absorbed: dict[int, list[StrategyNode]],
) -> JoinPlan | None:
    return _merge_plan(
        parents,
        ctx.attrs,
        ctx.origin,
        ctx.group_graph,
        ctx.bridges,
        ctx.needed,
        ctx.carry_demands,
        ctx.environment,
        rows_absorbed,
    )


def _keyed_parents(
    parents: list[StrategyNode],
    plan: JoinPlan,
    origin: dict[int, str],
    ctx: _PreMerge,
    absorbed: dict[int, list[StrategyNode]],
    rows_absorbed: dict[int, list[StrategyNode]],
    reads: Mapping[int, frozenset[str]],
) -> tuple[list[StrategyNode], dict[int, list[StrategyNode]]]:
    """The parents carrying, or projected to, the keys the plan joins them
    on, with their lookup sides held; and what each absorbed, by position."""
    environment = ctx.environment
    stated = parents
    _carry_planned_keys(
        parents,
        origin,
        plan,
        environment,
        [_held_groups(parent, origin, rows_absorbed) for parent in parents],
    )
    before = parents
    parents = _project_planned_keys(
        parents,
        origin,
        plan,
        environment,
        [ctx.built[gid] for gid in ctx.candidates if ctx.built and gid in ctx.built],
    )
    rows_absorbed = _absorbed_by_position(before, parents, rows_absorbed)
    if ctx.attrs is None or ctx.rendered is None:
        return parents, rows_absorbed
    before = parents
    parents = _hold_lookup_sides(
        parents,
        ctx.attrs,
        origin,
        plan,
        ctx.needed,
        environment,
        [
            _side_columns(parent, origin, plan, ctx.rendered, ctx.narrowed, absorbed)
            for parent in parents
        ],
    )
    rows_absorbed = _absorbed_by_position(before, parents, rows_absorbed)
    folded = _fold_into_own_projection(
        parents,
        [reads[id(old)] for old in stated],
        rows_absorbed,
    )
    return folded, rows_absorbed


def _bridged_parents(
    parents: list[StrategyNode],
    plan: JoinPlan,
    built: dict[str, StrategyNode],
    ctx: _PreMerge,
) -> list[StrategyNode]:
    """`parents` joined to the bridges the plan elected."""
    return _join_elected_bridges(
        parents,
        [
            (_planned_side(built, gid), plan.keys_for(gid))
            for gid in plan.extras
            if gid in ctx.joined
        ],
        ctx.environment,
        frozenset(
            id(_planned_side(built, gid)) for gid in plan.extras if gid in ctx.keying
        ),
    )


def _planned_merge_join(
    parents: list[StrategyNode],
    plan: JoinPlan | None,
    origin: dict[int, str] | None,
    rows_absorbed: dict[int, list[StrategyNode]],
) -> dict[str, Any]:
    """The plan's join across `parents`, as MergeNode arguments."""
    if plan is None or origin is None:
        return {}
    return _planned_join(
        plan.across(
            [_held_groups(parent, origin, rows_absorbed) for parent in parents]
        ),
        {
            id(parent): (
                _held_groups(parent, origin, rows_absorbed)
                if side_members(parent, origin) is not None
                else None
            )
            for parent in parents
        },
    )


def _pre_merge_node(
    parents: list[StrategyNode],
    plan: JoinPlan | None,
    ctx: _PreMerge,
    rows_absorbed: dict[int, list[StrategyNode]],
    force_join_type: JoinType | None,
    preexisting_conditions: BoolExpr | None,
) -> MergeNode:
    origin, attrs = ctx.origin, ctx.attrs
    all_outputs = readable_outputs(parents)
    return MergeNode(
        input_concepts=all_outputs,
        output_concepts=all_outputs,
        environment=ctx.environment,
        parents=parents,
        force_join_type=force_join_type,
        preexisting_conditions=preexisting_conditions,
        gates=(
            _gate_sides(parents, origin, attrs, rows_absorbed)
            if origin is not None and attrs is not None
            else frozenset()
        ),
        # a region domain hosts its spans' extension rows: preserve it, and
        # the feeder only where it holds a value-NULL key
        host_stitch=any(p.region_spans for p in parents),
        **_planned_merge_join(parents, plan, origin, rows_absorbed),
    )


def _pre_merge_parents(
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    reads: Mapping[int, frozenset[str]],
    carry_demands: Mapping[str, frozenset[str]] | None = None,
    needed: set[str] | None = None,
    group_graph: nx.DiGraph | None = None,
    built: dict[str, StrategyNode] | None = None,
    force_join_type: JoinType | None = None,
    preexisting_conditions: BoolExpr | None = None,
    attrs: dict[str, GroupAttrs] | None = None,
    origin: dict[int, str] | None = None,
    candidates: Sequence[str] = (),
    bridges: Sequence[str] = (),
    joined: Sequence[str] = (),
    keying: frozenset[str] = frozenset(),
    rendered: Mapping[str, frozenset[str]] | None = None,
    narrowed: Mapping[int, frozenset[str]] | None = None,
    consumed: frozenset[str] | None = None,
) -> list[StrategyNode]:
    """Collapse a multi-parent set into a single MergeNode that auto-joins
    on shared output concepts. Non-merging generators (GroupNode for
    aggregate/group_to, WindowNode, FilterNode) emit `joins=[]` and let the
    renderer pick one parent as base, so multi-parent without a merge
    yields `Referenced table "X" not found` binder errors when the SELECT
    references the dropped parent. Wrapping here keeps the generators
    simple and the join logic in one place.

    `force_join_type` overrides join inference; a caller merging in a FILTER
    scan (a WHERE-only root a constraint edge feeds this consumer) passes
    INNER, since a filter may only remove rows and a preserving join would
    re-admit the rows it rejects. `preexisting_conditions` are the request
    atoms the parents' groups already applied: the merge's typing must not
    null-extend the branch carrying one (as the FINAL merge already knows),
    or a declared-subset boundary FULL-joined to a filtered scan of its
    superset resurrects the rows the WHERE rejected."""
    if len(parents) <= 1:
        return parents
    absorbed: dict[int, list[StrategyNode]] = {}
    parents = _pruned_merge_parents(
        parents, reads, needed or set(), absorbed, consumed, environment
    )
    if len(parents) <= 1:
        return parents
    ctx = _PreMerge(
        environment,
        needed,
        carry_demands or {},
        group_graph,
        built,
        attrs,
        origin,
        candidates,
        bridges,
        joined,
        keying,
        rendered,
        narrowed or {},
    )
    rows_absorbed = (
        _finer_absorbed(absorbed, parents, origin, attrs, environment)
        if origin is not None and attrs is not None
        else {}
    )
    plan = _pre_merge_plan(parents, ctx, rows_absorbed)
    if plan is not None and origin is not None:
        parents, rows_absorbed = _keyed_parents(
            parents, plan, origin, ctx, absorbed, rows_absorbed, reads
        )
    # After widening, not before: a parent that has just been handed the join
    # key it was missing needs no bridge.
    if plan is not None and built is not None:
        parents = _bridged_parents(parents, plan, built, ctx)
    if len(parents) <= 1:
        if isinstance(origin, SideOrigins):
            origin.folded[id(parents[0])] = _held_groups(
                parents[0], origin, rows_absorbed
            )
        return parents
    node = _pre_merge_node(
        parents, plan, ctx, rows_absorbed, force_join_type, preexisting_conditions
    )
    return [node]


def _gate_sides(
    parents: list[StrategyNode],
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    absorbed: Mapping[int, list[StrategyNode]],
) -> frozenset[int]:
    """The parents holding only WHERE aggregates' own groups, beside one
    holding a select-phase group: they gate its rows and add none."""
    phases = {
        id(parent): {
            _gates_alone(attrs[gid]) for gid in _held_groups(parent, origin, absorbed)
        }
        for parent in parents
    }
    if not any(False in held for held in phases.values()):
        return frozenset()
    return frozenset(key for key, held in phases.items() if held == {True})


def _row_grain(concepts: Iterable[BuildConcept]) -> frozenset[str]:
    """The keys of the rows `concepts` are read off: a filtered value's are
    its content's, as a filter claims the select's grain."""
    return frozenset().union(
        *(
            pairing_keys(source.grain.components if source.grain else ())
            for c in concepts
            for source in (
                [c.lineage.content]
                if isinstance(c.lineage, BuildFilterItem)
                and isinstance(c.lineage.content, BuildConcept)
                else [c]
            )
        )
    )


def _absorbed_by_position(
    before: list[StrategyNode],
    after: list[StrategyNode],
    absorbed: dict[int, list[StrategyNode]],
) -> dict[int, list[StrategyNode]]:
    """`absorbed` keyed by the nodes a one-for-one rewrite of the parents
    replaced each survivor with."""
    return {
        id(new): absorbed[id(old)]
        for old, new in zip(before, after, strict=True)
        if id(old) in absorbed
    }


def _hold_lookup_sides(
    parents: list[StrategyNode],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
    plan: JoinPlan,
    needed: set[str] | None,
    environment: BuildEnvironment,
    columns: list[set[str]],
) -> list[StrategyNode]:
    """A row step claiming a coarser grain than the rows it reads, paired on
    keys that hold that grain, is a lookup on them: it holds each of their
    rows once. Left one row per source row, every row of a key meets every
    other (a class by species off the trees beside the per-tree step it is
    joined to on species, #977). It keeps what the keys determine; anything
    finer the reader needs, another side has to supply, or it stays whole.

    `columns` are what each side holds (`_side_columns`); a side held before
    supplies only what its keys determine. Whether the built rows are finer
    than the keys is the one physical read: it follows the datasource the
    scan resolved to. A filtered value's step is held the same way: built per
    row, it repeats its value once per row of its key
    (`Filters.lookup_side_counts_once`)."""
    held = list(parents)
    for idx, parent in enumerate(parents):
        gid = _origin_group(parent, origin)
        if gid is None or not parent.parents:
            continue
        group, keys = attrs[gid], plan.keys_for(gid)
        # a membership's step holds its set's feeder as a parent: a dedup
        # over it would read the feeder's rows; a filtered row identity
        # (`tree_id ? c`) is no value of the keys it pairs on
        lookups = (
            (Derivation.BASIC, Derivation.FILTER)
            if not (parent.existence_concepts and _reads_a_set(group, environment))
            and _filtered_off_keys(group, keys, environment)
            else (Derivation.BASIC,)
        )
        # a `by *` total is one value on every row, whatever keys it rides
        determined = build_fd_closure(environment, keys | {ALL_ROWS_ADDRESS})
        if (
            group.derivation not in lookups
            or not keys
            or not group.grain_components
            or not group.grain_components <= determined
            or not _rows_finer_than(parent, keys, environment)
        ):
            continue
        supplied = set().union(*(c for j, c in enumerate(columns) if j != idx))
        wanted = columns[idx] if needed is None else columns[idx] & needed
        if wanted - determined - supplied:
            continue
        # the reader's row columns only this side outputs stay whole on it
        others = {
            o.address
            for j, p in enumerate(parents)
            if j != idx
            for o in p.usable_outputs
        }
        if (
            needed is not None
            and (needed & {o.address for o in parent.usable_outputs})
            - determined
            - others
        ):
            continue
        columns[idx] &= determined
        exposed = {o.address: o for o in parent.usable_outputs}
        concepts = [c for address, c in exposed.items() if address in determined]
        held[idx] = _forced_dedup(parent, concepts, environment, determined)
    return held


def _reads_a_set(group: GroupAttrs, environment: BuildEnvironment) -> bool:
    """A value of `group` filters on a membership. A set wired below it for
    another value (the WHERE's, a sibling filter's) is no feeder of its own
    (`Filters.held_lookup_beside_a_set`)."""
    return any(
        isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
        and membership_set_addresses(lineage.where)
        for m in group.primary_members
    )


def _filtered_off_keys(
    group: GroupAttrs, keys: frozenset[str], environment: BuildEnvironment
) -> bool:
    """Every value `group` filters is a column it is paired on (`species ? c`
    beside `species`) or an aggregate, one value per group of its own grain
    (`Filters.aggregate_filter_counts_once`)."""
    return all(
        isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
        and isinstance(lineage.content, BuildConcept)
        and (
            lineage.content.address in keys
            or lineage.content.derivation == Derivation.AGGREGATE
        )
        for m in group.primary_members
    )


def _merge_plan(
    parents: list[StrategyNode],
    attrs: dict[str, GroupAttrs] | None,
    origin: dict[int, str] | None,
    group_graph: nx.DiGraph | None,
    bridges: Sequence[str],
    needed: set[str] | None,
    carry_demands: Mapping[str, frozenset[str]],
    environment: BuildEnvironment,
    absorbed: Mapping[int, list[StrategyNode]] | None = None,
) -> JoinPlan | None:
    """A consumer's join plan over the groups its row parents came from, with
    the bridges stage 2 elected for it (`GroupAttrs.bridges`) as extras. A
    side merged below the consumer stands for the groups it joins; it takes no
    bridge, since its own merge joined what pairs them. A sibling folded into
    a side is one of its groups: its rows are the side's
    (`Filters.folded_rows_key_the_side`). None when a side is no group's:
    resolve discovers the keys."""
    if attrs is None or origin is None or group_graph is None:
        return None
    own = [side_members(parent, origin) for parent in parents]
    if any(m is None for m in own):
        return None
    member_sets = [_held_groups(parent, origin, absorbed or {}) for parent in parents]
    sides = [gid for m in member_sets for gid in sorted(m)]
    merged_below = sum(len(m or ()) for m in own) != len(parents)
    cover = _side_cover(attrs, sides, needed or set(), environment)
    return plan_final_join(
        group_graph,
        attrs,
        cover,
        [c for concepts in cover.values() for c in concepts],
        environment,
        _required_final_contract(attrs).authored_axes,
        split=frozenset(gid for gid in sides if sides.count(gid) > 1),
        contracted={gid: carry_demands.get(gid, frozenset()) for gid in sides},
        extras=() if merged_below else bridges,
        columns={
            gid: _filter_built_columns(environment, parent, attrs[gid].grain_components)
            for parent in parents
            if (gid := _origin_group(parent, origin)) is not None
            and attrs[gid].derivation == Derivation.FILTER
        },
    )


def _finer_absorbed(
    absorbed: Mapping[int, list[StrategyNode]],
    parents: list[StrategyNode],
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> dict[int, list[StrategyNode]]:
    """Of the siblings folded into each parent, those whose rows are finer
    than the parent's own groups: the side holds those rows, keyed by their
    grain. One its own grain determines adds no row to pair."""
    out: dict[int, list[StrategyNode]] = {}
    for parent in parents:
        grain = strict_fd_closure(
            environment,
            frozenset().union(
                *(
                    pairing_keys(attrs[g].grain_components)
                    for g in side_members(parent, origin) or ()
                )
            ),
        )
        finer = [
            node
            for node in absorbed.get(id(parent), [])
            if _origin_group(node, origin) is not None
            and not _row_grain(node.output_concepts) <= grain
        ]
        if finer:
            out[id(parent)] = finer
    return out
