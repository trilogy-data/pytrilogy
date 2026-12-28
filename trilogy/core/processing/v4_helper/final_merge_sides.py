"""FINAL's merge sides: the contributors' shapes and the covered contributors
folded into them."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from trilogy.constants import logger
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure
from trilogy.core.processing.nodes import StrategyNode

from .final_parts import _FinalAssembly
from .grain_contract import (
    _forced_dedup,
    _renders_grouped,
    _resolved_grain,
    _satisfy_parent_projection_contract,
)
from .join_plan_model import JoinPlan
from .models import GroupAttrs
from .parent_folds import (
    _fold_constant_parents,
    _fold_into_own_projection,
    _fold_passthrough_parents,
)
from .planned_key_sides import (
    _held_columns,
    _origin_group,
    _region_reads_by_side,
    _side_columns,
    side_groups,
)
from .planned_key_widening import _row_source_parents
from .planned_keys import _carry_planned_keys
from .strategy_common import _final_gate_keys, _iter_strategy_nodes


def _rows_once(
    node: StrategyNode,
    plan: JoinPlan,
    origin: dict[int, str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """A value over groups alone (`JoinPlan.over_groups`) is one row per tuple
    of what it outputs. Built over a bridge finer than its grain (a value at
    `city, tree_form` bridged by the rows by `city, species`) its rows repeat,
    and FINAL would pair each repeat: it is deduped to its outputs."""
    gid = _origin_group(node, origin)
    if gid is None or gid not in plan.over_groups:
        return node
    outputs = {o.address for o in node.output_concepts}
    if set(node.resolve().grain.components) <= outputs:
        return node
    node.unhide_output_concepts(list(node.output_concepts))
    deduped = _forced_dedup(node, list(node.output_concepts), environment)
    origin[id(deduped)] = gid
    return deduped


def _descends_from_any(node: StrategyNode, targets: set[int]) -> bool:
    return any(id(n) in targets for n in _iter_strategy_nodes(node))


def _subtree_restrictions(node: StrategyNode) -> tuple[list[BoolExpr], bool]:
    """Row-reducing filters applied anywhere under `node`: the conditions, and
    whether it also restricts in a way nothing can be compared against (a
    semijoin subselect or a row limit)."""
    conditions: list[BoolExpr] = []
    opaque = False
    for current in _iter_strategy_nodes(node):
        if current.conditions is not None:
            conditions.append(current.conditions)
        if current.existence_concepts or current.limit is not None:
            opaque = True
    return conditions, opaque


def _restrictions_survive(node: StrategyNode, siblings: list[StrategyNode]) -> bool:
    """Every row restriction `node` applies, a sibling applies too, so
    dropping it from the merge removes no rows."""
    conditions, opaque = _subtree_restrictions(node)
    if opaque:
        return False
    if not conditions:
        return True
    # a filter under a set feeder restricts the set, not the sibling's rows
    # (`Filters.set_gate_restricts_no_row`)
    sibling_conditions = [
        current.conditions
        for sibling in siblings
        for current in _iter_strategy_nodes(sibling, _row_source_parents)
        if current.conditions is not None
    ]
    return all(
        any(condition_implies(other, condition) for other in sibling_conditions)
        for condition in conditions
    )


def _merge_component_count(visible: list[set[str]], live: list[int]) -> int:
    """How many join-connected groups the live contributors form; a shared
    output address is the axis the merge would join them on."""
    component = {idx: idx for idx in live}
    for position, left in enumerate(live):
        for right in live[position + 1 :]:
            if not visible[left] & visible[right]:
                continue
            merged = {component[left], component[right]}
            target = min(merged)
            component = {
                idx: target if group in merged else group
                for idx, group in component.items()
            }
    return len(set(component.values()))


@dataclass(frozen=True)
class _FoldSides:
    """The merge contributors `_fold_covered_contributors` weighs: what each
    holds (`visible`), holds partial, and the regions it reads."""

    parents: list[StrategyNode]
    visible: list[set[str]]
    partials: list[set[str]]
    reads: list[frozenset[str]]
    needed: set[str]
    cover_nodes: set[int]
    relation_members: frozenset[str]

    def renders_in_full(self, idx: int, others: list[int]) -> bool:
        """Whether the survivors render every needed address `idx` carries,
        none of them PARTIAL where `idx` holds it complete."""
        visible, partials = self.visible, self.partials
        return all(
            any(
                address in visible[j]
                and (address in partials[idx] or address not in partials[j])
                for j in others
            )
            for address in visible[idx] & self.needed
        )


def _partial_columns(node: StrategyNode) -> set[str]:
    """What `node` holds only some members of: a merge that declines a span
    says so once resolved (`merge_node_outputs._declined_partials`)."""
    return {
        c.address for c in (*node.partial_concepts, *node.resolve().partial_concepts)
    }


def _fold_stand_in(sides: _FoldSides, idx: int, dropped: set[int]) -> int | None:
    """The survivor contributor `idx` folds into, or None when it stays."""
    visible, reads, parent = sides.visible, sides.reads, sides.parents[idx]
    if visible[idx] & sides.relation_members:
        return None
    if not _descends_from_any(parent, sides.cover_nodes):
        return None
    live = [j for j in range(len(sides.parents)) if j not in dropped]
    others = [j for j in live if j != idx]
    # its rows are a region's: only a survivor holding them can stand in
    if reads[idx] and not any(reads[idx] <= reads[j] for j in others):
        return None
    # Nothing at all in `needed` means this is an axis contributor whose
    # value is the join itself, not a column; only a cover contributor
    # whose columns moved elsewhere is foldable here.
    if not others or not visible[idx] & sides.needed:
        return None
    # Its columns living elsewhere doesn't make it inert: it may be the
    # only contributor sharing an axis with two siblings that share none
    # with each other, and dropping the bridge cross-joins them ON 1=1.
    if _merge_component_count(visible, others) > _merge_component_count(visible, live):
        return None
    if not sides.renders_in_full(idx, others):
        return None
    # Exactly its own key is shared with the survivors: fewer and the join
    # fans out, more and the join CONSTRAINS: the contributor is pairing
    # columns (item->order) that the survivors would otherwise pair freely,
    # so dropping it is not a no-op even though every column still renders.
    shared = visible[idx] & set().union(*(visible[j] for j in others))
    if _resolved_grain(parent) != shared:
        return None
    # ...on one survivor: split over two, its join is what pairs them
    # (`city` off one, `species` off another, met on a filtered value)
    stand_in = next((j for j in others if shared <= visible[j]), None)
    if stand_in is None:
        return None
    # a survivor sharing none of its columns pairs with it on nothing
    # (a one-row total): its filter restricts no key of these rows
    paired = [sides.parents[j] for j in others if visible[j] & visible[idx]]
    if not _restrictions_survive(parent, paired):
        return None
    return stand_in


def _fold_covered_contributors(
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    needed: set[str],
    cover_nodes: set[int],
    columns: list[set[str]],
    reads: list[frozenset[str]],
    absorbed: dict[int, list[StrategyNode]] | None = None,
) -> list[StrategyNode]:
    """Drop a merge contributor a sibling can now render in full. `absorbed`
    takes each dropped contributor by the survivor standing in for it: that
    survivor holds its group and pairs as it did, so the plan widens it to
    the dropped side's keys (`Filters.fold_keeps_its_pairing`).

    Election reads `output_concepts`, a projection boundary; the plan then
    widens a sibling PAST that boundary to the keys it owes, down to the scan
    that binds them. A contributor elected as the only exposer of a key can
    therefore end up rendering no column at all: the merge joins it to read
    nothing. The join is never built rather than built and deleted.

    `columns` are what each side holds, as stated (`_side_columns`): what its
    groups reach the merge with, what was folded into it or what a projection
    kept, and what the plan owes it. `reads` are the regions each side reads,
    off its group (`_planned_region_reads`). No built side's outputs or
    regions are read; its resolved grain, partial bindings and restrictions
    are.

    Rendering nothing is only the first condition; the rest are what make the
    drop row-identical rather than merely tidy:

    - The contributor was elected to cover a mandatory concept. An axis-only
      contributor (`_add_partial_completion_contributors`) is deliberately
      column-invisible (the axis IS its contribution), and is never folded.
      Nor is one holding a region's rows no survivor holds (`reads`), which
      covers an extent owner.
    - Dropping it leaves the survivors no less connected: it may be the only
      parent bridging two siblings that share no axis with each other.
    - A surviving sibling renders every needed address it carries, no less
      completely: a sibling holding the address PARTIAL cannot stand in for a
      complete binding.
    - What it shares with the survivors is exactly its own grain, so the join
      neither fanned them out nor constrained them.
    - It restricts no rows the survivors don't already restrict.
    """
    if len(parents) <= 1:
        return parents
    sides = _FoldSides(
        parents,
        columns,
        [_partial_columns(p) for p in parents],
        reads,
        needed,
        cover_nodes,
        environment.all_scoped_join_group_members(),
    )
    dropped: set[int] = set()
    for idx, parent in enumerate(parents):
        stand_in = _fold_stand_in(sides, idx, dropped)
        if stand_in is None:
            continue
        logger.info(
            f"[v4] folding invisible FINAL contributor {type(parent).__name__} "
            f"outputs={sorted(columns[idx])}; siblings render all of "
            f"{sorted(columns[idx] & needed)}"
        )
        dropped.add(idx)
        if absorbed is not None:
            absorbed.setdefault(id(parents[stand_in]), []).append(parent)
    return [p for idx, p in enumerate(parents) if idx not in dropped]


def _final_supply(
    side: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    environment: BuildEnvironment,
) -> set[str]:
    """What a FINAL side supplies its siblings' projection: what it holds as
    stated, widening included, less an authored relation member it does not
    hold before it. That member pairs through the relation, never as a
    column (a rowset's `wc` meets `customer_id` on `union join`)."""
    held = _held_columns(side, origin, rendered, narrowed, {})
    authored = environment.all_scoped_join_group_members() - held
    return _side_columns(side, origin, plan, rendered, narrowed, {}) - authored


def _claimed_off(
    fa: _FinalAssembly,
    side: StrategyNode,
    parents: list[StrategyNode],
    supplied: list[set[str]],
) -> set[str]:
    """What the FINAL cover elected `side` to supply and a sibling claims to
    render without outputting it (its group could, as a filter of its key):
    the claim does not take it off `side` (`Filters.elected_value_is_kept`)."""
    claimed = {
        address
        for parent, held in zip(parents, supplied)
        if parent is not side
        for address in held - {o.address for o in parent.usable_outputs}
    }
    return {
        concept.address
        for gid in side_groups([side], fa.origin)
        for concept in fa.cover.per_group.get(gid, [])
        if concept.address in claimed
    }


def _folded_constants(
    folded: Mapping[int, set[str]],
    replaced: Iterable[tuple[StrategyNode, StrategyNode]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> dict[int, set[str]]:
    """The constants `_fold_constant_parents` widened onto each side, keyed
    by the side as it now stands: projected in its place, or absorbing it."""
    out = {id(new): set(folded.get(id(old), set())) for new, old in replaced}
    for key, nodes in absorbed.items():
        for node in nodes:
            out.setdefault(key, set()).update(out.get(id(node), set()))
    return {key: cols for key, cols in out.items() if cols}


def _final_parent_shaped(
    parent: StrategyNode,
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    projected: set[int],
) -> bool:
    """A FINAL contributor's rows are shaped when its group's stage-2 rows
    are, when it renders grouped, or when the FINAL projected it itself."""
    gid = _origin_group(parent, origin)
    return (
        (gid is not None and attrs[gid].shapes_rows)
        or id(parent) in projected
        or _renders_grouped(parent)
    )


def _shaped_final_sides(
    fa: _FinalAssembly, parents: list[StrategyNode]
) -> list[StrategyNode]:
    """The sides narrowed to what FINAL reads and widened to the keys its
    plan pairs them on, siblings one projection renders folded into it."""
    environment, plan, origin, built = fa.environment, fa.plan, fa.origin, fa.built
    # Sibling contributors that descend from a common richer parent (one
    # renames the aggregate's grouping key while others derive from that same
    # aggregate) expose no shared output key (their declared grain is the
    # source-row grain), so the merge would cross-join them ON 1=1. Fold any
    # contributor whose outputs a row-preserving sibling already renders off
    # its own parents, collapsing the columns into one projection instead of
    # joining (same passthrough logic the per-group `_pre_merge_parents`
    # uses).
    final_needed = fa.mandatory_addresses | set(fa.final_merge_grain)
    folded: dict[int, set[str]] = {}
    parents = _fold_constant_parents(parents, final_needed, folded)
    # the FINAL WHERE reads its filter-only args off these parents
    contracted = parents
    fa.reaches = {
        gid: (
            fa.cover.holds(gid) & strict_fd_closure(environment, fa.built_filters[gid])
            if gid in fa.built_filters
            else fa.cover.holds(gid)
        )
        for gid in built
    }
    supplied = [
        _final_supply(p, origin, plan, fa.reaches, fa.wrapped, environment)
        for p in parents
    ]
    parents = _satisfy_parent_projection_contract(
        parents,
        [_final_parent_shaped(p, origin, fa.attrs, fa.projected) for p in parents],
        final_needed | fa.filter_only_addrs,
        fa.final_merge_grain,
        environment,
        supplied,
        [_claimed_off(fa, p, parents, supplied) for p in parents],
    )
    fa.narrowed = fa.wrapped | {
        id(new): frozenset(o.address for o in new.usable_outputs)
        for new, old in zip(parents, contracted)
        if new is not old
    }
    replaced = list(zip(parents, contracted))
    parents = _fold_passthrough_parents(
        parents,
        _region_reads_by_side(fa.group_graph, fa.attrs, parents, origin),
        fa.absorbed,
    )
    fa.constants = _folded_constants(folded, replaced, fa.absorbed)
    fa.also_holds = {
        key: frozenset(side_groups(nodes, origin)) for key, nodes in fa.absorbed.items()
    }
    _carry_planned_keys(parents, origin, plan, environment, fa.holdings(parents))
    parents = fa.project_planned_keys(parents)
    parents = _fold_into_own_projection(parents, fa.region_reads(parents), fa.absorbed)
    fa.also_holds = {
        key: frozenset(side_groups(nodes, origin)) for key, nodes in fa.absorbed.items()
    }
    parents = [_rows_once(p, plan, origin, environment) for p in parents]
    covered: dict[int, list[StrategyNode]] = {}
    parents = _fold_covered_contributors(
        parents,
        environment,
        final_needed | fa.filter_only_addrs | _final_gate_keys(fa.attrs, environment),
        {id(built[gid]) for gid, concepts in fa.per_group.items() if concepts},
        [fa.side_cols(p) for p in parents],
        fa.region_reads(parents),
        covered,
    )
    if covered:
        for key, nodes in covered.items():
            fa.also_holds[key] = fa.also_holds.get(key, frozenset()) | frozenset(
                side_groups(nodes, origin)
            )
        _carry_planned_keys(parents, origin, plan, environment, fa.holdings(parents))
    return parents
