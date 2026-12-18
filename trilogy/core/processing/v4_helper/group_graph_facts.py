"""The facts a group states: its grain, with the overrides a grouping parent,
a window or a scalar spine widens it by."""

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept, is_grouping_identity
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines_all

from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS
from .edges import EdgeMap, lineage_predecessors
from .group_behaviors import behavior_for
from .group_graph_base import Demand
from .group_graph_set_records import GroupFacts, _leaf_inputs
from .join_plan_identity import authored_axes, merge_axes
from .join_plan_model import final_predecessors
from .models import ConceptAttrs, ConceptSets, GroupAttrs, GroupBucket


def _build_group_facts(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    buckets: dict[str, GroupBucket],
) -> dict[str, GroupFacts]:
    facts: dict[str, GroupFacts] = {}
    for gid in group_graph.nodes:
        a = attrs[gid]
        facts[gid] = GroupFacts(
            primary=set(a.primary_members),
            grain=frozenset(a.grain_components),
            derivation=a.derivation,
            behavior=behavior_for(a.derivation),
        )
    for gid, bucket in buckets.items():
        facts[gid].native_grain = facts[gid].behavior.native_grain(
            bucket, concept_graph, concept_edges, concept_attrs
        )
    return facts


def _grouping_output_contributors(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    rides: dict[str, frozenset[str]],
    gid: str,
) -> list[str]:
    """`gid`'s lineage predecessors that sit on a grouping output: the grouping
    groups themselves plus any group already established as riding one. ROOT
    predecessors never qualify: they carry raw fact columns the grouped rows do
    not have."""
    return [
        pred
        for pred in lineage_predecessors(group_graph, group_edges, gid)
        if pred in rides
    ]


_GLOBAL_GRAIN = frozenset({ALL_ROWS_ADDRESS})


def _extend_grouping_output_rides(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    lineage_parents: dict[str, set[str]],
    rides: dict[str, frozenset[str]],
) -> bool:
    """One pass: mark every non-grouping group whose whole input demand is met
    by grouping-output contributors as riding that grouping grain, re-anchoring
    its grain when it was pinned finer. Returns whether anything changed."""
    changed = False
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID or gid in rides:
            continue
        if (
            fact.derivation == Derivation.ROOT
            or fact.derivation in GROUPING_DERIVATIONS
        ):
            continue
        leaves = _leaf_inputs(fact.primary, fact.primary, lineage_parents)
        if not leaves:
            continue
        contributors = _grouping_output_contributors(
            group_graph, group_edges, rides, gid
        )
        grains = {rides[pred] for pred in contributors}
        # a global aggregate is one row that broadcasts onto any grain
        if len(grains) > 1:
            grains -= {_GLOBAL_GRAIN}
        if len(grains) != 1:
            continue
        grouping_grain = next(iter(grains))
        covered = set(grouping_grain) | _GLOBAL_GRAIN
        for pred in contributors:
            covered |= facts[pred].primary
        if not leaves <= covered:
            continue
        rides[gid] = grouping_grain
        changed = True
        if not fact.grain <= grouping_grain:
            fact.regrain(grouping_grain)
    return changed


def _apply_grouping_parent_grain_overrides(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    lineage_parents: dict[str, set[str]],
) -> None:
    """Correct non-grouping groups that compute pointwise over grouping parents.

    Iterated to a fixed point because a *chained* named intermediate reaches the
    grouping output one bucket further out than the one-hop spelling: `parent <-
    case when level = 0 then category end` over `level <- grouping(category) +
    grouping(class)` consumes `level`, a primary of a sibling BASIC rather than
    of the ROLLUP itself, so `parent` only reads as pointwise-over-the-rollup
    once that sibling has been marked. Left pinned at its key-transitive fact
    grain, `parent` keeps a redundant fact rescan alive through parent election,
    and that rescan INNER JOINs back onto the ROLLUP rows on their NULL-injected
    grouping keys, fanning every subtotal row out. Each pass only adds to
    `rides`, so this terminates.

    A rowset boundary is a fixed-grain barrier too: a projection computed
    pointwise over its handles emits the boundary's rows, so a grain pinned
    outside that identity (the coalesced axis of a scoped join over the
    handles) re-anchors to it rather than deduplicating the rows to the axis
    and re-joining the boundary for every other column."""
    rides: dict[str, frozenset[str]] = {
        gid: fact.grain
        for gid, fact in facts.items()
        if gid != FINAL_NODE_ID
        and fact.grain
        and (
            fact.derivation in GROUPING_DERIVATIONS
            or fact.derivation == Derivation.ROWSET
        )
    }
    while _extend_grouping_output_rides(
        group_graph, group_edges, facts, lineage_parents, rides
    ):
        pass


def _anchor_scalars_to_dim_peel_key(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    attrs: dict[str, GroupAttrs],
    region_join_keys: frozenset[str],
) -> None:
    """A BASIC reading only a dim-peel scan runs on that scan's rows, one per
    entity key, whatever grain its own lineage pins.

    `upper(address.state)` beside `sum(net_paid) by customer.sk` peels `state`
    onto a `customer -> address` scan keyed by `customer.sk`, while the scalar
    stays pinned at `address.sk`, which the FINAL merge never names. Left
    there it cannot carry the entity key and joins its siblings keyless.

    A region's span riding hidden on a solid fact scan (`region_join_keys`)
    is not the scan's key: `status` over the orders scan carrying
    `customer_id` for the domain stays at the order grain, or it cannot carry
    `amount` for the WHERE and is joined to its own parent on the span."""
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID or fact.derivation != Derivation.BASIC:
            continue
        parents = lineage_predecessors(group_graph, group_edges, gid)
        keys = {
            attrs[pred].anchor_keys - region_join_keys
            for pred in parents
            if facts[pred].derivation == Derivation.ROOT
        }
        if len(keys) != 1 or len(parents) != sum(
            facts[pred].derivation == Derivation.ROOT for pred in parents
        ):
            continue
        key = next(iter(keys))
        if key and not fact.grain <= key:
            fact.regrain(key)


def _grouping_lineage_ancestors(
    gid: str,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
) -> set[str]:
    """The grouping groups `gid` reads directly or through BASIC groups."""
    out: set[str] = set()
    seen: set[str] = set()
    stack = [gid]
    while stack:
        node = stack.pop()
        for pred in lineage_predecessors(group_graph, group_edges, node):
            if pred in seen:
                continue
            seen.add(pred)
            if facts[pred].derivation in GROUPING_DERIVATIONS:
                out.add(pred)
            elif facts[pred].derivation == Derivation.BASIC:
                stack.append(pred)
    return out


def _widen_window_grain_to_grouping_parent(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    environment: BuildEnvironment,
) -> None:
    """A WINDOW runs pointwise over its parent's rows; it never reduces grain.
    Its bucket grain is the partition-by key, which can be coarser than the
    rows it actually emits: a `rank() over (partition by g1)` over a `sum() by
    rollup g1, g2` produces one row per rollup row (grain g1, g2), not one per
    g1. Left at the partition grain, the window node exposes only g1, so the
    FINAL merge joins it back to the dims on that single non-unique key and
    fans out the ROLLUP subtotal rows. Widen to the grouping parent's grain so
    the window carries the full join key; a ROLLUP parent's grouping() flags
    are part of that key, the only thing telling a subtotal row from a NULL
    key's detail row. A window ordering by a scalar over the aggregate
    (`coalesce(sum(x), 0)`) reads the grouping group through that BASIC."""
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID or fact.derivation != Derivation.WINDOW:
            continue
        grouping_grains = {
            facts[pred].grain
            | {
                m
                for m in facts[pred].primary
                if (c := environment.concepts.get(m)) is not None
                and is_grouping_identity(c)
            }
            for pred in _grouping_lineage_ancestors(
                gid, group_graph, group_edges, facts
            )
        }
        if len(grouping_grains) != 1:
            continue
        parent_grain = next(iter(grouping_grains))
        if fact.grain < parent_grain:
            fact.regrain(parent_grain)


def _widen_mixed_scalar_basic_to_final_spine(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, GroupFacts],
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    stated: ConceptSets,
    relation_edge_members: frozenset[str] = frozenset(),
) -> None:
    """A BASIC scalar mixing row values with a by-key aggregate
    (`order_status <- case when amount = min(amount) by user_id ...`) is
    pointwise over the merged row stream, not over its args' composite grain.
    Left at that coarser grain beside a finer FINAL merge it becomes a
    row-bearing contributor whose key set is disjoint from its siblings'
    (stranded cover, keyless merge), and its joined value NULLs out on
    extension rows where the CASE's ELSE must produce a value. Widen to the
    FINAL merge grain so the group hosts the spine merge itself and computes
    the scalar over the full, extension-bearing stream."""
    if FINAL_NODE_ID not in facts:
        return
    candidates: list[str] = []
    for gid, fact in facts.items():
        if fact.derivation != Derivation.BASIC or not fact.grain:
            continue
        if not group_graph.has_edge(gid, FINAL_NODE_ID):
            continue
        lineage_preds = lineage_predecessors(group_graph, group_edges, gid)
        pred_derivations = {facts[pred].derivation for pred in lineage_preds}
        if Derivation.ROOT not in pred_derivations or not (
            pred_derivations & GROUPING_DERIVATIONS
        ):
            continue
        candidates.append(gid)
    if not candidates:
        return
    groups = final_predecessors(group_graph, attrs)
    spine = merge_axes(
        groups,
        attrs,
        mandatory_list,
        authored_axes(groups, attrs, environment, relation_edge_members),
        stated.row_columns,
    )
    # Only a spine that is the result's own row identity qualifies: every
    # spine key is a requested output, or is FD-determined by them (the by-key
    # aggregate's key under an output fact grain). A merge grain carrying
    # genuinely finer internal keys (raw fact keys under a store/week output)
    # means the scalar rides post-dedup; re-graining it onto that finer
    # internal stream would misplace it.
    if not spine:
        return
    mandatory_addresses = {c.address for c in mandatory_list}
    extra_keys = spine - mandatory_addresses
    if extra_keys and not strict_fd_determines_all(
        environment, mandatory_addresses, extra_keys
    ):
        return
    for gid in candidates:
        if facts[gid].grain < spine:
            facts[gid].regrain(spine)


def _stated_facts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    demand: Demand,
    stated: ConceptSets,
) -> tuple[dict[str, GroupFacts], frozenset[str]]:
    """The groups' facts with every grain correction applied, and the keys a
    region domain's rows join back on at FINAL."""
    environment = demand.environment
    facts = _build_group_facts(
        group_graph,
        attrs,
        demand.concept_graph,
        demand.concept_edges,
        demand.concept_attrs,
        buckets,
    )
    _apply_grouping_parent_grain_overrides(
        group_graph, group_edges, facts, demand.lineage_parents
    )
    _widen_window_grain_to_grouping_parent(group_graph, group_edges, facts, environment)
    # what a region domain's rows join back on, at FINAL
    region_join_keys: frozenset[str] = frozenset().union(
        *(a.extent_spans for a in attrs.values())
    )
    _anchor_scalars_to_dim_peel_key(
        group_graph, group_edges, facts, attrs, region_join_keys
    )
    _widen_mixed_scalar_basic_to_final_spine(
        group_graph,
        group_edges,
        facts,
        attrs,
        demand.mandatory_list,
        environment,
        stated,
        demand.relation_edge_members,
    )
    return facts, region_join_keys
