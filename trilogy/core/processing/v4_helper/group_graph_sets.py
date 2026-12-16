"""Each group's concept sets: its inputs, its stated facts and the
capability it forwards to its readers."""

from collections.abc import Iterable
from dataclasses import dataclass, field

from trilogy.constants import logger
from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    is_grouping_identity,
)
from trilogy.core.models.build_environment import (
    BuildEnvironment,
)
from trilogy.core.processing.condition_utility import (
    _pinned_values,
    args_holding_on_absent,
)
from trilogy.core.processing.functional_dependency import (
    joined_fd_closure,
    reads_select_grain,
    strict_fd_closure,
    strict_fd_determines,
    strict_fd_determines_all,
)
from trilogy.core.processing.node_generators.presence_probe import is_presence_probe

from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    dependency_subgraph,
    edge_kind,
    edges_of_kind,
    lineage_predecessors,
    lineage_subgraph,
)
from .group_behaviors import Behavior, behavior_for
from .group_graph_base import (
    Demand,
    _grain_determines,
    _scan_columns,
    row_parents,
)
from .join_plan import (
    authored_axes,
    final_predecessors,
    merge_axes,
)
from .joined_rows import joined_rows_group
from .models import (
    ConceptAttrs,
    ConceptSets,
    GroupAttrs,
    GroupBucket,
)


def _leaf_inputs(
    starts: Iterable[str], primaries: set[str], lineage_parents: dict[str, set[str]]
) -> set[str]:
    """The first non-primary lineage ancestors of the primaries in `starts`:
    the columns a group actually consumes for them. Walks through primaries
    computed inside the group (a primary whose lineage arg is another primary,
    such as a chained rename) so the demand bottoms out on real inputs, not
    intermediates."""
    leaves: set[str] = set()
    for c in starts:
        stack = list(lineage_parents.get(c, set()))
        seen: set[str] = set()
        while stack:
            p = stack.pop()
            if p in seen:
                continue
            seen.add(p)
            if p in primaries:
                stack.extend(lineage_parents.get(p, set()))
            else:
                leaves.add(p)
    return leaves


def _offered_at_grain(
    offered: set[str], fact: "GroupFacts", environment: BuildEnvironment
) -> set[str]:
    """What a BASIC step offers FINAL: a column of rows finer than its grain
    would put those rows under it (a class by species carrying the trees'
    `tree_id` holds one row per tree, #972); FINAL reads it off the rows."""
    if fact.derivation != Derivation.BASIC or not fact.grain:
        return offered
    determined = strict_fd_closure(environment, fact.grain)
    if not all(_declared_at(environment, determined, addr) for addr in fact.primary):
        return offered
    return offered & (fact.primary | determined)


def _offered_to_final(
    offered: set[str], fact: "GroupFacts", environment: BuildEnvironment
) -> set[str]:
    """What a group offers FINAL of the columns it can carry. A value an
    aggregate's input read is not one it groups by: FINAL reads it off the
    rows it describes."""
    if fact.derivation in GROUPING_DERIVATIONS:
        return offered & (fact.primary | fact.grain)
    return _offered_at_grain(offered, fact, environment)


def _siblings(group_graph: nx.DiGraph, gid: str, succ: str) -> list[str]:
    """The groups feeding `succ` beside `gid`."""
    return [
        pred
        for pred in group_graph.predecessors(succ)
        if pred not in (gid, FINAL_NODE_ID)
    ]


def _declared_at(
    environment: BuildEnvironment, determined: frozenset[str], addr: str
) -> bool:
    """A member whose own grain sits in `determined` (a select-grain value has
    none)."""
    concept = environment.concepts.get(addr)
    if concept is None or reads_select_grain(concept):
        return False
    keys = concept.grain.components if concept.grain else set()
    return bool(keys) and keys <= determined


def _rows_at_grain(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    facts: dict[str, "GroupFacts"],
    gid: str,
) -> bool:
    """A row step's rows are one per its grain when it reads only groups."""
    parents = lineage_predecessors(group_graph, group_edges, gid)
    return bool(parents) and all(
        facts[p].derivation in GROUPING_DERIVATIONS for p in parents
    )


def _stored_columns(environment: BuildEnvironment) -> frozenset[str]:
    """Every address some datasource binds as a column of this plan."""
    return frozenset().union(
        *(_scan_columns(ds, environment) for ds in environment.datasources.values())
    )


@dataclass
class GroupFacts:
    primary: set[str]
    grain: frozenset[str]
    derivation: Derivation | None
    behavior: Behavior
    native_grain: frozenset[str] = frozenset()

    def regrain(self, grain: frozenset[str]) -> None:
        """Re-anchor the rows this group emits, declared and native alike."""
        self.grain = grain
        self.native_grain = grain


@dataclass
class GroupIOPlan:
    capability: dict[str, set[str]] = field(default_factory=dict)
    outputs: dict[str, set[str]] = field(default_factory=dict)
    inputs: dict[str, set[str]] = field(default_factory=dict)

    @classmethod
    def for_groups(cls, group_graph: nx.DiGraph) -> "GroupIOPlan":
        return cls(
            capability={gid: set() for gid in group_graph.nodes},
            outputs={gid: set() for gid in group_graph.nodes},
            inputs={gid: set() for gid in group_graph.nodes},
        )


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


def _solid_aggregate_over_region_group(
    gid: str,
    pgid: str,
    addr: str,
    fact: GroupFacts,
    domain_readers: set[str],
    environment: BuildEnvironment,
) -> bool:
    """An aggregate a solid parent computes by a key absent on a region does
    not ride through a grouping over that region's rows: there the key's NULL
    group unites the padded rows with the value NULL ones, so the solid
    aggregate's NULL group (value NULL only) cannot be read back off it.
    FINAL sources it from its producer instead."""
    if (
        gid not in domain_readers
        or pgid in domain_readers
        or fact.derivation not in GROUPING_DERIVATIONS
        or addr in fact.grain
    ):
        return False
    concept = environment.concepts.get(addr)
    return concept is not None and concept.derivation == Derivation.AGGREGATE


def _topological_dependency_order(
    group_graph: nx.DiGraph, group_edges: EdgeMap
) -> list[str] | None:
    dep_graph = dependency_subgraph(group_graph, group_edges)
    try:
        return list(nx.topological_sort(dep_graph))
    except nx.NetworkXUnfeasible:
        try:
            cycle = nx.find_cycle(dep_graph)
        except nx.NetworkXNoCycle:
            cycle = None
        logger.warning(
            "[v4] group-graph lineage cycle, skipping concept-set pass: %s",
            cycle,
        )
        return None


def _hosted_condition_outputs(
    atoms: list[BoolExpr], derivation: Derivation | None, capability: set[str]
) -> set[str]:
    if derivation in GROUPING_DERIVATIONS or not any(
        arg.derivation == Derivation.AGGREGATE
        for atom in atoms
        for arg in atom.row_arguments
    ):
        return set()
    return {arg.address for atom in atoms for arg in atom.row_arguments} & capability


@dataclass
class _InputPass:
    """What `_concept_sets` derives before its reverse pass, read by
    each group's inputs (`_group_inputs`)."""

    demand: "Demand"
    attrs: dict[str, GroupAttrs]
    domain_carried: dict[str, set[str]]
    domain_gids: set[str]
    domain_members: dict[str, set[str]]
    existence_demand: dict[str, set[str]]
    facts: dict[str, GroupFacts]
    final_condition_args: set[str]
    final_gate_grains: frozenset[str]
    group_edges: EdgeMap
    group_graph: nx.DiGraph
    io: GroupIOPlan
    lineage_sub: nx.DiGraph
    mandatory_alias_addresses: set[str]
    region_join_keys: frozenset[str]
    solid: set[str]
    pin_anchors: dict[str, frozenset[str]]
    # the group holding a scoped rowset join's rows under the WHERE, if any
    joined_rows: str | None
    # the rowsets each aggregate group's rows come from (`GroupBucket.populations`)
    populations: dict[str, frozenset[str]]


def _groups_joined_rows(gid: str, ctx: _InputPass) -> bool:
    """`gid` groups the rows the joined-rows host holds."""
    host = ctx.joined_rows
    return (
        host is not None
        and ctx.facts[gid].derivation in GROUPING_DERIVATIONS
        and ctx.group_graph.has_edge(host, gid)
    )


def _held_off_joined_rows(gid: str, ctx: _InputPass) -> set[str]:
    """The shown columns a group of the joined rows holds on each of its rows:
    those its grain fixes. FINAL reads them there, as it reads the group's
    keys; read off the host they are the joined rows again, paired back with
    the group and deduplicated (39726, 143848). Fixed means on the joined
    rows (`_split_null_group_changes_values`)."""
    host = ctx.joined_rows
    if host is None or not _groups_joined_rows(gid, ctx):
        return set()
    shown = (
        ctx.io.capability[gid]
        & ctx.mandatory_alias_addresses
        & (ctx.io.capability[host])
    )
    if not _split_null_group_changes_values(gid, ctx):
        return shown
    held = ctx.facts[gid].grain | _pinned_by_host(host, ctx)
    return shown & joined_fd_closure(ctx.demand.environment, held)


def _pinned_by_host(host: str, ctx: _InputPass) -> set[str]:
    """The columns the host's WHERE pins to one literal, a join key's mates
    included: one value on every hosted row (`where t.tag = 'x'`; 237129)."""
    pinned = {
        p[0]
        for atom in ctx.attrs[host].condition_atoms
        if (p := _pinned_values(atom)) is not None and len(p[1]) == 1
    }
    for relation in ctx.demand.environment.scoped_join_relations():
        if relation & pinned:
            pinned |= relation
    return pinned


def _split_null_group_changes_values(gid: str, ctx: _InputPass) -> bool:
    """Inside a rowset its grain fixes its columns; on the joined rows they
    can vary only across the rows that rowset pads, which hold NULL for each
    of its columns. An aggregate of that rowset's columns alone reads the same
    on any split of them; one reading another rowset's does not (`sum(t.w0)
    by r.species` beside the rows `r` pads, `r.tree_form` holding `t`'s key
    there: 236662)."""
    fact = ctx.facts[gid]
    environment = ctx.demand.environment
    own = environment.rowsets_of(fact.grain)
    args = _leaf_inputs(fact.primary, set(fact.primary), ctx.demand.lineage_parents)
    return len(own) != 1 or not environment.rowsets_of(args - fact.grain) <= own


def _never_padded(rowsets: set[str], environment: BuildEnvironment) -> bool:
    """Every rowset of `rowsets` is a `subset join`'s kept side."""
    kept = environment.domain_graph.statement_kept_side_keys()
    keys = {
        a
        for r in environment.scoped_join_relations()
        for a in r
        if environment.rowsets_of({a}) <= rowsets
    }
    return bool(keys) and keys <= kept


def _rowset_columns_fixed_here(gid: str, ctx: _InputPass) -> set[str]:
    """The shown rowset columns a group keyed across joined rowsets fixes by
    its grain: the select grain dropped them through a join key
    (`t.tree_id -> t.tag = r.tag`), so FINAL reads them here. Read off their
    own rowset, they pair on the rest of the grain alone and fan out (45002).
    One whose join mate is in the grain FINAL pairs on the mate (40350)."""
    fact = ctx.facts[gid]
    environment = ctx.demand.environment
    if fact.derivation not in GROUPING_DERIVATIONS:
        return set()
    if len(environment.rowsets_of(fact.grain)) >= 2:
        wanted = _shown_rowset_columns(gid, ctx)
    else:
        wanted = _final_keys_held_here(gid, ctx)
    paired = set(fact.grain).union(
        *(r for r in environment.scoped_join_relations() if r & fact.grain)
    )
    return (wanted - paired) & joined_fd_closure(environment, fact.grain)


def _shown_rowset_columns(gid: str, ctx: _InputPass) -> set[str]:
    environment = ctx.demand.environment
    return {
        a
        for a in (ctx.io.capability[gid] & ctx.mandatory_alias_addresses)
        - ctx.facts[gid].grain
        if (c := environment.concepts.get(a)) is not None
        and c.derivation == Derivation.ROWSET
        and not c.is_aggregate
    }


def _final_keys_held_here(gid: str, ctx: _InputPass) -> set[str]:
    """A group of the joined rows on one never-padded rowset's grain holds
    the other rowset's columns that grain fixes, NULL on the rows that rowset
    pads. Off their own rowset those rows hold none, so a sibling FINAL pairs
    on one (`sum(t.w0) by r.v1`) finds no partner for its NULL key (147230)."""
    environment = ctx.demand.environment
    grain_rowsets = environment.rowsets_of(ctx.facts[gid].grain)
    if len(ctx.populations.get(gid, frozenset())) < 2 or not _never_padded(
        grain_rowsets, environment
    ):
        return set()
    keys = set().union(
        *(
            ctx.facts[g].grain
            for g in ctx.group_graph.predecessors(FINAL_NODE_ID)
            if g != gid and g in ctx.facts
        )
    )
    return _shown_rowset_columns(gid, ctx) & keys


def _final_pin_anchors(ctx: _InputPass) -> frozenset[str]:
    """A pinned value is evaluated on the select's rows, keyed by its anchors
    (`grain_pin`): FINAL pairs it with the row stream on them, so every group
    feeding FINAL exposes the anchors it can."""
    return frozenset().union(
        *(
            ctx.pin_anchors.get(gid, frozenset())
            for gid in ctx.group_graph.predecessors(FINAL_NODE_ID)
        )
    )


def _filtered_by(gid: str, atoms: list[BoolExpr], ctx: _InputPass) -> bool:
    """Whether `gid` or a group upstream of it hosts one of `atoms`."""
    groups = {gid} | nx.ancestors(ctx.group_graph, gid)
    return any(
        atom in ctx.attrs[g].condition_atoms
        for g in groups
        if g in ctx.attrs
        for atom in atoms
    )


def _gate_args_filtered_here(gid: str, succ: str, ctx: _InputPass) -> set[str]:
    """The aggregate arguments of an atom `succ` hosts that `gid` reads past a
    host of the same atom, where an unfiltered sibling supplies them: past the
    host they are the kept groups' values, and an atom that holds on an absent
    group (`avg(x) by * is null`) reads a rejected one's padding as a pass. A
    null-rejecting atom reads the same either way
    (`SelectGrain.gate_past_host_exact_if_null_rejecting`)."""
    absent = [
        (atom, held)
        for atom in ctx.attrs[succ].condition_atoms
        if (held := args_holding_on_absent(atom))
    ]
    atoms = [atom for atom, _ in absent]
    if not atoms or not _filtered_by(gid, atoms, ctx):
        return set()
    args = {
        arg.address
        for atom, held in absent
        for arg in atom.row_arguments
        if arg.derivation == Derivation.AGGREGATE and arg.address in held
    } - ctx.facts[gid].primary
    return {
        addr
        for addr in args
        if any(
            addr in ctx.io.capability.get(sib, set())
            and not _filtered_by(sib, atoms, ctx)
            for sib in ctx.group_graph.predecessors(succ)
            if sib != gid
            and edge_kind(ctx.group_edges, sib, succ) != EdgeKind.EXISTENCE
        )
    }


def _group_inputs(gid: str, ctx: _InputPass) -> None:
    """One step of the reverse topological pass: what `gid` reads from its
    parents, given what its consumers read from it."""
    if gid == FINAL_NODE_ID:
        return
    fact = ctx.facts[gid]
    outs = _group_outputs(gid, fact, ctx)
    ctx.io.outputs[gid] = outs
    ctx.io.inputs[gid] = _group_reads(gid, fact, outs, ctx)


def _group_outputs(gid: str, fact: GroupFacts, ctx: _InputPass) -> set[str]:
    """What `gid` exposes, given what each of its consumers reads from it."""
    attrs = ctx.attrs
    cap_gid = ctx.io.capability[gid]
    outs: set[str] = ctx.existence_demand.get(gid, set()) & cap_gid
    outs |= _hosted_condition_outputs(
        attrs[gid].condition_atoms, fact.derivation, cap_gid
    )
    for succ in ctx.group_graph.successors(gid):
        if succ == FINAL_NODE_ID:
            _final_outputs(gid, succ, fact, outs, ctx)
            continue
        if edge_kind(ctx.group_edges, gid, succ) == EdgeKind.EXISTENCE:
            continue
        _consumer_outputs(gid, succ, fact, outs, ctx)
    if fact.derivation in GROUPING_DERIVATIONS:
        outs |= fact.grain & cap_gid
        _grain_axis_mate_outputs(fact, cap_gid, outs, ctx.demand)
    return outs


def _final_outputs(
    gid: str, succ: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """Grow `outs` with what FINAL reads off `gid`."""
    attrs = ctx.attrs
    facts = ctx.facts
    environment = ctx.demand.environment
    region_join_keys = ctx.region_join_keys
    is_grouping = fact.derivation in GROUPING_DERIVATIONS
    cap_gid = ctx.io.capability[gid]
    mand = _offered_to_final(cap_gid & ctx.mandatory_alias_addresses, fact, environment)
    mand |= _held_off_joined_rows(gid, ctx)
    mand |= _rowset_columns_fixed_here(gid, ctx)
    for desc in nx.descendants(ctx.lineage_sub, gid):
        if facts[desc].derivation in GROUPING_DERIVATIONS:
            mand -= ctx.io.outputs[desc]
    if gid in ctx.solid:
        mand -= ctx.domain_carried.get(attrs[gid].label, set())
    outs |= mand
    final_args_here = _offered_to_final(
        cap_gid & ctx.final_condition_args, fact, environment
    )
    outs |= final_args_here
    outs |= cap_gid & region_join_keys
    outs |= cap_gid & _final_pin_anchors(ctx)
    # a row-level argument or a dimension peel beside a gate pairs on
    # the gate's grain (`rqty > 1 or sum(amount) by cust_id > 8`)
    if gid in ctx.domain_gids or (
        (final_args_here or attrs[gid].dim_keys) and not is_grouping
    ):
        outs |= cap_gid & ctx.final_gate_grains
    # a dim peel beside a region domain joins the region's rows
    # back on its keys (the fact's FK cluster is the bridge)
    # and a dim peel sending FINAL a value (a stored `min(height) by
    # city, species` a HAVING reads) pairs on the keys its rows are
    # identified by
    if attrs[gid].dim_keys and (region_join_keys or outs):
        outs |= cap_gid & attrs[gid].dim_keys
    # A FINAL-deferred presence-probe filter joins its producer
    # back on the probe's KEY (`ord_cust` ~ the anchor's key via
    # the scoped-join pseudonym); expose the key alongside the
    # probe or the side input degrades to a 1=1 cross join.
    for addr in final_args_here:
        if is_presence_probe(addr):
            outs |= ctx.demand.lineage_parents.get(addr, set()) & cap_gid
    _relation_member_outputs(gid, succ, fact, outs, ctx)
    if fact.grain:
        _sibling_grain_outputs(gid, succ, fact, outs, ctx)


def _relation_member_outputs(
    gid: str, succ: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """A relation carried on the concept graph's RELATION edges (an
    authored axis whose collapsed side is a first-class computed
    node) joins its sides at THIS merge: expose the group's own
    member whenever a FINAL sibling hosts one of its mates.
    Without the exposure neither side outputs the axis and the
    minimum-contributor cover drops the member's group entirely
    (`union join rank orders.oid order by orders.amt desc =
    customers.rnk` degrades to a 1=1 cross join)."""
    relation_edge_members = ctx.demand.relation_edge_members
    scoped_axis_mates = ctx.demand.scoped_axis_mates
    if not (relation_edge_members and scoped_axis_mates):
        return
    for member in sorted(fact.primary & relation_edge_members):
        member_mates = scoped_axis_mates.get(member, frozenset())
        if not member_mates:
            continue
        if any(
            member_mates & ctx.facts[sibling].primary
            for sibling in _siblings(ctx.group_graph, gid, succ)
        ):
            outs.add(member)


def _sibling_grain_outputs(
    gid: str, succ: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """Grow `outs` with the axes `gid` pairs on with its FINAL siblings."""
    for sibling in _siblings(ctx.group_graph, gid, succ):
        _cross_stream_outputs(gid, sibling, fact, outs, ctx)
        _coarser_row_step_outputs(gid, sibling, fact, outs, ctx)
        # Same-grain sibling: the grain IS the shared row
        # identity. A STRICTLY FINER sibling that can also
        # produce these components is the same story one level
        # down: this group is a dimension projection joining
        # back to the fact stream on its FD key (a rowset
        # body's `cid as s_cid` beside `sum(net)` grouped by
        # `csk, year`). Without the axis the merge cross-joins
        # every dimension row onto every fact row.
        sibling_fact = ctx.facts[sibling]
        if sibling_fact.grain == fact.grain or (
            fact.grain < sibling_fact.grain and fact.grain <= ctx.io.capability[sibling]
        ):
            outs |= fact.grain & ctx.io.capability[gid]
            break


def _cross_stream_outputs(
    gid: str, sibling: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """Two ROW STREAMS at incomparable grains related by
    FD, one solid and one reading a region domain: a
    scalar keyed on what it reads (`cost * amount` at
    (order, product), fed by the product domain) beside
    `state_qty` at item grain over the solid rows, item
    -> order and item -> product. Neither folds into the
    other (the fold would put the solid derivation on
    the padding, or the domain reader's rows on the
    solid stream), so the coarser exposes its grain and
    the finer the coarser's, or the two pair on the one
    requested key and every item fans out by its
    product's other orders. Two solid streams fold (a
    customer rename beside the line values);
    nested grains are the subset rule below; a grouping
    sibling pairs on its own grain, which it emits."""
    environment = ctx.demand.environment
    rollup_padded = ctx.demand.rollup_padded
    sibling_fact = ctx.facts[sibling]
    cap_gid = ctx.io.capability[gid]
    if not (
        (gid in ctx.solid) != (sibling in ctx.solid)
        and fact.derivation not in GROUPING_DERIVATIONS
        and sibling_fact.derivation not in GROUPING_DERIVATIONS
        and not fact.grain <= sibling_fact.grain
        and not sibling_fact.grain <= fact.grain
    ):
        return
    if fact.grain <= ctx.io.capability[sibling] and _grain_determines(
        environment, sibling_fact.grain, fact.grain
    ):
        outs |= (fact.grain - rollup_padded) & cap_gid
    if _grain_determines(environment, fact.grain, sibling_fact.grain):
        outs |= (sibling_fact.grain - rollup_padded) & cap_gid


def _coarser_row_step_outputs(
    gid: str, sibling: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """A row stream beside a coarser row step over groups,
    whose stored grain its own grain determines, pairs on
    that grain: it carries it (a per-tree value beside a flag by city and
    species, the trees holding both). A derived grain (a
    class off a CASE) is computed where it is read, and a
    sibling still on row-level rows is no lookup. A grouping
    sibling emits its grain and pairs through the rules
    above; so does one that can hold this stream's grain."""
    environment = ctx.demand.environment
    sibling_fact = ctx.facts[sibling]
    cap_gid = ctx.io.capability[gid]
    if (
        fact.derivation not in GROUPING_DERIVATIONS
        and sibling_fact.grain
        and sibling_fact.grain <= _stored_columns(environment)
        and sibling_fact.derivation not in GROUPING_DERIVATIONS
        and _rows_at_grain(ctx.group_graph, ctx.group_edges, ctx.facts, sibling)
        and not fact.grain & ctx.io.capability[sibling]
        and not sibling_fact.grain <= fact.grain
        and sibling_fact.grain <= cap_gid
        and _grain_determines(environment, fact.grain, sibling_fact.grain)
    ):
        outs |= sibling_fact.grain - ctx.demand.rollup_padded


def _consumer_outputs(
    gid: str, succ: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> None:
    """Grow `outs` with what the non-FINAL consumer `succ` reads off `gid`."""
    group_graph = ctx.group_graph
    group_edges = ctx.group_edges
    cap_gid = ctx.io.capability[gid]
    demanded = ctx.io.inputs.get(succ, set()) & cap_gid
    demanded -= _gate_args_filtered_here(gid, succ, ctx)
    if gid in ctx.solid:
        # only a domain feeding `succ` supplies it: another region's
        # domain (the customers beside a bucket-fed aggregate) does not
        for pred in group_graph.predecessors(succ):
            demanded -= ctx.domain_members.get(pred, set())
    if fact.derivation in GROUPING_DERIVATIONS:
        keep = fact.primary | fact.grain
        demanded -= _sibling_providable(gid, succ, ctx) - keep
    outs |= demanded
    # an aggregate of the joined rows the host reads back is not grouped by
    # a host key its grain lacks: a join key is the coalesced key there,
    # which splits a NULL group the padded rows share (208609)
    unpairable = _coalesced_keys_off_grain(gid, succ, fact, ctx)
    for sibling in row_parents(group_graph, group_edges, succ):
        if sibling != gid:
            outs |= (ctx.facts[sibling].grain & cap_gid) - unpairable
    # a dimension peel is read by its key: the reader pairs it with the
    # rows it decorates on that axis, whatever else it demands
    outs |= ctx.attrs[gid].anchor_keys & cap_gid


def _coalesced_keys_off_grain(
    gid: str, succ: str, fact: GroupFacts, ctx: _InputPass
) -> set[str]:
    if (
        succ != ctx.joined_rows
        or fact.derivation not in GROUPING_DERIVATIONS
        or len(ctx.populations.get(gid, frozenset())) < 2
    ):
        return set()
    environment = ctx.demand.environment
    held = joined_fd_closure(environment, fact.grain)
    return {a for r in environment.scoped_join_relations() if not r & held for a in r}


def _sibling_providable(gid: str, succ: str, ctx: _InputPass) -> set[str]:
    """What the row siblings of grouping `gid` under `succ` can supply."""
    # a set beside it feeds no rows: it supplies nothing
    sibling_providable: set[str] = set()
    for sib in row_parents(ctx.group_graph, ctx.group_edges, succ):
        if (
            sib != gid
            and ctx.facts[sib].derivation not in GROUPING_DERIVATIONS
            # the host beside a group of its own rows: a column that
            # group's grain fixes is read through it, not paired back
            # onto it from the host (35056)
            and not (sib == ctx.joined_rows and _groups_joined_rows(gid, ctx))
        ):
            sibling_providable |= ctx.io.capability.get(sib, set())
    return sibling_providable


def _grain_axis_mate_outputs(
    fact: GroupFacts, cap_gid: set[str], outs: set[str], demand: "Demand"
) -> None:
    """A grouping group whose grain component is a STATEMENT-scoped join
    axis it cannot produce still owns that axis through its OWN side's
    member of the relation (`subset join fut.period + 53 = agg.period`
    canonicalizes the axis to `agg.period`, but the fut side's column IS
    the derived key). Advertise the member it can produce, or the group
    renders as a grainless global aggregate the FINAL merge can only
    cross-join. A global-merge pseudonym twin licenses the same
    substitution (an unbound `merge` key whose only physical column is
    its rowset rename)."""
    for missing in fact.grain - cap_gid:
        mates = set(demand.scoped_axis_mates.get(missing, frozenset()))
        mates |= demand.pseudonym_mates.get(missing, frozenset())
        for mate in sorted(mates):
            if mate in cap_gid:
                outs.add(mate)
                break


def _group_reads(
    gid: str, fact: GroupFacts, outs: set[str], ctx: _InputPass
) -> set[str]:
    """What `gid` reads from its parents to compute `outs` and its atoms."""
    demand = ctx.demand
    attrs = ctx.attrs
    lineage_parents = demand.lineage_parents
    is_grouping = fact.derivation in GROUPING_DERIVATIONS
    # A primary member a hosted atom references is computed here for the
    # WHERE even when nothing downstream demands it (`where all_amt > 0`
    # over a union that selects only `all_k`), so it demands its inputs of
    # the parents exactly like an output does.
    hosted_primary = {
        arg.address
        for atom in attrs[gid].condition_atoms
        for arg in atom.row_arguments
        if arg.address in fact.primary
    }
    computed = outs | hosted_primary
    ins = _leaf_inputs(computed & fact.primary, fact.primary, lineage_parents)
    if is_grouping:
        # a component of the rows the aggregate reads (a coarser aggregate's
        # partial at `city, form`) is their identity, not a value to read at
        # its own source grain
        for leaf in ins - fact.grain - attrs[gid].aggregate_input_grain:
            ins |= demand.source_grain.get(leaf, frozenset()) - fact.primary
    for concept_addr in computed - fact.primary:
        parent_addrs = lineage_parents.get(concept_addr, set())
        # a presence probe reads its member's own side, never the coalesced
        # key a grain holds (`Rowsets.presence_probe_reads_own_side`)
        if (
            is_grouping
            and parent_addrs
            and parent_addrs <= fact.grain
            and not is_presence_probe(concept_addr)
        ):
            ins |= parent_addrs
        else:
            ins.add(concept_addr)
    for atom in attrs[gid].condition_atoms:
        for arg in atom.row_arguments:
            if arg.address not in fact.primary:
                ins.add(arg.address)
    return ins


def _all_primary_members(attrs: dict[str, GroupAttrs]) -> set[str]:
    return {
        member
        for gid, a in attrs.items()
        if gid != FINAL_NODE_ID
        for member in a.primary_members
    }


def _mandatory_alias_addresses(
    demand: Demand, all_primary_members: set[str]
) -> set[str]:
    """A struct field demanded as the canonical key (`local.a`) is produced
    under its derivable pseudonym (`unnest_array.a`); the FINAL demand
    intersect must match those aliases so the producing group keeps the field
    as an output. Gate strictly on the canonical key having NO group of its
    own, i.e. it is only reachable through the pseudonym. A plain alias
    (`channel_out <- channel_label`) IS a group primary, so it keeps its own
    projection and must not be matched against its alias's group."""
    mandatory_alias_addresses = set(demand.output_addresses)
    for c in demand.mandatory_list:
        if c.address not in all_primary_members:
            mandatory_alias_addresses.update(c.pseudonyms)
    return mandatory_alias_addresses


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


def _pin_anchors(
    buckets: dict[str, GroupBucket], concept_attrs: dict[str, ConceptAttrs]
) -> dict[str, frozenset[str]]:
    return {
        gid: frozenset().union(
            *(
                concept_attrs[nid].grain_pin_anchors
                for nid in bucket.primary_node_ids
                if nid in concept_attrs
            )
        )
        for gid, bucket in buckets.items()
    }


@dataclass(frozen=True)
class _RegionDomains:
    gids: set[str]
    readers: set[str]
    solid: set[str]
    members: dict[str, set[str]]
    carried: dict[str, set[str]]


def _region_domains(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    region_join_keys: frozenset[str],
) -> _RegionDomains:
    # what a region domain carries: a solid ROOT beside it does not emit those
    # to a consumer that reads the domain (FINAL, an aggregate over the
    # region), or the scan joins the dimension for a column it never uses
    domain_gids = {gid for gid, a in attrs.items() if a.extent_spans}
    # a group that reads no domain holds the solid rows only
    domain_readers = domain_gids.union(
        *(nx.descendants(group_graph, d) for d in domain_gids)
    )
    solid = {g for g in attrs if domain_gids and g not in domain_readers}
    domain_members = {
        gid: {m for m in attrs[gid].primary_members if m not in region_join_keys}
        for gid in domain_gids
    }
    domain_carried: dict[str, set[str]] = {}
    for gid, members in domain_members.items():
        domain_carried.setdefault(attrs[gid].label, set()).update(members)
    return _RegionDomains(
        gids=domain_gids,
        readers=domain_readers,
        solid=solid,
        members=domain_members,
        carried=domain_carried,
    )


@dataclass(frozen=True)
class _CapabilityPass:
    """What the forward pass reads to state which columns each group can
    preserve (`io.capability`)."""

    demand: Demand
    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    facts: dict[str, GroupFacts]
    io: GroupIOPlan
    pin_anchors: dict[str, frozenset[str]]
    domain_readers: set[str]
    region_join_keys: frozenset[str]
    # Non-ROWSET members of authored statement relations that NO group hosts:
    # the axis vocabulary a fresh scan may advertise (`_root_capability`).
    scan_advertisable_members: list[str]


def _forward_capability(topo: list[str], cp: _CapabilityPass) -> None:
    for gid in topo:
        if gid == FINAL_NODE_ID:
            continue
        cp.io.capability[gid] = _group_capability(gid, cp)


def _group_capability(gid: str, cp: _CapabilityPass) -> set[str]:
    fact = cp.facts[gid]
    if fact.derivation == Derivation.ROOT:
        return _root_capability(gid, fact, cp)
    # a recursive walk emits its own value and the edge it walks, nothing
    # it could pass through (`gen_recursive`)
    if fact.derivation == Derivation.RECURSIVE:
        lineage_parents = cp.demand.lineage_parents
        return set(fact.primary).union(
            *(lineage_parents.get(addr, set()) for addr in fact.primary)
        )
    return _preserved_capability(gid, fact, cp)


def _root_capability(gid: str, fact: GroupFacts, cp: _CapabilityPass) -> set[str]:
    environment = cp.demand.environment
    source_grain_of = cp.demand.source_grain
    cap: set[str] = set(fact.primary)
    for addr in list(cap):
        cap.update(source_grain_of.get(addr, frozenset()))
    # A fresh scan can re-source an authored scoped-join axis member
    # its columns FD-determine (`billing_customer.sk` determines the
    # unique `billing_customer.id` a `subset join cust.cid = ...id`
    # names). Advertise it so the demand rules can elect the axis for
    # the merge; without it the address intersection fails and the
    # FINAL merge loses the authored join key. Rowset handles are
    # excluded: a scan that absorbs one would drop the rowset's
    # internal filter.
    for member in cp.scan_advertisable_members:
        if member not in cap and strict_fd_determines(environment, cap, member):
            cap.add(member)
    # a dim peel's keys identify its rows, the axis it joins back on;
    # a region's span rides the scan as the axis the region's rows do
    cap |= cp.attrs[gid].dim_keys
    cap |= set(cp.attrs[gid].carried_spans)
    return cap


def _grain_mates(fact: GroupFacts, demand: Demand) -> set[str]:
    """A grouping group's grain component that is a STATEMENT-scoped join axis
    is equally expressed by any other member of that relation; the members
    ARE the same value, each rendered on its own side. So a mate a parent
    supplies is preservable even though it isn't the group's own grain key.
    A global-merge pseudonym twin is the same story without a statement
    relation: `merge stages.stage into step` makes the two one value, so a
    group at grain {step} preserves a parent-supplied `stages.stage`."""
    grain_mates: set[str] = set()
    if fact.derivation in GROUPING_DERIVATIONS:
        for component in fact.grain:
            grain_mates |= demand.scoped_axis_mates.get(component, frozenset())
            grain_mates |= demand.pseudonym_mates.get(component, frozenset())
    return grain_mates


def _preserved_capability(gid: str, fact: GroupFacts, cp: _CapabilityPass) -> set[str]:
    demand = cp.demand
    environment = demand.environment
    cap: set[str] = set(fact.primary)
    grain_mates = _grain_mates(fact, demand)
    # a region's span riding HIDDEN on a solid fact scan (one of a ROOT's
    # `carried_spans`, `region_join_keys`) has no concept attributes of
    # its own, so the FD rule below cannot see that the fact binds it at
    # its grain; a pointwise child of that scan carries it, as the axis
    # every FINAL feeder pairs the region's rows on
    pointwise = fact.derivation not in GROUPING_DERIVATIONS
    for pgid in cp.group_graph.predecessors(gid):
        # a set feeds no rows: nothing is preserved through it
        if (
            pgid == FINAL_NODE_ID
            or edge_kind(cp.group_edges, pgid, gid) == EdgeKind.EXISTENCE
        ):
            continue
        hidden_spans = (
            set(cp.attrs[pgid].carried_spans)
            if pointwise and cp.facts[pgid].derivation == Derivation.ROOT
            else frozenset()
        )
        for addr in cp.io.capability.get(pgid, set()):
            if _solid_aggregate_over_region_group(
                gid, pgid, addr, fact, cp.domain_readers, environment
            ):
                continue
            if (
                addr in grain_mates
                or addr in hidden_spans
                # a pinned value is evaluated on its anchors' rows
                or addr in cp.pin_anchors.get(gid, frozenset())
                or fact.behavior.can_preserve(
                    demand.concept_graph,
                    demand.concept_edges,
                    demand.concept_attrs,
                    fact.native_grain,
                    addr,
                )
                or _model_fd_preserves(
                    fact,
                    addr,
                    demand.concept_attrs,
                    cp.region_join_keys,
                    environment,
                )
            ):
                cap.add(addr)
    return cap


def _final_condition_args(
    attrs: dict[str, GroupAttrs], mandatory_addresses: frozenset[str]
) -> set[str]:
    final_condition_args: set[str] = set()
    for atom in attrs[FINAL_NODE_ID].condition_atoms:
        final_condition_args |= {a.address for a in atom.row_arguments}
    final_condition_args -= mandatory_addresses
    return final_condition_args


def _final_gate_grains(
    group_graph: nx.DiGraph,
    facts: dict[str, GroupFacts],
    final_condition_args: set[str],
) -> frozenset[str]:
    """The grains of the aggregates a FINAL atom reads: a region domain pairs
    with them there on what it carries (`count(order_id) by city`)."""
    return frozenset().union(
        *(
            facts[p].grain
            for p in group_graph.predecessors(FINAL_NODE_ID)
            if facts[p].derivation in GROUPING_DERIVATIONS
            and facts[p].primary & final_condition_args
        )
    )


def _primary_to_gid(facts: dict[str, GroupFacts]) -> dict[str, str]:
    primary_to_gid: dict[str, str] = {}
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID:
            continue
        for addr in fact.primary:
            primary_to_gid.setdefault(addr, gid)
    return primary_to_gid


def _existence_demand(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    facts: dict[str, GroupFacts],
) -> dict[str, set[str]]:
    """What each group must expose for an existence check another group's
    condition (or an EXISTENCE edge) reads off it."""
    primary_to_gid = _primary_to_gid(facts)
    existence_demand: dict[str, set[str]] = {gid: set() for gid in group_graph.nodes}
    for gid in group_graph.nodes:
        if gid == FINAL_NODE_ID:
            continue
        for atom in attrs[gid].condition_atoms:
            for arg_group in atom.existence_arguments or ():
                for arg in arg_group:
                    source_gid = primary_to_gid.get(arg.address)
                    if source_gid is None or source_gid == gid:
                        continue
                    existence_demand[source_gid].add(arg.address)
    for src_gid, _ in edges_of_kind(group_edges, EdgeKind.EXISTENCE):
        existence_demand[src_gid].update(attrs[src_gid].primary_members)
    return existence_demand


def _concept_sets(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    demand: Demand,
    stated: ConceptSets | None = None,
) -> ConceptSets:
    """Per-group input/output concept sets.

    The pass has three explicit pieces:
    - stable graph facts (`GroupFacts`): primary members, grain, behavior
    - forward capability: which columns each group can preserve
    - reverse demand: which outputs/inputs each group must expose

    `stated` is the statement a previous pass made, read where a group's
    columns are asked for (the FINAL spine)."""
    stated = stated or ConceptSets()
    mandatory_addresses = demand.output_addresses
    all_primary_members = _all_primary_members(attrs)
    mandatory_alias_addresses = _mandatory_alias_addresses(demand, all_primary_members)
    facts, region_join_keys = _stated_facts(
        group_graph, group_edges, attrs, buckets, demand, stated
    )
    topo = _topological_dependency_order(group_graph, group_edges)
    if topo is None:
        return ConceptSets()
    pin_anchors = _pin_anchors(buckets, demand.concept_attrs)
    io = GroupIOPlan.for_groups(group_graph)
    domains = _region_domains(group_graph, attrs, region_join_keys)
    # A member some group already carries as a primary needs no re-sourcing,
    # and advertising it there only widens the scan and the merge keys with
    # equalities the fact grain already determines.
    scan_advertisable_members = [
        m for m in demand.scan_relation_members if m not in all_primary_members
    ]
    _forward_capability(
        topo,
        _CapabilityPass(
            demand=demand,
            group_graph=group_graph,
            group_edges=group_edges,
            attrs=attrs,
            facts=facts,
            io=io,
            pin_anchors=pin_anchors,
            domain_readers=domains.readers,
            region_join_keys=region_join_keys,
            scan_advertisable_members=scan_advertisable_members,
        ),
    )

    lineage_sub = lineage_subgraph(group_graph, group_edges)
    final_condition_args = _final_condition_args(attrs, mandatory_addresses)
    io.outputs[FINAL_NODE_ID] = set(mandatory_addresses)
    io.inputs[FINAL_NODE_ID] = set(mandatory_addresses) | final_condition_args
    ctx = _InputPass(
        demand=demand,
        attrs=attrs,
        domain_carried=domains.carried,
        domain_gids=domains.gids,
        domain_members=domains.members,
        existence_demand=_existence_demand(group_graph, group_edges, attrs, facts),
        facts=facts,
        final_condition_args=final_condition_args,
        final_gate_grains=_final_gate_grains(group_graph, facts, final_condition_args),
        group_edges=group_edges,
        group_graph=group_graph,
        io=io,
        lineage_sub=lineage_sub,
        mandatory_alias_addresses=mandatory_alias_addresses,
        region_join_keys=region_join_keys,
        solid=domains.solid,
        pin_anchors=pin_anchors,
        joined_rows=joined_rows_group(attrs),
        populations={gid: b.populations for gid, b in buckets.items()},
    )
    for gid in reversed(topo):
        _group_inputs(gid, ctx)

    groups = [gid for gid in group_graph.nodes if gid != FINAL_NODE_ID]
    return ConceptSets(
        outputs={gid: frozenset(io.outputs[gid]) for gid in groups},
        inputs={gid: frozenset(io.inputs[gid]) for gid in groups},
        pin_anchors=pin_anchors,
    )


def _model_fd_preserves(
    fact: GroupFacts,
    address: str,
    concept_attrs: dict[str, ConceptAttrs],
    region_join_keys: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """The model's FD, the one the join plan pairs on, carries what the
    concept-graph FD cannot see: a hop through a key the statement never names
    (`customer -> address -> state`, `item -> order`).

    A grouped stream carries anything its grain determines but a region's
    span: grouping by one makes the stream a reader of the region's rows. A
    pointwise stream carries only what has no concept node, or a span every
    fact binding it names among its keys (orders and returns both
    `~customer_id`): the stream's own fact determines it."""
    if not fact.native_grain:
        return False
    if fact.derivation in GROUPING_DERIVATIONS:
        # a grouped stream's NULL group is every row a join padded
        return address not in region_join_keys and address in joined_fd_closure(
            environment, fact.native_grain
        )
    if address in concept_attrs and address not in region_join_keys:
        return False
    return strict_fd_determines(environment, fact.native_grain, address)
