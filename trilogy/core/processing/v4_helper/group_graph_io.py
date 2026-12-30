"""A group's inputs and outputs: the concepts each group reads and publishes."""

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.condition_implication import _pinned_values
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    joined_fd_closure,
    reads_select_grain,
    strict_fd_closure,
)
from trilogy.core.processing.condition_absence import args_holding_on_absent
from trilogy.core.processing.node_generators.presence_probe import is_presence_probe

from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS, EdgeKind
from .edges import EdgeMap, edge_kind, lineage_predecessors
from .group_graph_base import Demand, _grain_determines, _scan_columns, row_parents
from .group_graph_set_records import GroupFacts, _InputPass, _leaf_inputs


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


def _held_for_the_gate(gid: str, fact: GroupFacts, ctx: _InputPass) -> set[str]:
    """Columns the WHERE `gid` applies put on the rows it groups, one value to
    each group: read back off a scan, each costs a join
    (`tree_form` beside a count by `species` under `sum(x) by tree_form = 2`)."""
    if fact.derivation not in GROUPING_DERIVATIONS or not fact.grain:
        return set()
    gate = {
        address
        for atom in ctx.attrs[gid].condition_atoms
        for arg in atom.row_arguments
        for address in (arg.address, *arg.grain.components)
    }
    return gate & strict_fd_closure(ctx.demand.environment, fact.grain)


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
    if gid in ctx.domain_gids:
        # what its rows are identified by, whoever reads them
        outs |= attrs[gid].extent_spans & cap_gid
    if fact.derivation in GROUPING_DERIVATIONS:
        outs |= fact.grain & cap_gid
        _grain_axis_mate_outputs(fact, cap_gid, outs, ctx.demand)
    if outs <= {ALL_ROWS_ADDRESS}:
        # a gate read for its row alone shows what it tests: a literal has none
        outs |= {
            arg.address
            for atom in attrs[gid].condition_atoms
            for arg in atom.row_arguments
        } & cap_gid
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
    mand |= _held_for_the_gate(gid, fact, ctx) & cap_gid & ctx.mandatory_alias_addresses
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
        if _pairs_on_coarser_grain(gid, sibling, fact, ctx):
            outs |= sibling_fact.grain
            continue
        if sibling_fact.grain == fact.grain or (
            fact.grain < sibling_fact.grain and fact.grain <= ctx.io.capability[sibling]
        ):
            outs |= fact.grain & ctx.io.capability[gid]
            break


def _feeds_a_set(gid: str, ctx: _InputPass) -> bool:
    """A value a membership's set is built from (`tag in (tag ? sum(x) by
    city > 1)`): it is joined below the set, not beside the select's groups."""
    return any(
        edge_kind(ctx.group_edges, step, reader) == EdgeKind.EXISTENCE
        for step in ctx.group_graph.successors(gid)
        for reader in ctx.group_graph.successors(step)
    )


def _pairs_on_coarser_grain(
    gid: str, sibling: str, fact: GroupFacts, ctx: _InputPass
) -> bool:
    """A grouping pairs with a coarser one through that one's keys
    (`count(tree_id)` by `tree_id` beside `count(tag) by city`), which the
    rows both group already hold."""
    coarser = ctx.facts[sibling]
    rows, sibling_rows = (
        set(row_parents(ctx.group_graph, ctx.group_edges, g)) for g in (gid, sibling)
    )
    return (
        rows == sibling_rows
        and fact.derivation in GROUPING_DERIVATIONS
        and coarser.derivation in GROUPING_DERIVATIONS
        and bool(coarser.grain)
        and not coarser.grain <= fact.grain
        and coarser.grain <= ctx.io.capability[gid]
        and not _feeds_a_set(gid, ctx)
        and not _feeds_a_set(sibling, ctx)
    )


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
            demanded -= (
                ctx.domain_members.get(pred, set())
                - ctx.attrs[succ].solid_region_columns
            )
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
