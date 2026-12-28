"""FINAL over one contributor: the sole contributor's projection, grain and
filters."""

from collections.abc import Callable, Sequence

from trilogy.core import graph as nx
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure
from trilogy.core.processing.nodes import (
    GroupNode,
    SelectNode,
    StrategyNode,
    WindowNode,
)
from trilogy.utility import unique

from .condition_injection import condition_row_args
from .constants import AGGREGATING_DERIVATIONS, FINAL_NODE_ID, GROUPING_DERIVATIONS
from .final_assembly_records import _filter_arg_producers, _final_dedup, _FinalFacts
from .final_cover import output_covers
from .final_parts import (
    _bridged_carryable,
    _clear_groupmate_completed_partials,
    _dedup_to_mandatory,
    _group_to_grain_if_required,
)
from .grain_contract import _filtered_rows
from .join_plan_held import carries
from .models import FinalAssemblyContract, GroupAttrs, pairing_keys
from .placement_base import accumulated_atoms_above
from .planned_key_sides import _group_region_reads
from .planned_key_widening import _widen_scan_chain
from .strategy_common import (
    _aggregate_input_keep,
    _aggregate_scalar_inputs,
    _atoms_at,
    _concepts_at,
    _FinalCover,
    _gate_grain_keys,
    _output_addresses,
)


def _pass_window_columns(node: StrategyNode, provided: list[BuildConcept]) -> None:
    """A window keeps its input's rows, so a column it owes FINAL that its
    input holds (`r.tag` beside `rank r.tag` under `union join r.tag = t.tag`)
    is a real output, not a bridge: a FINAL-deferred WHERE wraps the window in
    a merge that reads the column off the window's CTE."""
    if not isinstance(node, WindowNode):
        return
    held = {c.address for p in node.parents for c in p.output_concepts}
    out = {c.address for c in node.output_concepts}
    passed = [c for c in provided if c.address not in out and c.address in held]
    if passed:
        node.set_output_concepts(unique(node.output_concepts + passed, "address"))


def _bridge_pseudonyms(node: StrategyNode, provided: list[BuildConcept]) -> None:
    """Add the merge-canonical concepts as hidden bridge outputs on a sole FINAL
    contributor so the CTE layer can map every requested alias of a merged key
    onto the column it computes.

    A single contributor computes a merged key under one alias (`unnest_array.a`,
    an `unnest`/struct field carrying the attr-access lineage) but the user may
    write a *different* alias of the same key (`local.a`, the merge origin of the
    written `wrapper.a`). Sibling aliases don't list each other as pseudonyms
    (each only knows the canonical origin), so the CTE-layer pseudonym match
    can't bridge the written `wrapper.a` to the output `unnest_array.a` and the
    column drops from the SELECT. `per_group` resolved each output to the
    canonical concept, which carries the full equivalence class; expose it as a
    *hidden* output (it has no lineage of its own, so it renders via its
    canonical sibling): the user-facing alias resolves through it, while hiding
    keeps it out of the grain/GROUP BY/projection. A no-op when an output already
    names the canonical (the user wrote the produced alias directly), so the
    direct-match cases (`unnest_array.a` selected as itself) are untouched."""
    out_addrs = {o.address for o in node.output_concepts}
    bridges: list[BuildConcept] = []
    for m in provided:
        if m.address in out_addrs:
            continue
        if any(output_covers(o, m) for o in node.output_concepts):
            bridges.append(m)
    if not bridges:
        return
    node.set_output_concepts(
        unique(node.output_concepts + bridges, "address"),
        rebuild=False,
        change_visibility=False,
    )
    node.hidden_concepts = set(node.hidden_concepts or set()) | {
        m.address for m in bridges
    }
    node.rebuild_cache()


def _widen_to_gate_keys(
    node: StrategyNode, keys: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    return frozenset(
        concept.address
        for concept in _concepts_at(environment, keys)
        if _widen_scan_chain(node, concept, environment=environment)
    )


def _hide_final_only_grain_keys(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    node: StrategyNode,
    mandatory_addresses: set[str],
) -> None:
    output_addrs = {o.address for o in node.output_concepts}
    grain_addrs = set(attrs[gid].grain_components)
    for anc in nx.ancestors(group_graph, gid):
        if anc != FINAL_NODE_ID and attrs[anc].derivation in GROUPING_DERIVATIONS:
            grain_addrs |= set(attrs[anc].grain_components)
    hide = (grain_addrs & output_addrs) - mandatory_addresses
    if not hide:
        return
    existing = set(node.hidden_concepts or set())
    node.hidden_concepts = existing | hide
    node.rebuild_cache()


def _group_applies_conditions(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    where: BuildWhereClause,
    environment: BuildEnvironment | None = None,
) -> bool:
    """Whether the atoms placed at `gid`, or above it and still holding on its
    rows, imply `where`.

    A FINAL-deferred atom can be double-placed at a lower host (the aggregate
    group's pre-filter wrapper). Re-applying it on a sole contributor is at
    best redundant; for a ROLLUP contributor it is destructive: the feeder
    re-join pairs on grouping keys the ROLLUP NULLs at subtotal rows, so the
    subtotal/total rows drop."""
    held = where_of(
        _atoms_at(attrs, gid)
        + accumulated_atoms_above(group_graph, attrs, gid)
        + _atoms_of_groups_aggregated(group_graph, attrs, gid, environment)
    )
    return held is not None and condition_implies(held.conditional, where.conditional)


def _atoms_of_groups_aggregated(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment | None,
) -> list[BoolExpr]:
    """The atoms of a grouping ancestor `gid` re-aggregates: when every input
    `gid` reads is that ancestor's output or a function of its grain, `gid`
    holds only the groups the atom kept (`sum(sum(x) by city, species) by
    tree_form` under a WHERE placed on the `(city, species)` group). A row
    value it read beside them would re-admit the rows the atom rejected, as
    would another rowset's column, reached through a join key: its rows were
    joined past the atom (`rank t.w0 over r.v0` under `union join`)."""
    group = attrs[gid]
    if environment is None or group.derivation not in GROUPING_DERIVATIONS:
        return []
    atoms: list[BoolExpr] = []
    for anc in group_graph.predecessors(gid):
        a = attrs.get(anc)
        if a is None or a.derivation not in GROUPING_DERIVATIONS:
            continue
        reach = set(a.output_concepts) | strict_fd_closure(
            environment, a.grain_components
        )
        if set(group.input_concepts) <= reach and environment.rowsets_of(
            group.input_concepts
        ) <= environment.rowsets_of(a.output_concepts):
            atoms.extend(x for x in a.condition_atoms if x not in atoms)
    return atoms


def _aggregate_input_rows(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The columns the rows aggregate `gid` reads hold: what its input groups
    carry, less what its scalar input projection hides (the arguments of a
    CASE it computes inline)."""
    a = attrs[gid]
    held = frozenset().union(
        *(
            carries(attrs[p], frozenset(), frozenset(), environment)
            for p in group_graph.predecessors(gid)
        )
    )
    outputs = _concepts_at(environment, a.output_concepts)
    primary = set(a.primary_members)
    scalar = _aggregate_scalar_inputs(
        outputs, primary, frozenset(), frozenset(), environment
    )
    if not scalar:
        return held
    return held & _aggregate_input_keep(outputs, primary, scalar)


def _row_condition_before_aggregate(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    where: BuildWhereClause,
    environment: BuildEnvironment,
) -> bool:
    """Whether a sole aggregate contributor's input rows hold every row arg of
    the FINAL WHERE, so it applies before the aggregate."""
    if attrs[gid].derivation not in AGGREGATING_DERIVATIONS:
        return False
    held = _aggregate_input_rows(group_graph, attrs, gid, environment)
    return bool(held) and all(arg.address in held for arg in condition_row_args(where))


def _push_row_condition_before_group(
    node: StrategyNode,
    where: BuildWhereClause,
    environment: BuildEnvironment,
) -> bool:
    """Filter the input rows of the aggregate `node` builds, when they carry
    every row arg of `where`; a gate fed beside the rows (`count(x) by * > 1`
    over a nested aggregate) is left to the FINAL WHERE."""
    current = node
    while isinstance(current, SelectNode) and len(current.parents) == 1:
        current = current.parents[0]
    if not isinstance(current, GroupNode) or not current.parents:
        raise ValueError(
            f"[v4] planned to apply {where.conditional} before an aggregate, "
            f"but the contributor built {type(current).__name__}. This is a "
            "planner bug."
        )
    held = _output_addresses(current.parents)
    if any(arg.address not in held for arg in condition_row_args(where)):
        return False
    current.parents = [_filtered_rows(list(current.parents), where, environment)]
    current.rebuild_cache()
    return True


def _sole_conditions_applied(
    gid: str,
    sole_node: StrategyNode,
    final_conditions: BuildWhereClause | None,
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> bool:
    """Whether the sole contributor already applies the WHERE deferred onto
    FINAL, pushing a population-scope row condition before its aggregate."""
    if final_conditions is None:
        return False
    if _group_applies_conditions(
        group_graph, attrs, gid, final_conditions, environment
    ):
        return True
    # A row condition available on the contributor's input is
    # population-scope. Apply it there before aggregation rather than
    # materializing the same input as a filter-only sibling. This also
    # preserves ROLLUP subtotal rows whose grouping keys become NULL.
    if not final_conditions.existence_arguments and _row_condition_before_aggregate(
        group_graph, attrs, gid, final_conditions, environment
    ):
        return _push_row_condition_before_group(
            sole_node, final_conditions, environment
        )
    return False


def _gate_pairs_sole(
    gid: str,
    sole_node: StrategyNode,
    sole_avail: frozenset[str],
    filter_only_addrs: set[str],
    mandatory_addresses: set[str],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> bool:
    """Whether a WHERE gate's producer pairs with the sole contributor on a key
    of its grain the output drops, widening the contributor to the gate keys it can carry.
    """
    # a gate's producer pairs on its grain, which the dedup would strip
    missing = _concepts_at(environment, filter_only_addrs - sole_avail)
    gate_keys = _gate_grain_keys(missing)
    # a gate pairs on its whole grain: one key short, it keeps the rows
    # it rejected on another (`SelectGrain.gate_paired_short_of_its_grain`)
    # the all-rows marker of a `by *` gate is no key to carry
    asked = _bridged_carryable(
        group_graph, attrs, gid, pairing_keys(gate_keys - sole_avail), environment
    )
    _widen_to_gate_keys(sole_node, asked, environment)
    return bool(gate_keys & (sole_avail | asked) - mandatory_addresses)


def _feeders_pair_sole(
    gid: str,
    sole_node: StrategyNode,
    filter_only_addrs: set[str],
    mandatory_addresses: set[str],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    cover: "_FinalCover",
    environment: BuildEnvironment,
    arg_candidates: Sequence[str],
) -> bool:
    """Whether a FINAL-deferred condition's feeder pairs with the sole
    contributor on a column its dedup to the output grain would strip.

    A feeder joining a region holder on its span (`select name where status
    is null`: the condition scan carries `customer_id`, the domain hides it),
    or on a column the holder carries beside its outputs (`count(order_id)
    by city`), which the dedup to `name` would strip. A feeder pairs on what
    its rows hold or can be widened to."""
    sole_avail = cover.holds(gid)
    gate_paired = _gate_pairs_sole(
        gid,
        sole_node,
        sole_avail,
        filter_only_addrs,
        mandatory_addresses,
        group_graph,
        attrs,
        environment,
    )
    feeder_outs = [
        carries(attrs[feeder], frozenset(), frozenset(), environment)
        for feeder in _filter_arg_producers(
            group_graph, attrs, arg_candidates, filter_only_addrs - sole_avail
        ).values()
    ]
    scoped_addrs = environment.all_scoped_join_group_members()
    relation_paired = any(outs & scoped_addrs for outs in feeder_outs)
    spans = _group_region_reads(group_graph, attrs, gid)
    region_paired = bool(spans) and any(
        outs & (spans | sole_avail) - mandatory_addresses for outs in feeder_outs
    )
    return relation_paired or region_paired or gate_paired


def _feeder_joined_sole(
    gid: str,
    sole_node: StrategyNode,
    outputs: list[BuildConcept],
    apply_final_conditions: Callable[[StrategyNode, str, frozenset[str]], StrategyNode],
    cover: "_FinalCover",
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    environment: BuildEnvironment,
) -> StrategyNode:
    """The raw contributor under the condition its feeder joins back on, then
    deduped to the output grain."""
    # A FINAL-deferred presence-probe filter joins its feeder back on the
    # probe's key group. The normal path hides non-mandatory grain keys and
    # dedups to the output grain FIRST, which strips the join key and
    # degrades the feeder join to 1=1; apply the condition over the raw
    # contributor (keys intact), then dedup the filtered rows. Same path
    # for a feeder that participates in a scoped relation with this
    # contributor (`where return_demos.r_ticket is not null` over a
    # `union join return_demos.demo_id = c_demo` selecting only c_name):
    # its join back rides the relation axis, which only the raw
    # contributor can still widen to.
    conditioned = apply_final_conditions(sole_node, gid, cover.holds(gid))
    # The feeder join reads the probe at ITS OWN row grain (the fact
    # side of the relation), fanning the contributor out; the merge's
    # claimed grain predates that join, so grain-satisfaction checks
    # wave the dedup through. Collapse explicitly to the requested
    # outputs after the filter.
    if conditioned is not sole_node and final_contract.deduplicate_to_grain:
        final_node: StrategyNode = _dedup_to_mandatory(
            conditioned, {c.address for c in mandatory_list}, environment
        )
    else:
        final_node = _group_to_grain_if_required(
            conditioned, mandatory_list, final_contract, environment
        )
    _bridge_pseudonyms(final_node, outputs)
    return final_node


def _deduped_sole(
    gid: str,
    sole_node: StrategyNode,
    outputs: list[BuildConcept],
    applied: bool,
    apply_final_conditions: Callable[[StrategyNode, str, frozenset[str]], StrategyNode],
    cover: "_FinalCover",
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    filter_only_addrs: set[str],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> StrategyNode:
    """The contributor deduped to the output grain, then under the WHERE
    deferred onto FINAL unless it already applies it. A WHERE that reads a
    column the dedup drops (`fun > height`, or the key a gate joins on) comes
    first."""
    # The contributing group's outputs include grain keys it exposed
    # for sibling JOINs (see `_concept_sets`). At the user-
    # facing FINAL projection those keys aren't part of mandatory and
    # would otherwise leak into the SELECT. Mask them with
    # hidden_concepts; only valid at the FINAL layer, since hiding
    # them at an intermediate group blocks downstream consumers from
    # using them as JOIN keys (MergeNode validates non-hidden parent
    # outputs only).
    # A basic riding a window-over-aggregate (dimensions over a
    # ROLLUP-then-rank) passes the aggregate's grain keys through as
    # row-identity / partition columns. Those aren't this basic's declared
    # grain, so add every grouping ancestor's grain to the hide candidates;
    # otherwise the carried keys leak into the FINAL projection alongside
    # their mandatory rename.
    _hide_final_only_grain_keys(
        group_graph, attrs, gid, sole_node, {c.address for c in mandatory_list}
    )
    final_node, holds = sole_node, cover.holds(gid)
    read = filter_only_addrs | _gate_grain_keys(
        _concepts_at(environment, filter_only_addrs)
    )
    if applied or not holds & read - {c.address for c in mandatory_list}:
        final_node, holds = _final_dedup(
            sole_node, holds, mandatory_list, final_contract, environment
        )
    # The multi-contributor path projects `per_group` directly; the
    # single-contributor path returns the node's raw output, which can name a
    # merged key under a sibling alias the user didn't write. Bridge last, so
    # the hidden bridge concepts can't perturb the grain decision above.
    _bridge_pseudonyms(final_node, outputs)
    conditioned = (
        final_node if applied else apply_final_conditions(final_node, gid, holds)
    )
    if conditioned is final_node:
        return conditioned
    # Applying a FINAL-deferred condition can wrap the contributor in a node
    # that reads it at a finer grain than the output: a membership
    # (`cust_id in <set>`) filters a contributor that carries an extra grain
    # key (`channel`) only so the IN-set subselect can read it, so the
    # filtered rows still duplicate at the output grain. Re-dedup the
    # conditioned result (no-op when it already sits at the output grain).
    return _group_to_grain_if_required(
        conditioned, mandatory_list, final_contract, environment
    )


def _assemble_sole_contributor(
    gid: str, cover: "_FinalCover", facts: "_FinalFacts"
) -> StrategyNode:
    """FINAL when one group covers every output: that group's node, deduped
    to the output grain, under the WHERE deferred onto FINAL."""
    sole_node = facts.built[gid]
    _pass_window_columns(sole_node, cover.per_group[gid])
    # A sole contributor can CONTAIN the completion merge (the ratio BASIC
    # over `subset join a.wk = b.wk` pairs both boundaries internally), so
    # the subset-side key it carries is complete here even though the
    # multi-contributor clearing at the FINAL merge never runs.
    _clear_groupmate_completed_partials(sole_node, facts.environment)
    applied = _sole_conditions_applied(
        gid,
        sole_node,
        facts.conditions,
        facts.group_graph,
        facts.attrs,
        facts.environment,
    )
    feeders_pair = (
        facts.conditions is not None
        and not applied
        and _feeders_pair_sole(
            gid,
            sole_node,
            facts.filter_only_addrs,
            {c.address for c in facts.mandatory_list},
            facts.group_graph,
            facts.attrs,
            cover,
            facts.environment,
            facts.arg_candidates,
        )
    )
    if facts.probe_args or feeders_pair:
        return _feeder_joined_sole(
            gid,
            sole_node,
            cover.per_group[gid],
            facts.apply,
            cover,
            facts.mandatory_list,
            facts.contract,
            facts.environment,
        )
    return _deduped_sole(
        gid,
        sole_node,
        cover.per_group[gid],
        applied,
        facts.apply,
        cover,
        facts.mandatory_list,
        facts.contract,
        facts.filter_only_addrs,
        facts.group_graph,
        facts.attrs,
        facts.environment,
    )
