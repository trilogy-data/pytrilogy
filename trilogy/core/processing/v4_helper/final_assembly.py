"""Stage 4: the FINAL sink. A sole contributor is passed through under the
FINAL WHERE and dedup; several are merged by `final_merge`. Either way
the published node carries exactly the output contract."""

from collections.abc import (
    Callable,
    Collection,
    Sequence,
)
from dataclasses import dataclass
from functools import partial
from typing import Any

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    BuildWhereClause,
)
from trilogy.core.models.build_environment import BuildEnvironment, SpanScope
from trilogy.core.processing import plan_trace
from trilogy.core.processing.condition_utility import (
    args_holding_on_absent,
    condition_implies,
    where_of,
)
from trilogy.core.processing.functional_dependency import (
    strict_fd_closure,
)
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
)
from trilogy.core.processing.nodes import (
    GroupNode,
    SelectNode,
    StrategyNode,
    WindowNode,
)
from trilogy.utility import unique

from .condition_injection import (
    ConditionSources,
    condition_row_args,
    inject_condition_at_node,
)
from .constants import (
    AGGREGATING_DERIVATIONS,
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
)
from .edges import (
    EdgeMap,
    only_a_set,
)
from .existence_wiring import (
    _CleanFeederCache,
    _condition_existence_arg_groups,
    _existence_parents_for,
    _flatten_arg_groups,
    _wire_existence,
)
from .final_cover import output_covers
from .final_merge import (
    _merged_final,
)
from .final_parts import (
    _bridged_carryable,
    _carry_asked_keys,
    _clear_groupmate_completed_partials,
    _condition_join_plan,
    _dedup_to_mandatory,
    _filter_arg_parents,
    _final_dedup_targets,
    _FinalAssembly,
    _FinalExtras,
    _group_to_grain_if_required,
)
from .grain_contract import (
    _dedup_to_targets,
    _filter_built_columns,
    _filtered_rows,
)
from .group_parts import (
    RootRequest,
    _GroupBuild,
)
from .history import V4History
from .join_plan import elect_bridges, plan_final_join
from .join_plan_held import carries
from .join_plan_model import JoinPlan
from .models import (
    ExtentOwnership,
    FinalAssemblyContract,
    GroupAttrs,
    pairing_keys,
)
from .parent_folds import (
    _elide_single_parent_passthrough,
)
from .placement_base import accumulated_atoms_above
from .planned_keys import (
    _gates_alone,
    _group_region_reads,
    _planned_join,
    _planned_side,
    _widen_scan_chain,
    side_members,
)
from .projection import (
    literal_producible,
    parent_output_addresses,
    widen_projection,
)
from .strategy_common import (
    _aggregate_input_keep,
    _aggregate_scalar_inputs,
    _atoms_at,
    _bridge_candidates,
    _concepts_at,
    _FinalCover,
    _gate_grain_keys,
    _merged_spellings,
    _output_addresses,
    _projection_over,
    _replace_parents,
    _required_final_contract,
    _row_argument_addresses,
    _strategy_nodes,
    under_span_scope,
)


def _elide_passthrough_tree(
    node: StrategyNode, seen: dict[int, StrategyNode] | None = None
) -> StrategyNode:
    seen = seen or {}
    node_id = id(node)
    if node_id in seen:
        return seen[node_id]
    original = node.parents
    _replace_parents(
        node, [_elide_passthrough_tree(parent, seen) for parent in original]
    )
    # a resolution stays valid while every parent is the same, still-resolved node
    if any(
        new is not old or new.resolution_cache is None
        for old, new in zip(original, node.parents)
    ):
        node.resolution_cache = None
    collapsed = _elide_single_parent_passthrough(node)
    seen[node_id] = collapsed
    return collapsed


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


def _project_final_contributors(
    built: dict[str, StrategyNode],
    projections: dict[str, list[BuildConcept]],
    environment: BuildEnvironment,
) -> None:
    """Wrap each contributor in one projection of the columns the FINAL
    election hosted on it beyond what its build renders."""
    for gid, concepts in projections.items():
        if concepts:
            built[gid] = _projection_over(built[gid], concepts, environment)


def _pass_through_final_contributors(
    built: dict[str, StrategyNode],
    passthroughs: dict[str, list[BuildConcept]],
) -> None:
    """Widen a copy of each basic the FINAL reads an ancestor contributor's
    columns through, taking as inputs the ones its parents render."""
    for gid, concepts in passthroughs.items():
        node = built[gid].copy()
        if widen_projection(
            node,
            concepts,
            input_candidates=concepts,
            available_addresses=parent_output_addresses(node),
        ):
            built[gid] = node


def _widen_to_gate_keys(
    node: StrategyNode, keys: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    return frozenset(
        concept.address
        for concept in _concepts_at(environment, keys)
        if _widen_scan_chain(node, concept, environment=environment)
    )


def _filter_arg_producers(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    candidates: Collection[str],
    missing_addrs: Collection[str],
    spans: frozenset[str] = frozenset(),
) -> dict[str, str]:
    """The group producing each `missing_addr`: a FINAL-deferred filter's
    row-arg that isn't a user output (a global aggregate compared against a
    per-key aggregate)."""
    return {
        addr: gid
        for addr in sorted(missing_addrs)
        if (gid := _filter_arg_producer(group_graph, attrs, candidates, addr, spans))
    }


def _uncovered_final_side(
    built: dict[str, StrategyNode], planned: list[str]
) -> StrategyNode:
    """The FINAL when no group covers a mandatory concept: the first planned
    group."""
    return _planned_side(built, planned[0])


def _filter_arg_producer(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    candidates: Collection[str],
    addr: str,
    spans: frozenset[str],
) -> str | None:
    """The most derived of `candidates` outputting `addr`; beside a region's
    rows, one carrying every span first, and an aggregate group only for what
    it computes. A one-row value comes from a group
    computing it at its own grain, never off rows that merely carry it (a
    `count(tree_id) by *` beside every tree joins on nothing)."""
    return max(
        (gid for gid in candidates if addr in attrs[gid].output_concepts),
        key=lambda gid: (
            spans <= set(attrs[gid].output_concepts),
            attrs[gid].grain_components == {ALL_ROWS_ADDRESS},
            # an aggregate group builds what it computes, never a coarser
            # value its stated set carries beside (`count_distinct(tag) by
            # species` on the `city, species` group)
            attrs[gid].derivation != Derivation.AGGREGATE
            or addr in attrs[gid].primary_members,
            sum(1 for a in nx.ancestors(group_graph, gid) if a in candidates),
        ),
        default=None,
    )


def _final_extra_sides(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    candidates: Sequence[str],
    per_group: dict[str, list[BuildConcept]],
    bridges: Sequence[str],
    filter_only_addrs: set[str],
    environment: BuildEnvironment,
) -> _FinalExtras:
    """The groups the FINAL merge joins beside its sides to evaluate its WHERE:
    each filter-only argument's producer, and the row stream computing a gate
    key none of them renders (`count(id) by genus`, genus derived). A ROOT
    contributor holds its cover, plus each argument it outputs that no other
    side does: it carries that through its wrap rather than joining again. A
    set produces no argument: it carries one only for the rows its own
    condition kept."""
    candidates = [g for g in candidates if not only_a_set(group_graph, group_edges, g)]
    sides = [*per_group, *bridges]
    roots = [g for g in per_group if attrs[g].derivation == Derivation.ROOT]
    available = set().union(
        *(
            (
                {c.address for c in per_group[gid]}
                if gid in per_group and attrs[gid].derivation == Derivation.ROOT
                else set(attrs[gid].output_concepts)
                | _merged_spellings(attrs[gid], environment)
            )
            for gid in sides
        )
    )
    spans = frozenset().union(
        *(_group_region_reads(group_graph, attrs, gid) for gid in sides)
    )
    carried = _filter_arg_producers(
        group_graph, attrs, roots, filter_only_addrs - available, spans
    )
    available |= set(carried)
    extras = _FinalExtras(
        _filter_arg_producers(
            group_graph,
            attrs,
            candidates,
            _region_paired_args(filter_only_addrs, available, spans, environment),
            spans,
        ),
        {},
        carried,
    )
    args = _concepts_at(environment, extras.arg_producers)
    absent = _gate_grain_keys(
        [
            c
            for atom in attrs[FINAL_NODE_ID].condition_atoms
            for c in _concepts_at(environment, args_holding_on_absent(atom))
        ]
    )
    for address in sorted(_gate_grain_keys(args) - available):
        # a ROOT side holding the key of a gate that holds on an absent group
        # carries it: a second scan beside it pairs the gate with rows the
        # side never filtered, and their padding passes
        if address in absent and (
            root := next(
                (g for g in roots if address in attrs[g].output_concepts), None
            )
        ):
            extras.carried[address] = root
        elif host := _gate_key_row_stream(address, attrs, candidates):
            extras.gate_hosts[address] = host
    return extras


def _region_paired_args(
    filter_only: set[str],
    available: set[str],
    spans: frozenset[str],
    environment: BuildEnvironment,
) -> set[str]:
    """The FINAL atom's hidden inputs no contributor supplies. Beside a
    region's rows an aggregate pairs on its grain, read off the row stream
    (`coalesce(sum(amount) by status, 0)` needs each row's `status`)."""
    missing = filter_only - available
    if not spans:
        return missing
    grain = _gate_grain_keys(_concepts_at(environment, missing))
    return missing | (grain - available)


def _final_dedup(
    node: StrategyNode,
    holds: frozenset[str],
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]]:
    """`_group_to_grain_if_required`, and what of `holds` the dedup keeps."""
    targets = _final_dedup_targets(node, mandatory_list, final_contract, environment)
    if targets is None:
        return node, holds
    return _dedup_to_targets(node, targets, environment), holds & {
        t.address for t in targets
    }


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
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> bool:
    """Whether a WHERE gate's producer pairs with the sole contributor on its
    grain, widening the contributor to the gate keys it can carry."""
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
    return bool(gate_keys & (sole_avail | asked))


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
        gid, sole_node, sole_avail, filter_only_addrs, group_graph, attrs, environment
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
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> StrategyNode:
    """The contributor deduped to the output grain, then under the WHERE
    deferred onto FINAL unless it already applies it."""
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
    final_node, holds = _final_dedup(
        sole_node, cover.holds(gid), mandatory_list, final_contract, environment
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
        facts.group_graph,
        facts.attrs,
        facts.environment,
    )


def _unhide_condition_reads(
    node: StrategyNode, reads: list[BuildConcept]
) -> StrategyNode:
    """`node`, a copy with `reads` unhidden when it carries any of them hidden."""
    if hidden := [c for c in reads if c.address in node.hidden_concepts]:
        node = node.copy()
        node.unhide_output_concepts(hidden)
    return node


@dataclass(frozen=True)
class _FinalArgs:
    """A FINAL contributor's filter-only WHERE args: what it holds, the
    regions it reads, the groups producing the args it lacks and their
    built nodes and columns."""

    avail: set[str]
    spans: frozenset[str]
    producers: dict[str, str]
    nodes: list[StrategyNode]
    concepts: list[BuildConcept]


def _final_args(
    gid: str,
    holds: frozenset[str],
    filter_only_addrs: set[str],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    candidates: Sequence[str],
    environment: BuildEnvironment,
) -> _FinalArgs:
    avail = set(holds)
    spans = _group_region_reads(group_graph, attrs, gid)
    producers = _filter_arg_producers(
        group_graph,
        attrs,
        candidates,
        _region_paired_args(filter_only_addrs, avail, spans, environment),
        spans,
    )
    arg_nodes, arg_concepts = _filter_arg_parents(built, producers)
    return _FinalArgs(avail, spans, producers, arg_nodes, arg_concepts)


def _final_arg_join(
    node: StrategyNode,
    gid: str,
    keep: list[BuildConcept],
    args: _FinalArgs,
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    environment: BuildEnvironment,
) -> dict[str, Any]:
    """The planned join of contributor `node` with its WHERE arguments'
    producers, the keys it asks for carried onto both."""
    feeders = list(dict.fromkeys(args.producers.values()))
    origin = {id(built[f]): f for f in feeders} | {id(node): gid}
    asks = _condition_join_asks(
        attrs, args.producers, args.concepts, args.avail, args.spans, environment
    )
    plan = _condition_join_plan(
        {gid: keep},
        feeders,
        asks,
        keep,
        group_graph,
        attrs,
        environment,
    )
    if asks:
        _carry_asked_keys([node, *args.nodes], origin, plan, environment)
    return _planned_across([node, *args.nodes], origin, plan)


def _final_condition_gates(
    gid: str,
    producers: dict[str, str],
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
) -> frozenset[int]:
    if _gates_alone(attrs[gid]):
        return frozenset()
    return frozenset(
        id(_planned_side(built, g))
        for g in set(producers.values())
        if _gates_alone(attrs[g])
    )


def _final_existence_sources(
    final_conditions: BuildWhereClause,
    built: dict[str, StrategyNode],
    node: StrategyNode,
    feeder_cache: "_CleanFeederCache | None",
) -> tuple[list[BuildConcept], list[StrategyNode]]:
    """The membership (`x in <set>`) columns of a WHERE deferred onto FINAL
    and their subselect feeders: hosted on a merge built here, they are
    wired here too."""
    ex_groups = _condition_existence_arg_groups(final_conditions.conditional)
    ex_concepts = _flatten_arg_groups(ex_groups)
    ex_parents = (
        _existence_parents_for(ex_groups, built, skip=node, feeder_cache=feeder_cache)
        if ex_groups
        else []
    )
    return ex_concepts, ex_parents


def _apply_final_conditions(
    node: StrategyNode,
    gid: str,
    holds: frozenset[str],
    final_conditions: BuildWhereClause | None,
    filter_only_addrs: set[str],
    mandatory_list: list[BuildConcept],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    candidates: Sequence[str],
    environment: BuildEnvironment,
    feeder_cache: "_CleanFeederCache | None",
) -> StrategyNode:
    """`node`, contributor `gid` holding `holds`, under the WHERE deferred onto
    FINAL, its filter-only args' producers joined in as hidden inputs."""
    mandatory_addresses = {c.address for c in mandatory_list}
    if final_conditions is None:
        return node
    # Project only the user-requested columns. The merge below may expose
    # extra align inputs (per-arm keys folded into the align key) that
    # aren't mandatory and don't render at this layer.
    keep = [o for o in node.output_concepts if o.address in mandatory_addresses]
    args = _final_args(
        gid,
        holds,
        filter_only_addrs,
        group_graph,
        attrs,
        built,
        candidates,
        environment,
    )
    row_arg_addrs = {c.address for c in condition_row_args(final_conditions)}
    row_concepts = [
        concept for concept in node.output_concepts if concept.address in row_arg_addrs
    ]
    # a WHERE argument the contributor carries hidden is read by the WHERE, and
    # a kept output it bridges hidden (`r.tag` beside its `union` mate `t.tag`)
    # by the merge wrapping it
    node = _unhide_condition_reads(node, row_concepts + keep)
    ex_concepts, ex_parents = _final_existence_sources(
        final_conditions, built, node, feeder_cache
    )
    planned = (
        _final_arg_join(node, gid, keep, args, group_graph, attrs, built, environment)
        if args.nodes
        else {}
    )
    sources = ConditionSources(
        row_concepts=row_concepts + args.concepts,
        row_parents=args.nodes,
        existence_concepts=ex_concepts,
        existence_parents=ex_parents,
    )
    return inject_condition_at_node(
        node,
        final_conditions,
        keep,
        environment,
        sources,
        hidden_concepts=(
            {c.address for c in args.concepts} - mandatory_addresses
            if args.nodes
            else None
        ),
        input_concepts=[
            c for c in node.output_concepts if c.address not in node.hidden_concepts
        ]
        + args.concepts,
        condition_on_merge=bool(args.nodes),
        combine_existing=False,
        gates=_final_condition_gates(gid, args.producers, attrs, built),
        **planned,
    )


def _condition_join_asks(
    attrs: dict[str, GroupAttrs],
    producers: dict[str, str],
    arg_concepts: list[BuildConcept],
    avail: set[str],
    spans: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The keys a FINAL condition's feeders join its contributor on: a gate's
    grain the contributor never projects (`sum(amount) by status > 35` over
    `select oid`), the spans of a region it holds (cross-joined, any fact
    row's value would pass for every member), and the scoped relations a
    feeder takes part in."""
    asks = (_gate_grain_keys(arg_concepts) - avail) | spans
    for feeder in set(producers.values()):
        feeder_outs = carries(attrs[feeder], frozenset(), frozenset(), environment)
        for relation in environment.scoped_join_relations():
            if feeder_outs & relation:
                asks |= relation
    return asks


def _planned_across(
    parents: list[StrategyNode], origin: dict[int, str], plan: JoinPlan
) -> dict[str, Any]:
    """What resolve may pair `parents` on under `plan`; nothing when some
    side's rows are no planned group's."""
    sides = {id(parent): side_members(parent, origin) for parent in parents}
    held = [side for side in sides.values() if side is not None]
    if len(held) < len(parents):
        return {}
    return _planned_join(plan.across(held), sides)


def _gate_key_row_stream(
    address: str, attrs: dict[str, GroupAttrs], candidates: Collection[str]
) -> str | None:
    """The row stream computing a gate's derived key: a BASIC group, never the
    gate's own feeder (which carries the key too). The select phase's first.
    Else the scan holding a property key the sides' grain determines
    (`count_distinct(tag) by tree_form` beside rows keyed by `species`)."""
    hosts = sorted(
        (attrs[gid].derivation != Derivation.BASIC, attrs[gid].is_condition, gid)
        for gid in candidates
        if attrs[gid].derivation in (Derivation.BASIC, Derivation.ROOT)
        and address in attrs[gid].output_concepts
    )
    return hosts[0][2] if hosts else None


_ApplyFinalConditions = Callable[[StrategyNode, str, frozenset[str]], StrategyNode]


@dataclass(frozen=True)
class _FinalFacts:
    """What every FINAL path reads: the plan's inputs, the WHERE deferred onto
    FINAL, the output contract, the filter-only args that WHERE reads, the
    groups that may produce them, and `apply`, which puts a contributor under
    that WHERE."""

    group_graph: nx.DiGraph
    attrs: dict[str, GroupAttrs]
    built: dict[str, StrategyNode]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    conditions: BuildWhereClause | None
    contract: FinalAssemblyContract
    filter_only_addrs: set[str]
    arg_candidates: list[str]
    apply: _ApplyFinalConditions

    @property
    def probe_args(self) -> list[BuildConcept]:
        if self.conditions is None:
            return []
        return [
            arg
            for arg in condition_row_args(self.conditions)
            if is_presence_probe(arg.address)
        ]


def _final_facts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    mandatory_list: list[BuildConcept],
    cover: "_FinalCover",
    environment: BuildEnvironment,
    feeder_cache: "_CleanFeederCache | None",
) -> _FinalFacts:
    # A cross-arm post-merge filter (e.g. `cnt_00 <= cnt_99`) that no pre-final
    # group could host was deferred onto FINAL by `_inject_conditions`; apply it
    # as a WHERE over the assembled merge, where both columns coexist.
    atoms = attrs[FINAL_NODE_ID].condition_atoms
    conditions = where_of(atoms)
    contract = _required_final_contract(attrs)
    # Row-args a FINAL-deferred filter needs that aren't user outputs (a global
    # aggregate compared against a per-key one). Their producing groups get
    # cross-joined in as hidden inputs, else the WHERE dangles.
    filter_only_addrs = _row_argument_addresses(atoms) - {
        c.address for c in mandatory_list
    }
    # a set produces no argument: it holds only the rows its own condition kept
    candidates = [
        g for g in cover.groups if not only_a_set(group_graph, group_edges, g)
    ]
    apply = partial(
        _apply_final_conditions,
        final_conditions=conditions,
        filter_only_addrs=filter_only_addrs,
        mandatory_list=mandatory_list,
        group_graph=group_graph,
        attrs=attrs,
        built=built,
        candidates=candidates,
        environment=environment,
        feeder_cache=feeder_cache,
    )
    return _FinalFacts(
        group_graph,
        attrs,
        built,
        mandatory_list,
        environment,
        conditions,
        contract,
        filter_only_addrs,
        candidates,
        apply,
    )


def _uncovered_final(cover: "_FinalCover", facts: _FinalFacts) -> StrategyNode:
    """FINAL when the cover elected no contributor: its first group, deduped."""
    first = cover.groups[0]
    node, holds = _final_dedup(
        _uncovered_final_side(facts.built, cover.groups),
        cover.holds(first),
        facts.mandatory_list,
        facts.contract,
        facts.environment,
    )
    return facts.apply(node, first, holds)


def _assemble_final_node(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    root_requests: dict[str, RootRequest],
    cover: "_FinalCover",
    feeder_cache: "_CleanFeederCache | None" = None,
    arms_delivered: bool = False,
) -> StrategyNode | None:
    """Build the FINAL output node: merge the groups the stage-2 `cover`
    elected to cover `mandatory_list`. When a single group already covers
    every mandatory concept, return it as-is. Otherwise wrap the contributing
    groups in a MergeNode whose auto-join logic links them on shared output
    concepts.

    ROOT contributions are projected down to the needed concepts' natural
    grain via `_wrap_for_grain` so the merge join doesn't blow up cardinality
    (a customer property at customer grain instead of one row per fact
    line)."""
    if not built:
        return None
    facts = _final_facts(
        group_graph,
        group_edges,
        attrs,
        built,
        mandatory_list,
        cover,
        environment,
        feeder_cache,
    )
    per_group = cover.per_group
    if not per_group:
        return _uncovered_final(cover, facts)
    _pass_through_final_contributors(built, cover.passthroughs)
    _project_final_contributors(built, cover.projections, environment)
    if len(per_group) == 1:
        return _assemble_sole_contributor(next(iter(per_group)), cover, facts)
    fa = _final_assembly(
        group_graph,
        group_edges,
        attrs,
        built,
        mandatory_list,
        environment,
        graph,
        history,
        root_requests,
        cover,
        arms_delivered,
        facts,
    )
    return _merged_final(fa, mandatory_list, graph)


def _final_assembly(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    root_requests: dict[str, RootRequest],
    cover: _FinalCover,
    arms_delivered: bool,
    facts: _FinalFacts,
) -> _FinalAssembly:
    """The join plan over the cover. It states, from stage-2 facts, what
    identifies each contributor's rows and which keys each ROOT must carry to
    pair with its siblings. Its merge grain is the grain the grouping and
    barrier-pinned contributors fix: a dimension scan projects its FD
    attributes at it (keeping the join key) instead of deduping to its own key
    grain and cross-joining ON 1=1."""
    per_group = cover.per_group
    built_filters = {
        gid: _filter_built_columns(environment, node, attrs[gid].grain_components)
        for gid, node in built.items()
        if gid in attrs and attrs[gid].derivation == Derivation.FILTER
    }
    bridged = elect_bridges(
        group_graph,
        attrs,
        per_group,
        _bridge_candidates(group_graph, group_edges, attrs, cover.groups),
        mandatory_list,
        environment,
        facts.contract.authored_axes,
        reader_grain=pairing_keys(facts.contract.required_grain),
        built=built_filters,
    )
    extras = _final_extra_sides(
        group_graph,
        group_edges,
        attrs,
        cover.groups,
        per_group,
        bridged.extras,
        facts.filter_only_addrs,
        environment,
    )
    plan = plan_final_join(
        group_graph,
        attrs,
        per_group,
        mandatory_list,
        environment,
        facts.contract.authored_axes,
        extras=bridged.extras + extras.groups,
        built=built_filters,
    )
    return _FinalAssembly(
        group_graph=group_graph,
        group_edges=group_edges,
        attrs=attrs,
        built=built,
        mandatory_list=mandatory_list,
        environment=environment,
        graph=graph,
        history=history,
        root_requests=root_requests,
        cover=cover,
        arms_delivered=arms_delivered,
        final_conditions=facts.conditions,
        final_contract=facts.contract,
        filter_only_addrs=facts.filter_only_addrs,
        built_filters=built_filters,
        bridged=bridged,
        extras=extras,
        plan=plan,
        final_merge_grain=plan.merge_grain,
        origin={id(node): gid for gid, node in built.items()},
    )


def _record_final(
    label: str,
    attrs: dict[str, GroupAttrs],
    ownership: ExtentOwnership,
    built: dict[str, StrategyNode],
    final: StrategyNode | None,
) -> None:
    if plan_trace.active():
        plan_trace.record(
            label,
            plan_trace.FinalStep(
                contract=plan_trace.jsonable(attrs[FINAL_NODE_ID].final_contract),
                extent_ownership=plan_trace.jsonable(ownership),
                built={gid: repr(node) for gid, node in built.items()},
                node=plan_trace.strategy_node(final),
            ),
        )


def _published_final(
    final: StrategyNode,
    ctx: _GroupBuild,
    ownership: ExtentOwnership,
) -> StrategyNode | None:
    """The assembled FINAL with its passthroughs elided and its memberships
    wired; None when a leaf has no source."""
    _raise_if_output_unrendered(final, ctx.mandatory_list)
    final = _elide_passthrough_tree(final)
    if _has_unsourced_leaf(final):
        # A parent-less, datasource-less node that outputs a ROOT concept (a
        # base column that must come from a datasource) has no source for
        # it. This is an unresolvable query (e.g. a projection / aggregate
        # over concepts from two unconnected namespaces); fail so it raises
        # UnresolvableQueryException rather than invalid SQL.
        # Unnest-of-literal / constant leaves output only derived concepts
        # and are left alone.
        return None
    # FINAL's own re-sources host their memberships unwired until here.
    # they are the select's: a set they read is the WHERE-kept one
    _wire_existence(final, ctx.built, ctx.feeder_cache, select_phase=True)
    _drop_stale_resolutions(final, set())
    _record_final(
        "FINAL published: passthroughs elided, existence wired",
        ctx.attrs,
        ownership,
        ctx.built,
        final,
    )
    return final


def _final_node(
    ctx: _GroupBuild,
    cover: _FinalCover,
    ownership: ExtentOwnership,
    plan_scope: SpanScope,
) -> StrategyNode | None:
    """The FINAL assembly is where the owner and the extent-free branches
    meet; it must see every span again to host the owner's rows, except the
    ones the plan above holds."""
    with under_span_scope(ctx.environment, plan_scope):
        if not ctx.built:
            return None
        plan_trace.set_context("FINAL")
        final = _assemble_final_node(
            ctx.group_graph,
            ctx.group_edges,
            ctx.attrs,
            ctx.built,
            ctx.mandatory_list,
            ctx.environment,
            ctx.g,
            ctx.history,
            ctx.root_requests,
            cover,
            feeder_cache=ctx.feeder_cache,
            arms_delivered=ctx.arms_delivered,
        )
        _record_final("FINAL assembled", ctx.attrs, ownership, ctx.built, final)
        plan_trace.set_context(None)
        if final is not None:
            final = _published_final(final, ctx, ownership)
        return final


def _drop_stale_resolutions(node: StrategyNode, seen: set[int]) -> None:
    """Clear, bottom-up, every resolution that no longer reads its parents'
    current ones: a rebuild (late membership wiring) does not reach the nodes
    that read the rebuilt node. A parent a merge folded away clears too."""
    if id(node) in seen:
        return
    seen.add(id(node))
    for parent in node.parents:
        _drop_stale_resolutions(parent, seen)
    cached = node.resolution_cache
    if cached is None:
        return
    read = {id(cached), *(id(ds) for ds in cached.datasources)}
    if any(
        parent.resolution_cache is None or id(parent.resolution_cache) not in read
        for parent in node.parents
    ):
        node.resolution_cache = None


def _raise_if_output_unrendered(
    final: StrategyNode, mandatory_list: list[BuildConcept]
) -> None:
    """A requested column the plan does not render is a wrong answer, not a
    narrower one: a group pruned of an output it could not source would
    otherwise return the statement without it."""
    missing = [
        concept.address
        for concept in mandatory_list
        if not any(output_covers(o, concept) for o in final.output_concepts)
    ]
    if missing:
        raise UnresolvableQueryException(
            f"The plan renders no column for {missing}; the group producing it"
            " could not source its inputs. This is a planner bug."
        )


def _has_unsourced_leaf(final: StrategyNode) -> bool:
    for node in _strategy_nodes(final):
        if node.parents or (isinstance(node, SelectNode) and node.datasource):
            continue
        # A leaf with neither parents nor a datasource can only render what
        # literals alone produce. A ROOT output is the obvious violation, but so
        # is an aggregate over one (`sum(amt)` beside a WHERE that pruned the
        # scan away): its measure has no source either, even though the
        # aggregate is not itself ROOT. Unnest-of-literal / constant leaves
        # stay legal.
        if any(not literal_producible(concept) for concept in node.output_concepts):
            return True
    return False
