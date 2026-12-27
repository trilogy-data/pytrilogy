"""Stage 4: the FINAL sink. A sole contributor is passed through under the
FINAL WHERE and dedup; several are merged by `final_merge`. Either way
the published node carries exactly the output contract."""

from collections.abc import Collection, Mapping, Sequence
from dataclasses import replace
from types import MappingProxyType

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.processing import plan_trace
from trilogy.core.processing.condition_absence import args_holding_on_absent
from trilogy.core.processing.nodes import SelectNode, StrategyNode

from .constants import FINAL_NODE_ID
from .edges import EdgeMap, only_a_set
from .existence_wiring import _CleanFeederCache, _wire_existence
from .final_assembly_records import (
    _filter_arg_producers,
    _final_dedup,
    _FinalFacts,
    _region_paired_args,
)
from .final_cover import output_covers
from .final_facts import _final_facts
from .final_merge import _merged_final
from .final_parts import _FinalAssembly, _FinalExtras
from .final_sole_contributor import _assemble_sole_contributor
from .final_totals import beside_totals, total_nodes, total_sides
from .grain_contract import _filter_built_columns, _filter_group_keys
from .group_parts import RootRequest, _GroupBuild
from .history import V4History
from .join_plan import JoinPlan, elect_bridges, plan_final_join
from .models import ExtentOwnership, GroupAttrs, pairing_keys
from .parent_folds import _elide_single_parent_passthrough
from .planned_key_sides import _group_region_reads, _planned_side
from .projection import literal_producible, parent_output_addresses, widen_projection
from .strategy_common import (
    _bridge_candidates,
    _concepts_at,
    _FinalCover,
    _gate_grain_keys,
    _merged_spellings,
    _projection_over,
    _replace_parents,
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


def _uncovered_final_side(
    built: dict[str, StrategyNode], planned: list[str]
) -> StrategyNode:
    """The FINAL when no group covers a mandatory concept: the first planned
    group."""
    return _planned_side(built, planned[0])


def _sides_columns(
    attrs: dict[str, GroupAttrs],
    per_group: dict[str, list[BuildConcept]],
    sides: list[str],
    environment: BuildEnvironment,
) -> set[str]:
    """What the FINAL sides render: a ROOT contributor its cover, any other
    side its outputs under each merged spelling."""
    return set().union(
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
    available = _sides_columns(attrs, per_group, sides, environment)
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
    apart: Mapping[str, list[BuildConcept]] = MappingProxyType({}),
) -> StrategyNode | None:
    """Build the FINAL output node: merge the groups the stage-2 `cover`
    elected to cover `mandatory_list`. When a single group already covers
    every mandatory concept, return it as-is. Otherwise wrap the contributing
    groups in a MergeNode whose auto-join logic links them on shared output
    concepts.

    ROOT contributions are projected down to the needed concepts' natural
    grain via `_wrap_for_grain` so the merge join doesn't blow up cardinality
    (a customer property at customer grain instead of one row per fact
    line). The groups `apart` pair the sides but
    are left out of the merge: the caller joins them on."""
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
    if len(per_group) == 1 and not apart:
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
    return _merged_final(replace(fa, apart=apart), mandatory_list, graph)


def _built_filter_reads(
    built: dict[str, StrategyNode],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> tuple[dict[str, frozenset[str]], dict[str, frozenset[str]]]:
    """Each built FILTER group's columns, and the group keys of those that
    group."""
    built_filters = {
        gid: _filter_built_columns(environment, node, attrs[gid].grain_components)
        for gid, node in built.items()
        if gid in attrs and attrs[gid].derivation == Derivation.FILTER
    }
    grouped_filters = {
        gid: keys
        for gid in built_filters
        if (keys := _filter_group_keys(built[gid])) is not None
    }
    return built_filters, grouped_filters


def _final_join(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    cover: _FinalCover,
    facts: _FinalFacts,
) -> tuple[dict[str, frozenset[str]], JoinPlan, _FinalExtras, JoinPlan]:
    """The built filters' columns, the elected bridges, the extra sides the
    FINAL WHERE needs, and the join plan over all of them."""
    per_group = cover.per_group
    built_filters, grouped_filters = _built_filter_reads(built, attrs, environment)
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
        grouped=grouped_filters,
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
        grouped=grouped_filters,
    )
    return built_filters, bridged, extras, plan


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
    built_filters, bridged, extras, plan = _final_join(
        group_graph,
        group_edges,
        attrs,
        built,
        mandatory_list,
        environment,
        cover,
        facts,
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
    outputs: list[BuildConcept],
) -> StrategyNode | None:
    """The assembled FINAL with its passthroughs elided and its memberships
    wired; None when a leaf has no source."""
    _raise_if_output_unrendered(final, outputs)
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
    ones the plan above holds. The WHERE left for it filters the rows, never
    the row of a total the select shows."""
    with under_span_scope(ctx.environment, plan_scope):
        if not ctx.built:
            return None
        sides = total_sides(
            ctx.built, ctx.attrs, ctx.mandatory_list, ctx.shown_totals, ctx.group_graph
        )
        if sides is None:
            if ctx.shown_totals and any(
                c.address not in ctx.shown_totals for c in ctx.mandatory_list
            ):
                # joined as one, rows the WHERE drops would take the totals along
                return None
            return _assembled_final(ctx, cover, ownership, ctx.mandatory_list)
        heads = [
            _published_final(head, ctx, ownership, head.output_concepts)
            for head in total_nodes(sides, ctx.built)
        ]
        totals = [head for head in heads if head is not None]
        if len(totals) < len(heads):
            return None
        rows: list[StrategyNode] = []
        if sides.rows:
            final = _assembled_final(ctx, cover, ownership, sides.rows, sides.totals)
            if final is None:
                return None
            rows = [final]
        return beside_totals(totals, rows, ctx.mandatory_list, ctx.environment)


def _assembled_final(
    ctx: _GroupBuild,
    cover: _FinalCover,
    ownership: ExtentOwnership,
    outputs: list[BuildConcept],
    apart: Mapping[str, list[BuildConcept]] = MappingProxyType({}),
) -> StrategyNode | None:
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
        apart=apart,
    )
    _record_final("FINAL assembled", ctx.attrs, ownership, ctx.built, final)
    plan_trace.set_context(None)
    if final is not None:
        final = _published_final(final, ctx, ownership, outputs)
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
