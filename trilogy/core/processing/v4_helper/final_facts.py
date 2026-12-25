"""The facts FINAL's assembly reads: its contributors, cover and filters."""

from collections.abc import Sequence
from dataclasses import dataclass
from functools import partial
from typing import Any

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.nodes import StrategyNode

from .condition_injection import (
    ConditionSources,
    condition_row_args,
    inject_condition_at_node,
)
from .constants import FINAL_NODE_ID
from .edges import EdgeMap, only_a_set
from .existence_wiring import (
    _CleanFeederCache,
    _condition_existence_arg_groups,
    _existence_parents_for,
    _flatten_arg_groups,
)
from .final_assembly_records import (
    _filter_arg_producers,
    _FinalFacts,
    _region_paired_args,
)
from .final_parts import _carry_asked_keys, _condition_join_plan, _filter_arg_parents
from .join_plan_held import carries
from .join_plan_model import JoinPlan
from .models import GroupAttrs
from .planned_key_sides import (
    _gates_alone,
    _group_region_reads,
    _planned_join,
    _planned_side,
    side_members,
)
from .strategy_common import (
    _concepts_at,
    _FinalCover,
    _gate_grain_keys,
    _required_final_contract,
    _row_argument_addresses,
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
    # a total one of its own gates read is not carried on
    holds -= {
        c.address
        for c in _concepts_at(
            environment, filter_only_addrs - {o.address for o in node.output_concepts}
        )
        if c.derivation == Derivation.AGGREGATE and c.grain.total
    }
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
