"""A consumer's parent: the slice it requests and builds."""

from dataclasses import dataclass
from dataclasses import replace as dc_replace

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.nodes import GroupNode, StrategyNode

from .concept_graph_base import _statement_scoped_relation_members
from .concept_graph_grains import _relation_mates
from .constants import FINAL_NODE_ID
from .existence_wiring import _CleanFeederCache, _wire_existence
from .group_parts import RootRequest, _absent_regions, _strict_leaf_subset_binds
from .history import V4History
from .models import GroupAttrs
from .planned_key_sides import _group_region_reads
from .strategy_common import (
    _concepts_at,
    _leaf_datasources,
    _row_argument_addresses,
    under_span_scope,
)


@dataclass(frozen=True)
class _ParentReads:
    """What a consumer's parents are read for: the group graph, what the
    consumer needs, and the build state a ROOT parent's slice is planned in."""

    group_graph: nx.DiGraph
    attrs: dict[str, GroupAttrs]
    built: dict[str, StrategyNode]
    environment: BuildEnvironment
    graph: ReferenceGraph
    history: V4History
    needed: set[str]
    # needed addresses no candidate outputs under their own name, provided by
    # their merged spelling (`src_label` for `source_label`)
    spelled_only: set[str]
    root_requests: dict[str, RootRequest]
    consumer: GroupAttrs
    slices_roots: bool
    complete_partials: bool
    staged_conditions: list[BuildWhereClause] | None
    feeder_cache: "_CleanFeederCache | None"
    arms_delivered: bool


def _slice_addresses(reads: _ParentReads, parent_outputs: set[str]) -> set[str]:
    slice_addresses = reads.needed & parent_outputs
    # A scoped-relation member this scan carries for its MATE (the rowset
    # handle the merge joins on) is rendered from the mate's own column, so
    # the slice keeps that column even though the consumer never named it.
    for address in sorted(slice_addresses):
        slice_addresses |= _relation_mates(address, reads.environment) & parent_outputs
    return slice_addresses


def _carries_wrong_side(reads: _ParentReads, dropped: set[str]) -> bool:
    """A shared ROOT carrying the WRONG SIDE of a relation this consumer reads from its mate: under `union join a = rs.b`, a consumer of
    `rs.b` needs the rowset's column, and the anchor's `a` is the same axis,
    so the merge pairs on it too and the join gains a key that matches
    nothing. Projection can't shed it (the two members are pseudonyms, so the
    shared CTE exposes the handle's alias whatever the outputs say); only a
    scan without the column will do."""
    environment = reads.environment
    relation_members = _statement_scoped_relation_members(environment)
    return any(
        address in relation_members
        and bool(_relation_mates(address, environment) & reads.needed)
        for address in dropped
    )


def _slice_request(
    reads: _ParentReads,
    pgid: str,
    slice_addresses: set[str],
    asked: RootRequest | None,
    absent: frozenset[str],
) -> RootRequest:
    # A conditioned scan outputs its WHERE's arguments beyond what it was
    # asked for, so a slice of just the asked-for columns is the parent's
    # own request: it prunes nothing (`_strict_leaf_subset_binds` counts
    # binders, not join paths).
    conditions = where_of(reads.attrs[pgid].condition_atoms)
    preexisting = asked.preexisting if asked else None
    # a slice is the parent's rows narrowed, so it is sourced under the
    # parent's own scope (under the consumer's, a span a region domain owns
    # is completed again, and the slice grows a join instead of losing
    # one), less what the consumer may not extend: an extent-free reader
    # would group the padding and pair it back null-safely, and a slice may
    # join by a path that pads where its parent's did not (`_slice_scope`)
    # an aggregate's input slice may read one coalescing arm's rows
    arm_local = (
        reads.arms_delivered or reads.consumer.derivation == Derivation.AGGREGATE
    )
    return RootRequest(
        frozenset(slice_addresses),
        conditions,
        _slice_scope(asked.scope if asked else reads.environment.span_scope, absent),
        preexisting=preexisting,
        arm_local=arm_local,
    )


def _build_slice(
    reads: _ParentReads, request: RootRequest, slice_addresses: set[str]
) -> StrategyNode | None:
    # Imported here: `v4_node_generators` imports this package for its
    # condition helpers, so a module-level import is a cycle.
    from trilogy.core.processing.v4_node_generators import build_node

    environment = reads.environment
    outputs = _concepts_at(environment, sorted(slice_addresses))
    with under_span_scope(environment, request.scope):
        return build_node(
            derivation=Derivation.ROOT,
            outputs=outputs,
            parents=[],
            environment=environment,
            conditions=request.conditions,
            preexisting_conditions=request.preexisting,
            complete_partials=reads.complete_partials,
            history=reads.history,
            g=reads.graph,
            staged_conditions=reads.staged_conditions,
            arm_local=request.arm_local,
        )


def _parent_for_consumer(
    reads: _ParentReads, pgid: str, node: StrategyNode
) -> StrategyNode:
    """The parent as its consumer reads it: a copy, or a ROOT re-sourced to
    the slice the consumer reads when that prunes a join."""
    attrs, environment = reads.attrs, reads.environment
    if attrs[pgid].derivation != Derivation.ROOT or not reads.slices_roots:
        return node.copy()
    parent_outputs = {concept.address for concept in node.output_concepts}
    slice_addresses = _slice_addresses(reads, parent_outputs)
    asked = reads.root_requests.get(pgid)
    counted = _counted_spans(asked, slice_addresses, environment.span_scope)
    # a planned region domain is read as built: a re-sourced slice is a fresh scan
    # holding no region, so the aggregate would compute its row-stream
    # arguments over the padded merge (`count(status)` counted the
    # customer with no order once the slice stopped hitting a stale cache)
    if not counted and _group_region_reads(reads.group_graph, attrs, pgid):
        return node.copy()
    if not slice_addresses:
        return node.copy()
    # a reader none of whose values exists on a region the parent pads
    # reads a slice that pads none of it, whatever it prunes
    absent = _absent_padding_spans(reads.consumer, environment.span_scope.keyspace)
    solid = (
        asked is not None
        and bool(absent - asked.scope.declined)
        and _pads_keys(node, reads.consumer)
    )
    if slice_addresses == parent_outputs and not (counted or solid):
        return node.copy()
    carries_wrong_side = _carries_wrong_side(reads, parent_outputs - slice_addresses)
    slice_demand = slice_addresses | _row_argument_addresses(
        attrs[pgid].condition_atoms
    )
    # Adopt a narrower rebuild only when it strictly prunes the source set
    # (drops a join the slice no longer spans), or sheds a wrong side
    # (`_carries_wrong_side`). Otherwise re-deriving the same conditioned join
    # just to carry fewer columns is pure CTE duplication: share the
    # already-built ROOT and let column projection narrow it.
    if (
        not (carries_wrong_side or solid or counted)
        and asked is not None
        and (
            _shares_filtered_rows(reads, pgid, asked)
            # the input folded into this reader read the shared rows, and a
            # slice of its own would scan a table of theirs again
            or (reads.consumer.inlined_members and _groups_rows(node))
        )
    ):
        return node.copy()
    if not (
        carries_wrong_side
        or solid
        or counted
        or _strict_leaf_subset_binds(node, slice_demand)
    ):
        return node.copy()
    request = _slice_request(reads, pgid, slice_addresses, asked, absent)
    if counted:
        scope = dc_replace(
            request.scope,
            held=request.scope.held - counted,
            unextended=request.scope.unextended - counted,
        )
        request = dc_replace(request, scope=scope)
    if asked == request:
        return node.copy()
    sliced = _build_slice(reads, request, slice_addresses)
    if sliced is None:
        return node.copy()
    # weighed with its membership feeders wired, as `node` was: unwired,
    # the slice drops the feeders' scans from its leaf set and always
    # looks narrower, so every grouping consumer re-scans its own copy
    _wire_existence(sliced, reads.built, reads.feeder_cache)
    if not (
        carries_wrong_side
        or solid
        or counted
        or set(_leaf_datasources(sliced)) < set(_leaf_datasources(node))
    ):
        return node.copy()
    return sliced


def _shares_filtered_rows(reads: _ParentReads, pgid: str, asked: RootRequest) -> bool:
    """Several aggregates read a filtered row stream that is a region's holder
    (`SpanScope.own`): a slice for each would join the region's source again."""
    readers = [
        gid
        for gid in reads.group_graph.successors(pgid)
        if gid != FINAL_NODE_ID and reads.attrs[gid].derivation == Derivation.AGGREGATE
    ]
    return (
        len(readers) > 1
        and bool(asked.scope.own)
        and bool(reads.attrs[pgid].condition_atoms)
    )


def _groups_rows(node: StrategyNode) -> bool:
    """Whether a scan under `node` was built deduplicating its rows."""
    return (
        isinstance(node, GroupNode)
        or node.force_group is True
        or any(_groups_rows(parent) for parent in node.parents)
    )


def _pads_keys(node: StrategyNode, group: GroupAttrs) -> bool:
    """Whether `node` emits rows some key `group` groups by is NULL on by a
    join's padding: the rows a GROUP_TO reader would group under one key."""
    nullable = {c.address for c in node.copy().resolve().nullable_concepts}
    return bool(nullable & group.grain_components)


def _slice_scope(parent: SpanScope, absent: frozenset[str]) -> SpanScope:
    """The scope a reader's slice of a ROOT parent is sourced under: the
    parent's, less the `~` padding a region none of the reader's values exists
    on (`_absent_padding_spans`). Any other span the reader may
    not extend it reads as the parent padded it: that padding is absence the
    reader's merge sheds."""
    return dc_replace(parent, unextended=parent.unextended | absent)


def _counted_spans(
    asked: RootRequest | None, addresses: set[str], scope: SpanScope
) -> frozenset[str]:
    """The spans a reader counts the rows of (`SpanScope.totalled`) that this
    parent was asked for without and no other holds for it."""
    if asked is None:
        return frozenset()
    left_out = (asked.scope.declined & scope.totalled) - scope.declined - scope.reads
    return left_out & frozenset().union(
        *(
            r.spans
            for r in scope.keyspace.live_regions
            if any(scope.keyspace.carried_on(a, r) for a in addresses)
        )
    )


def _absent_padding_spans(group: GroupAttrs, keyspace: Keyspace) -> frozenset[str]:
    """The `~` a join pads the regions `absent_spans` names through: the spans
    keeping each apart (`tail` and `model`, for the model no flight reaches),
    less those of a region the group has a value on, and the `~` its witnesses
    bind on its keys, whichever source its spans were read off."""
    if group.derivation != Derivation.GROUP_TO or not group.primary_members:
        return frozenset()
    absent = [r for r in _absent_regions(group, keyspace) if r.spans]
    valued = frozenset().union(
        *(r.spans for r in keyspace.live_regions if r not in absent)
    )
    spans = frozenset().union(*(r.spans for r in absent))
    return (spans - valued).union(*(r.witness_spans for r in absent))
