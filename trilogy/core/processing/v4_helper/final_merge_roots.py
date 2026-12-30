"""FINAL's re-sourced roots: a fresh ROOT re-source for a contributor and the
roots read at their declared identity."""

from collections.abc import Iterable

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Granularity
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure
from trilogy.core.processing.aggregate_rollup import finer_than_grain
from trilogy.core.processing.nodes import SelectNode, StrategyNode
from trilogy.utility import unique

from .constants import GROUPING_DERIVATIONS
from .final_parts import _FinalAssembly
from .grain_contract import _forced_dedup, _resolved_grain, _wrap_for_grain
from .group_parts import RootRequest
from .history import V4History
from .models import GroupAttrs
from .parent_folds import _derives_from
from .projection import concept_satisfiable
from .source_planning import SourceRequest, plan_source
from .strategy_common import (
    _atoms_at,
    _concept_at,
    _grain_components,
    _own_members,
    under_span_scope,
)


def _root_atoms_satisfiable_from(
    atoms: list[BoolExpr],
    concepts: list[BuildConcept],
) -> list[BoolExpr]:
    available = {concept.address for concept in concepts}
    return [
        atom
        for atom in atoms
        if all(concept_satisfiable(arg, available) for arg in atom.row_arguments)
    ]


def _groups_null_grouping_keys(
    attrs: dict[str, GroupAttrs], gids: Iterable[str], environment: BuildEnvironment
) -> bool:
    """`node_nulls_grouping_keys` of these groups' nodes, read off what each
    outputs at stage 2."""
    return any(
        environment.pass_of(concept) is not None
        for gid in gids
        for address in attrs[gid].output_concepts
        if (concept := _concept_at(environment, address)) is not None
    )


def _projection_root_concepts(
    concepts: list[BuildConcept],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    addresses: set[str] = set()
    for concept in concepts:
        addresses.add(concept.address)
        # a span this group does not extend is the fact's own column
        # (`flight.code`): its dimension's key would only join the dimension
        if concept.address in environment.span_scope.declined:
            continue
        grain_components = _grain_components(concept)
        addresses.update(grain_components)
        # A property's keys identify the row it belongs to (address.city ->
        # address.id), so the dim scan needs them. But a self-grained identifier
        # (grain == {itself}) may carry keys that are a COARSER parent grain
        # (a fact's customer id keyed by the fact's line grain); expanding
        # those drags the fact into an otherwise pure dimension scan. Skip keys
        # for such identifiers.
        if grain_components != {concept.address}:
            addresses.update(concept.keys or set())
    # an aggregate is read at its own grain: a key finer than it (`site` under
    # a sum by `zone`) would read a summary's rows un-rolled
    rolled = [c for c in concepts if c.is_aggregate]
    named = {c.address for c in concepts}
    return [
        c
        for address in sorted(addresses)
        if (c := _concept_at(environment, address)) is not None
        and (
            address in named
            or not any(
                finer_than_grain(c, r.grain, environment.concepts) for r in rolled
            )
        )
    ]


def _fresh_final_root_projection(
    projected: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    conditions: BuildWhereClause | None,
    arm_local: bool,
) -> StrategyNode | None:
    node = plan_source(
        SourceRequest(
            outputs=projected,
            environment=environment,
            graph=graph,
            history=history,
            conditions=conditions,
            arm_local=arm_local,
        )
    )
    if node is None or conditions is None:
        return node
    # plan_source validates a conditioned request as COMPLETE when the plan
    # merely CARRIES the condition's row args (see `_conditions_met`'s
    # found-addresses clause), on the assumption that a later step applies the
    # WHERE. This re-slice has no such after-step, so an unapplied condition
    # silently vanishes (a NULL-enrichment row rides the FINAL merge back in).
    # Wrap unless the plan provably applies it.
    for existing in (node.conditions, node.preexisting_conditions):
        if existing is not None and condition_implies(existing, conditions.conditional):
            return node
    return SelectNode(
        output_concepts=node.output_concepts,
        input_concepts=node.output_concepts,
        environment=environment,
        parents=[node],
        conditions=conditions.conditional,
    )


def _distinct_projection(
    node: StrategyNode, concepts: list[BuildConcept], environment: BuildEnvironment
) -> StrategyNode:
    """`node` deduplicated to `concepts`, whole; itself when already there."""
    usable = {o.address for o in node.usable_outputs}
    outputs = unique([c for c in concepts if c.address in usable], "address")
    grain = set(node.grain.components) if node.grain else set()
    if not outputs or (grain and grain <= {c.address for c in outputs}):
        return node
    return _forced_dedup(node, outputs, environment)


def _filter_only_root_concepts(
    gid: str,
    group_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The bucket's filter-only WHERE args its projection lacks."""
    # A filter-only WHERE arg the SELECT never projects (a dim attribute
    # FD by this dim bucket's key) is not in `group_concepts`, so
    # `_root_atoms_satisfiable_from` would drop its atom and the fresh
    # re-source would lose the WHERE. When such an arg was peeled INTO
    # this bucket (a primary member), add it to the projection so
    # plan_source sources the dim table and applies the filter. It
    # isn't mandatory, so the FINAL merge selects only the outputs and
    # never leaks it. Restricted to bucket members so a
    # global-aggregate/cross-arm filter arg (handled as a hidden
    # cross-join input via `_filter_arg_parents`) is untouched.
    bucket_members = _own_members(attrs, gid)
    seen_group_addrs = {c.address for c in group_concepts}
    # A materialized aggregate's scan applies a WHERE finer than its grain
    # itself (`ConceptAttrs.scan_filtered`); projecting that filter column
    # would read the summary's rows at the filter's grain, un-rolled.
    rolled = [c for c in group_concepts if c.is_aggregate]
    return [
        c
        for address in sorted(
            arg.address
            for atom in _atoms_at(attrs, gid)
            for arg in atom.row_arguments
            if arg.address in bucket_members
        )
        if address not in seen_group_addrs
        and (c := _concept_at(environment, address)) is not None
        and not any(finer_than_grain(c, r.grain, environment.concepts) for r in rolled)
    ]


def _fresh_root_resource(
    gid: str,
    node: StrategyNode,
    group_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    root_request: RootRequest,
    graph: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> StrategyNode | None:
    """The root re-sourced over `group_concepts`, or None when `node`
    already answers it or an atom is one the scan cannot state."""
    root_atoms = _atoms_at(attrs, gid)
    satisfiable = _root_atoms_satisfiable_from(root_atoms, group_concepts)
    # The fresh re-source keeps the root group's own WHERE, and is
    # skipped when an atom is one the scan cannot state (its value
    # comes from a constraint parent): `node` alone applies it.
    # The root re-sources under the scope it was built under.
    with under_span_scope(environment, root_request.scope):
        # a region domain's rows are identified by its spans: a
        # rename it carries (`group_id as g`) adds no grain of its own
        projected = (
            unique(group_concepts, "address")
            if attrs[gid].extent_spans
            else _projection_root_concepts(group_concepts, environment)
        )
        request = RootRequest(
            frozenset(c.address for c in projected),
            where_of(satisfiable),
            environment.span_scope,
            preexisting=root_request.preexisting,
        )
        # Only a request the built node does not answer is planned:
        # the preserved keys and filter-only args widened it beyond
        # what the scan carries, or the scope moved.
        return (
            _fresh_final_root_projection(
                projected,
                environment,
                graph,
                history,
                request.conditions,
                arms_delivered,
            )
            if projected
            and len(satisfiable) == len(root_atoms)
            and not request.answered_by(node, root_request)
            else None
        )


def _wrap_root_for_merge(
    gid: str,
    node: StrategyNode,
    merge_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    projection_grain: frozenset[str],
    grouping_sibling: bool,
) -> list[StrategyNode]:
    if not attrs[gid].extent_spans:
        return _wrap_for_grain(
            node,
            merge_concepts,
            environment,
            projection_grain,
            dedup_orthogonal=grouping_sibling,
        )
    # A region's rows are identified by ALL its spans together:
    # bucketing the keys by natural grain would stitch each back
    # on its own and NULL the rest on the extension rows.
    wrapped = _distinct_projection(node, merge_concepts, environment)
    wrapped.region_spans = attrs[gid].extent_spans
    return [wrapped]


def _resourced_root_contributor(
    gid: str,
    node: StrategyNode,
    group_concepts: list[BuildConcept],
    projection_grain: frozenset[str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    root_request: RootRequest,
    graph: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
    grouping_sibling: bool,
) -> tuple[StrategyNode, list[StrategyNode]]:
    """A ROOT contributor to FINAL, re-sourced when the merge needs more of
    it than its build carries (preserved join keys, filter-only args), and
    wrapped to the grain the merge joins it at: the source and its wraps."""
    filter_only_concepts = _filter_only_root_concepts(
        gid, group_concepts, attrs, environment
    )
    group_concepts.extend(filter_only_concepts)
    fresh = _fresh_root_resource(
        gid,
        node,
        group_concepts,
        attrs,
        environment,
        root_request,
        graph,
        history,
        arms_delivered,
    )
    if fresh is not None:
        node = fresh
    # The filter-only args above exist so the scan can SOURCE and APPLY
    # the WHERE; they are not columns the merge consumes. Bucketing them
    # by natural grain shatters off a GroupNode at the filter's own grain
    # (`date_dim.date` -> {date_sk}) that projects nothing anyone reads,
    # and it shares no key with the real projection, so the merge
    # cross-joins it ON 1=1. The condition is already applied inside
    # `node`, so dropping them here loses nothing.
    merge_concepts = [c for c in group_concepts if c not in filter_only_concepts]
    wrapped = _wrap_root_for_merge(
        gid,
        node,
        merge_concepts,
        attrs,
        environment,
        projection_grain,
        grouping_sibling,
    )
    return node, wrapped


def _filters_on_region_rows(
    group: GroupAttrs, node: StrategyNode, filter_only: set[str]
) -> set[str]:
    """What FINAL's WHERE reads off a region domain: the row stream is NULL on
    the domain's rows, so a column deduplicated away here rejects them all."""
    if not group.extent_spans:
        return set()
    return filter_only & {o.address for o in node.usable_outputs}


def _resourced_final_roots(fa: _FinalAssembly) -> list[StrategyNode]:
    """The contributors as FINAL joins them, each at its declared identity.
    Only root scans are re-sourced and wrapped: their grain is the row-level
    source-table grain (often much wider than the merge wants), and a SELECT
    DISTINCT-style projection is always safe. Wrapping an intermediate
    aggregate is not: it would re-aggregate partial sums."""
    environment, plan, attrs = fa.environment, fa.plan, fa.attrs
    contributing = list(fa.per_group.keys())
    # A grouping-sets sibling suppresses the FINAL dedup (`_group_to_grain_if_
    # required` passes a subtotal-bearing merge through), so a row-grain leaf
    # contributor must dedup itself before the merge instead.
    grouping_sibling = _groups_null_grouping_keys(attrs, contributing, environment)
    parents: list[StrategyNode] = []
    for gid in contributing:
        node = fa.built[gid]
        if attrs[gid].derivation != Derivation.ROOT:
            parents.append(node)
            continue
        # a carried key, and the keys it pairs on, must survive the wrap:
        # grouping to a grain without one dedups it straight back out. An
        # authored relation's member pairs as authored, never as a column.
        carry = plan.carry_demands[gid] | (
            plan.keys_for(gid) - environment.all_scoped_join_group_members()
        )
        group_concepts = list(fa.per_group[gid])
        seen_group_concepts = {concept.address for concept in group_concepts}
        group_concepts.extend(
            c
            for address in sorted(
                carry
                | set(fa.extras.carried_by(gid))
                | _filters_on_region_rows(attrs[gid], node, fa.filter_only_addrs)
            )
            if (c := _concept_at(environment, address)) is not None
            and address not in seen_group_concepts
        )
        source, wraps = _resourced_root_contributor(
            gid,
            node,
            group_concepts,
            fa.final_merge_grain | carry,
            attrs,
            environment,
            fa.root_requests[gid],
            fa.graph,
            fa.history,
            fa.arms_delivered,
            grouping_sibling,
        )
        fa.origin.update((id(wrap), gid) for wrap in wraps)
        fa.projected.update(id(wrap) for wrap in wraps if wrap is not source)
        fa.wrapped.update(
            (id(wrap), frozenset(o.address for o in wrap.usable_outputs))
            for wrap in wraps
            if wrap is not source
        )
        parents.extend(wraps)
    return [
        (
            _at_declared_identity(
                parent,
                parents,
                attrs[side],
                plan.identity[side] | plan.keys_for(side),
                environment,
                fa.cover.owed(side) | fa.filter_only_addrs,
            )
            if (side := fa.origin.get(id(parent))) is not None
            else parent
        )
        for parent in parents
    ]


def _at_declared_identity(
    node: StrategyNode,
    siblings: list[StrategyNode],
    group: GroupAttrs,
    identity: frozenset[str],
    environment: BuildEnvironment,
    read: frozenset[str] | None = None,
) -> StrategyNode:
    """A row stream built off rows finer than the identity its group declares
    (a filter of an item attribute sourced off the sale lines), deduplicated
    to that identity when an independent sibling's rows are at that finer row
    key too: paired on the planned keys alone, each of the stream's rows would
    meet each of the sibling's. Its outputs are functions of the identity, so
    nothing is lost. `identity` holds the keys the plan pairs the stream on;
    `read`, what the FINAL reads off it (a column it carries for no reader,
    `city` on a filter by `species`, is no output).

    Both reads are of rows, not columns: the resolved grain follows the
    datasource each scan resolved to, which stage 2 does not choose."""
    if (
        group.derivation in GROUPING_DERIVATIONS
        or group.derivation == Derivation.ROWSET
        or group.extent_spans
    ):
        return node
    keys = identity - {ALL_ROWS_ADDRESS}
    if not keys or not keys <= {o.address for o in node.usable_outputs}:
        return node
    closure = strict_fd_closure(environment, keys)
    finer = _resolved_grain(node) - closure
    # a sibling the stream is built on, or built on it, holds the same rows
    sibling_rows = set().union(
        *(
            _resolved_grain(other)
            for other in siblings
            if other is not node
            and not _derives_from(node, other)
            and not _derives_from(other, node)
        )
    )
    outputs = set(group.output_concepts)
    if read is not None:
        outputs &= read
    if not finer & sibling_rows or not outputs <= closure:
        return node
    kept = [
        o
        for o in node.usable_outputs
        if o.address in closure or o.granularity == Granularity.SINGLE_ROW
    ]
    return _forced_dedup(node, kept, environment, closure)
