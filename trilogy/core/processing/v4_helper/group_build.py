"""Stage 3: each planned group built in order. A group's inputs and parents
are settled (`group_parents`, `group_merge`), its generator is called, and
the finished node is stamped with the region rows it holds."""

import logging
from collections.abc import Sequence
from dataclasses import replace as dc_replace

from trilogy.constants import MagicConstants, logger
from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    JoinType,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildComparison, BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing import plan_trace
from trilogy.core.processing.join_resolution import (
    PlannedPairs,
)
from trilogy.core.processing.nodes import (
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.nodes.base_node import (
    NodeJoin,
    region_reads,
)
from trilogy.core.processing.nodes.select_node_v2 import row_chain
from trilogy.utility import assume_unique, unique

from .condition_injection import (
    condition_row_args,
    has_existence_args,
)
from .constants import (
    AGGREGATING_DERIVATIONS,
    FINAL_NODE_ID,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    edge_kind,
    existence_predecessors,
    feeds_existence,
)
from .existence_wiring import _wire_existence
from .extent_ownership import aggregates_nothing_on
from .group_merge import _merge_parents
from .group_parents import _group_inputs, _shaped_parents
from .group_parts import (
    ParentBuild,
    RootRequest,
    _absent_regions,
    _GroupBuild,
    _GroupInputs,
    _unnested_addresses,
)
from .group_premerge import _pre_merge_parents
from .models import (
    ExtentOwnership,
    GroupAttrs,
)
from .parent_folds import _elide_single_parent_passthrough
from .planned_key_sides import _region_reads_by_side
from .projection import (
    satisfiable_outputs,
    widen_projection,
)
from .strategy_common import (
    _bridge_candidates,
    _concepts_at,
    _filter_intrinsic_pushdown_safe,
    _raise_if_unbuilt_group_owed,
    _select_addresses,
    _shown_by_statement,
    under_span_scope,
)


def _holder_read(
    request: RootRequest,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    root_requests: dict[str, RootRequest],
    built: dict[str, StrategyNode],
    environment: BuildEnvironment,
) -> StrategyNode | None:
    """A ROOT asking again what the holder of a span it reads answered, under
    a row WHERE: the holder's rows, filtered off the parent rendering the
    WHERE's arguments. Sourced afresh it would re-scan the holder's tables
    for the holder's own rows."""
    reads = request.scope.reads
    conditions = request.conditions
    if not reads or conditions is None or has_existence_args(conditions.conditional):
        return None
    for other, asked in root_requests.items():
        held = built[other].region_spans & reads
        if not held or asked != dc_replace(
            request,
            conditions=None,
            scope=dc_replace(request.scope, reads=reads - held, own=asked.scope.own),
        ):
            continue
        needed = request.outputs | {c.address for c in condition_row_args(conditions)}
        for parent in parents:
            if any(n.origin_group == other for n in row_chain(parent)) and (
                needed <= {c.address for c in parent.usable_outputs}
            ):
                return SelectNode(
                    input_concepts=list(parent.usable_outputs),
                    output_concepts=outputs,
                    environment=environment,
                    parents=[parent],
                    partial_concepts=[
                        c
                        for c in parent.partial_concepts
                        if c.address in request.outputs
                    ],
                    conditions=conditions.conditional,
                )
    return None


def _raise_on_discarded_parent_atoms(
    gid: str, parent_group_ids: set[str], attrs: dict[str, GroupAttrs]
) -> None:
    """A ROOT re-plans its rows from the datasources and reads no parent's
    node, so a WHERE atom placed on a parent and not on the ROOT itself would
    silently vanish. A parent's intrinsic filters (a recursive terminal, the
    set behind a derived membership) are re-sourced with its concept."""
    own = attrs[gid].condition_atoms
    for pgid in sorted(parent_group_ids):
        missing = [a for a in attrs[pgid].condition_atoms if a not in own]
        if missing:
            raise ValueError(
                f"[v4] ROOT {gid} would discard the WHERE atom(s) {missing} "
                f"placed on its parent {pgid}. This is a planner bug: the "
                "condition was placed on a group the ROOT does not read."
            )


def _held_by(attrs: dict[str, GroupAttrs], gid: str) -> frozenset[str]:
    ownership = attrs[FINAL_NODE_ID].extent_ownership
    return ownership.holders.get(gid, frozenset()) if ownership else frozenset()


def _parent_reads(
    group_graph: nx.DiGraph, built: dict[str, StrategyNode], gid: str
) -> frozenset[str]:
    """The region spans `gid`'s built parents read (`region_reads`): the
    holders' rows above it."""
    return frozenset().union(
        *(region_reads(built[p]) for p in group_graph.predecessors(gid) if p in built)
    )


def _spans_beside_domain(
    ownership: ExtentOwnership,
    gid: str,
    attrs: dict[str, GroupAttrs],
    group_graph: nx.DiGraph,
) -> frozenset[str]:
    """The spans a scan united with this domain below FINAL holds
    (`region_rows`): its rows meet the domain's there, not beside them."""
    return frozenset().union(
        *(
            ownership.holders.get(sibling, frozenset())
            for reader in group_graph.successors(gid)
            if attrs[reader].joined_rows
            for sibling in group_graph.predecessors(reader)
            if not attrs[sibling].extent_spans
        )
    )


def _group_span_scope(
    scope: SpanScope,
    ownership: ExtentOwnership,
    gid: str,
    attrs: dict[str, GroupAttrs],
    parent_reads: frozenset[str],
    group_graph: nx.DiGraph,
    environment: BuildEnvironment,
) -> SpanScope:
    """The scope a group builds under. A region domain is the FINAL's own
    rows and reads every holder, as its every reader sees it there; any other
    group holds every holder's span neither it nor a parent it is built from
    holds the rows of (`parent_reads`), and extends the ones it reads only
    where a merge joins their rows (`SpanScope.reads`). A lookup makes no row
    of the completions FINAL joins it onto (`_lookup_spans`)."""
    group = attrs[gid]
    if group.extent_spans:
        beside = _spans_beside_domain(ownership, gid, attrs, group_graph)
        return dc_replace(scope, held=scope.held | beside)
    own = ownership.holders.get(gid, frozenset())
    valued = _valued_spans(scope, group, environment)
    # a total's one row joins none on a span: no other group makes its rows
    held_spans = frozenset[str]() if _is_total_group(group) else ownership.held_spans
    return dc_replace(
        scope,
        held=scope.held | (held_spans - own - parent_reads - valued),
        reads=held_spans & parent_reads,
        own=own,
        unextended=_unextended(scope, attrs, gid, group_graph, valued)
        | absent_spans(group, scope.keyspace)
        | _lookup_spans(group_graph, group, gid, scope.keyspace),
        totalled=scope.totalled | valued,
    )


def _planned_reads(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    ownership: ExtentOwnership,
    gid: str,
) -> frozenset[str]:
    """`region_reads` of the node `gid` will build: the spans it is stamped
    with (`_stamp_region_rows`) and its parents' reads. A ROOT re-sources its
    rows, and a rowset boundary's reads are its own."""
    group = attrs[gid]
    held = group.extent_spans or ownership.holders.get(gid, frozenset())
    if group.derivation in (Derivation.ROOT, Derivation.ROWSET):
        return held
    return held.union(
        *(
            _planned_reads(group_graph, attrs, ownership, parent)
            for parent in group_graph.predecessors(gid)
        )
    )


def planned_span_scope(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> SpanScope:
    """The scope `gid` will build under, read before its parents are built."""
    ownership = attrs[FINAL_NODE_ID].extent_ownership or ExtentOwnership()
    parent_reads = frozenset[str]().union(
        *(
            _planned_reads(group_graph, attrs, ownership, parent)
            for parent in group_graph.predecessors(gid)
        )
    )
    return _group_span_scope(
        environment.span_scope,
        ownership,
        gid,
        attrs,
        parent_reads,
        group_graph,
        environment,
    )


def _is_total_group(group: GroupAttrs) -> bool:
    return group.derivation == Derivation.AGGREGATE and group.grain_components <= {
        ALL_ROWS_ADDRESS
    }


def _unextended(
    scope: SpanScope,
    attrs: dict[str, GroupAttrs],
    gid: str,
    group_graph: nx.DiGraph,
    valued: frozenset[str],
) -> frozenset[str]:
    """The statement's, less what a total counts for a group only totals read.
    One the rows read too stays theirs, and the total reads a slice of its own
    (`group_parent_slices._counted_spans`)."""
    if not scope.totalled:
        return scope.unextended
    if _feeds_rows(gid, attrs, group_graph):
        return scope.unextended - (scope.totalled & valued)
    return scope.unextended - scope.totalled


def _valued_spans(
    scope: SpanScope, group: GroupAttrs, environment: BuildEnvironment
) -> frozenset[str]:
    """The spans whose missing members a WHERE's aggregate has a value for:
    `sum(coalesce(x, 9)) by city` is 9 for the city with no trees, not the 0
    or NULL its absence reads as. The rows join it on that key, so a member
    they lack adds none."""
    if not group.is_condition or group.derivation != Derivation.AGGREGATE:
        return frozenset()
    tested = [
        concept
        for member in group.primary_members
        if (concept := environment.concepts.get(member)) is not None
    ]
    return frozenset().union(
        *(
            region.spans
            for region in scope.keyspace.live_regions
            for concept in tested
            if region.has_own_rows
            and not aggregates_nothing_on(concept, region, scope.keyspace, environment)
        )
    )


def _feeds_rows(
    gid: str, attrs: dict[str, GroupAttrs], group_graph: nx.DiGraph
) -> bool:
    if gid == FINAL_NODE_ID or _is_total_group(attrs[gid]):
        return gid == FINAL_NODE_ID
    return any(_feeds_rows(g, attrs, group_graph) for g in group_graph.successors(gid))


def _lookup_spans(
    group_graph: nx.DiGraph, group: GroupAttrs, gid: str, keyspace: Keyspace
) -> frozenset[str]:
    """The completion-kept spans a lookup (a ROOT group only FINAL reads)
    carries. FINAL joins its partial source onto rows that already hold every
    member, so the lookup does not complete the source against the complete
    one itself (`customers LEFT JOIN notes`)."""
    kept = keyspace.completion_kept_spans
    if (
        not kept
        or group.derivation != Derivation.ROOT
        or not set(group_graph.successors(gid)) <= {FINAL_NODE_ID}
    ):
        return frozenset()
    return kept & set(group.members)


def absent_spans(group: GroupAttrs, keyspace: Keyspace) -> frozenset[str]:
    """The spans of each live region none of a grouping's values is defined on
    (`group(seats) by id` beside a model no flight reaches). Its padded rows
    are NULL on every key it groups by, so grouping them makes one NULL group
    of every extension member's values, which a reader pairing back on the key
    null-safely reads as theirs. Such a group pads none of them, whoever owns
    the extent, and its slice of a padding ROOT leaves the `~` that pads them
    out (`_absent_padding_spans`)."""
    if group.derivation != Derivation.GROUP_TO or not group.primary_members:
        return frozenset()
    return frozenset().union(*(r.spans for r in _absent_regions(group, keyspace)))


def _union_arm_parents(
    parent_builds: list[ParentBuild],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    needed: set[str],
    group_graph: nx.DiGraph,
    built: dict[str, StrategyNode],
    candidates: Sequence[str],
) -> list[StrategyNode]:
    """One parent per union arm. Arms stack, so parents merge only WITHIN an
    arm scope (a key scan beside a constant feeding the same arm), never
    across arms: two arms share no key and their join would be a cross
    product. Arm scopes are the parent groups' labels (see `union_arms`)."""
    by_arm: dict[str, list[StrategyNode]] = {}
    for parent in parent_builds:
        by_arm.setdefault(attrs[parent.group_id].label, []).append(parent.node)
    origin = {id(parent.node): parent.group_id for parent in parent_builds}
    arms: list[StrategyNode] = []
    for arm_parents in by_arm.values():
        arms.extend(
            _pre_merge_parents(
                arm_parents,
                environment,
                _region_reads_by_side(group_graph, attrs, arm_parents, origin),
                needed=needed,
                group_graph=group_graph,
                built=built,
                candidates=candidates,
            )
        )
    return arms


def _distinct_rows(node: StrategyNode, elements: set[str]) -> StrategyNode:
    """`node`'s rows, once each, when they carry the expanded rows' columns
    beside the element: joined as a filter, a repeated element would repeat
    every row it matches (`Unnest.self_join_squares`). Elements alone (a
    literal `unnest([...])`) are the rows themselves, repeats included."""
    outputs = list(node.output_concepts)
    if {c.address for c in outputs} <= elements:
        return node
    return GroupNode(
        output_concepts=outputs,
        input_concepts=outputs,
        environment=node.environment,
        parents=[node],
        force_group=True,
    )


def _join_element_filters(
    node: StrategyNode, filters: list[StrategyNode], environment: BuildEnvironment
) -> StrategyNode:
    """Join each element filter after the unnest `node`, on the element and
    the expanded rows' columns it carries (an element is read on its row)."""
    # the filter join hides the expanded rows from a later widening,
    # so the expansion carries its parents' columns up front
    expanded = [
        o
        for parent in node.parents
        for o in parent.output_concepts
        if o.address not in parent.hidden_concepts
    ]
    widen_projection(node, expanded)
    elements = _unnested_addresses(node)
    keys = frozenset(elements | {o.address for o in expanded})
    distinct = [_distinct_rows(f, elements) for f in filters]
    return MergeNode(
        input_concepts=node.output_concepts
        + [o for f in filters for o in f.output_concepts],
        output_concepts=node.output_concepts,
        environment=environment,
        parents=[node, *distinct],
        force_join_type=JoinType.INNER,
        planned_pairs=PlannedPairs.star(node, [(f, keys) for f in distinct]),
    )


def _with_null_members(
    node: StrategyNode,
    spans: frozenset[str],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> StrategyNode:
    """The domain's rows beside the NULL member of each `?` span: the rows of
    every source binding the span `?` where it is NULL, one each, FULL-joined
    on the span (they match no dimension row). The member rides the domain
    as a value NULL, so its join back pairs null-safely with the fact's rows
    keyed on it (`get_modifiers`); `_distinct_projection` above folds the
    members into one row."""
    joins: list[NodeJoin] = []
    parents: list[StrategyNode] = [node]
    for span in sorted(spans):
        key = environment.concepts[span]
        for datasource in datasources:
            if not any(
                key.equivalent_addresses & nc.equivalent_addresses
                for nc in datasource.nullable_concepts
            ):
                continue
            member = SelectNode(
                input_concepts=[key],
                output_concepts=[key],
                environment=environment,
                datasource=datasource,
                nullable_concepts=[key],
                force_group=True,
                conditions=BuildComparison(
                    left=key, right=MagicConstants.NULL, operator=ComparisonOperator.IS
                ),
            )
            joins.append(
                NodeJoin(
                    right=member, join_type=JoinType.FULL, left=node, concepts=[key]
                )
            )
            parents.append(member)
    if len(parents) == 1:
        return node
    return MergeNode(
        input_concepts=list(node.output_concepts),
        output_concepts=list(node.output_concepts),
        environment=environment,
        parents=parents,
        node_joins=joins,
        partial_concepts=list(node.partial_concepts),
        nullable_concepts=[environment.concepts[span] for span in sorted(spans)],
    )


def _ordered_select_addresses(a: GroupAttrs) -> tuple[str, ...]:
    """What a group selects. A boundary group's outputs can carry ANOTHER
    rowset's handles (a deferred WHERE's args exposed through a scoped
    relation). `resolve_rowset` plans the rowset of the first handle it sees,
    so a boundary's OWN handles (its primary members) come first and a foreign
    condition-arg handle can't hijack it. Permanent: a body is a statement
    planned in its own scope, so the boundary can never take a foreign handle
    from a parent."""
    select_addrs = _select_addresses(a)
    if a.derivation != Derivation.ROWSET:
        return select_addrs
    primary = set(a.primary_members)
    return (
        *(addr for addr in select_addrs if addr in primary),
        *(addr for addr in select_addrs if addr not in primary),
    )


def _answered_request(
    gid: str,
    request: RootRequest | None,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    ctx: _GroupBuild,
) -> StrategyNode | None:
    """A ROOT request another group already answered: a twin that asked it
    (the same root in two phases), or a holder whose rows it reads. The region
    contract is the group's, not the request's: a twin's copy would carry the
    twin's region marker."""
    if request is None:
        return None
    a = ctx.attrs[gid]
    twin = next(
        (
            other
            for other, asked in ctx.root_requests.items()
            if asked == request and ctx.attrs[other].extent_spans == a.extent_spans
        ),
        None,
    )
    if twin is not None:
        node = ctx.built[twin].copy()
        node.origin_group = gid
        logger.info(f"[v4] built {gid} reads {twin}: the same ROOT request")
        return node
    if a.extent_spans:
        return None
    held = _holder_read(
        request, outputs, parents, ctx.root_requests, ctx.built, ctx.environment
    )
    if held is not None:
        held.origin_group = gid
        logger.info(f"[v4] built {gid} reads the holder's rows")
    return held


def _stamp_region_rows(
    node: StrategyNode, gid: str, select_addrs: Sequence[str], ctx: _GroupBuild
) -> StrategyNode:
    """The region contract: a domain's node holds the region's own rows, and
    a lone source holds its region's rows as a domain does (its readers read
    them off it, `_parent_reads`)."""
    a = ctx.attrs[gid]
    if not a.extent_spans:
        if held := _held_by(ctx.attrs, gid):
            node.region_spans = held
        return node
    if a.derivation == Derivation.ROWSET:
        # a boundary's rows are the body's (a sold item once per sale line,
        # its grain claim notwithstanding); the domain's are the region's own
        # members, once each
        members = [o for o in node.output_concepts if o.address in select_addrs]
        node = GroupNode(
            output_concepts=members,
            input_concepts=members,
            environment=ctx.environment,
            parents=[node],
            partial_concepts=list(node.partial_concepts),
            force_group=True,
        )
    if a.null_member_spans:
        node = _with_null_members(
            node, a.null_member_spans, ctx.environment, ctx.g.scope.datasources
        )
    node.region_spans = a.extent_spans
    return node


def _generated_group_node(
    inputs: _GroupInputs,
    ctx: _GroupBuild,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    condition_for_generator: BuildWhereClause | None,
    at_grain: bool,
    element_filters: list[StrategyNode],
) -> StrategyNode | None:
    """The generator's node for the group, or the answer another group's
    ROOT request already holds; a ROOT's request is kept once answered."""
    from trilogy.core.processing.v4_node_generators import build_node  # cycle

    gid, a, derivation = inputs.gid, inputs.a, inputs.derivation
    environment, mandatory_list = ctx.environment, ctx.mandatory_list
    # The same root in two phases (the d1 twin feeding the condition-phase
    # aggregates) asks the same question when the WHERE placed on each is
    # the same; the second reads the first's answer.
    unfolded = ctx.readers
    arm_local = ctx.arms_delivered
    request = (
        RootRequest(
            frozenset(c.address for c in outputs),
            condition_for_generator,
            environment.span_scope,
            inputs.preexisting,
            arm_local,
        )
        if derivation == Derivation.ROOT
        else None
    )
    node = _answered_request(gid, request, outputs, parents, ctx)
    if node is None:
        if derivation == Derivation.ROOT:
            _raise_on_discarded_parent_atoms(gid, inputs.parent_group_ids, ctx.attrs)
        node = build_node(
            derivation=derivation,
            outputs=outputs,
            parents=parents,
            environment=environment,
            conditions=condition_for_generator,
            preexisting_conditions=inputs.preexisting,
            intrinsic_filter_pushdown=_filter_intrinsic_pushdown_safe(
                unfolded.group_graph,
                unfolded.attrs,
                gid,
                outputs,
                mandatory_list,
                environment,
            ),
            set_filter_pushdown=_shown_by_statement(mandatory_list, environment),
            existence_source=gid not in ctx.value_forms
            and _read_as_set(
                unfolded.group_graph, unfolded.group_edges, unfolded.attrs, gid
            ),
            collapse_to_grain=all(
                unfolded.attrs[succ].derivation != Derivation.AGGREGATE
                for succ in unfolded.group_graph.successors(gid)
            ),
            grain_keys=a.grain_components,
            complete_partials=ctx.complete_partials,
            history=ctx.history,
            g=ctx.g,
            staged_conditions=ctx.staged_conditions,
            depth=ctx.depth,
            arm_local=arm_local,
        )
        if node is not None and derivation == Derivation.AGGREGATE:
            node.distinct_counts = frozenset(a.aggregate_distinct_addrs)
            if at_grain:
                node.at_grain_aggregates = frozenset(
                    c.address
                    for c in outputs
                    if c.address in inputs.primary_addrs and c.is_aggregate
                )
        if node is not None and element_filters:
            node = _join_element_filters(node, element_filters, environment)
    # a generator may hand back a parent's node; that one keeps its group
    if node is not None and node.origin_group is None:
        node.origin_group = gid
    if node is not None and request is not None:
        ctx.root_requests[gid] = request
    return node


def _trace_group_build(
    inputs: _GroupInputs,
    ctx: _GroupBuild,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    node: StrategyNode | None,
) -> None:
    gid, derivation = inputs.gid, inputs.derivation
    if logger.isEnabledFor(logging.INFO):
        logger.info(
            f"[v4] built {gid} derivation={derivation} "
            f"outputs={[o.address for o in outputs]} "
            f"parents={[type(p).__name__ for p in parents]} "
            f"-> {type(node).__name__ if node else None}"
        )
    if not plan_trace.active():
        return
    value_form = gid in ctx.value_forms
    carry_demands = inputs.carry_demands
    plan_trace.record(
        f"built {gid}" + (" (value form)" if value_form else ""),
        plan_trace.NodeBuiltStep(
            group=gid,
            derivation=derivation.value,
            attrs=plan_trace.jsonable(inputs.a),
            outputs=plan_trace.addresses(outputs),
            needed=sorted(inputs.needed),
            atoms=[plan_trace.expression(atom) for atom in inputs.atoms],
            preexisting=plan_trace.expression(inputs.preexisting),
            parent_groups=sorted(inputs.parent_group_ids),
            join_keys=sorted(
                frozenset().union(
                    *(
                        carry_demands.get(g, frozenset())
                        for g in inputs.parent_group_ids
                    )
                )
            ),
            span_scope=plan_trace.span_scope(ctx.environment.span_scope),
            node=plan_trace.strategy_node(node),
            value_form=value_form,
        ),
    )


def _lack_the_unnamed(node: StrategyNode, group: GroupAttrs) -> None:
    """An aggregate of a key's members lacks the group naming none."""
    key = group.member_key
    if key is not None and key.address in {c.address for c in node.output_concepts}:
        node.partial_concepts = unique([*node.partial_concepts, key], "address")
        node.rebuild_cache()


def _finished_group_node(
    inputs: _GroupInputs, ctx: _GroupBuild, node: StrategyNode
) -> StrategyNode:
    gid = inputs.gid
    node = _stamp_region_rows(node, gid, inputs.select_addrs, ctx)
    _lack_the_unnamed(node, inputs.a)
    # Elide here, not only in the tree pass: consumers take their own copy
    # of this node, so a passthrough left standing becomes the SHARED
    # parent two single-column consumers each regroup over, and the merge
    # above them has no key to pair on (union-TVF arm outputs split into a
    # cross join).
    node = _elide_single_parent_passthrough(node)
    # The subtree walk lands the wiring on whichever node emits the WHERE
    # referencing the IN-RHS concept (the peeled SelectNode wrapper for an
    # aggregating derivation, not the GroupNode above it).
    _wire_existence(
        node,
        ctx.built,
        ctx.feeder_cache,
        preferred=existence_predecessors(ctx.group_graph, ctx.group_edges, gid),
        select_phase=not inputs.a.is_condition,
    )
    return node


def _own_merge(
    parents: list[StrategyNode], parent_builds: list[ParentBuild]
) -> MergeNode | None:
    """The merge a group built of its parents, which no other group reads."""
    if len(parents) != 1 or any(parents[0] is b.node for b in parent_builds):
        return None
    return parents[0] if isinstance(parents[0], MergeNode) else None


def _keep_rejected_rows(
    parents: list[StrategyNode], parent_builds: list[ParentBuild]
) -> None:
    """The rows a scalar hands FINAL past the filter its aggregates apply."""
    merge = _own_merge(parents, parent_builds)
    if merge is not None:
        merge.force_join_type = JoinType.LEFT_OUTER
        merge.rebuild_cache()


def _filtered_on_merge(
    condition: BuildWhereClause | None,
    parents: list[StrategyNode],
    parent_builds: list[ParentBuild],
) -> BuildWhereClause | None:
    """Apply a scalar's own filter on the merge of its parents, whose joins read
    it: the rows it rejects pair with none of an aggregate over the rows it
    keeps. Returns what is left to apply."""
    merge = _own_merge(parents, parent_builds)
    if (
        condition is None
        or merge is None
        or merge.conditions is not None
        or has_existence_args(condition.conditional)
        or not {c.address for c in condition_row_args(condition)}
        <= {c.address for c in merge.usable_outputs}
    ):
        return condition
    merge.conditions = condition.conditional
    merge.rebuild_cache()
    return None


def _build_group(gid: str, ctx: _GroupBuild) -> StrategyNode | None:
    """Build one group of the plan with explicit parent nodes, under the
    group's span scope. None when it builds nothing (`ctx.unbuilt` says what
    it owed)."""
    attrs, environment = ctx.attrs, ctx.environment
    a = attrs[gid]
    # Only the FINAL sink carries a None derivation, and it is skipped above.
    assert a.derivation is not None
    derivation = a.derivation
    select_addrs = _ordered_select_addresses(a)
    outputs = _concepts_at(environment, select_addrs)
    if not outputs:
        ctx.unbuilt[gid] = outputs
        return None
    inputs, outputs = _group_inputs(gid, ctx, derivation, select_addrs, outputs)
    inputs = _without_condition_twins(inputs, attrs)
    candidates = _bridge_candidates(
        ctx.group_graph, ctx.group_edges, attrs, ctx.planned, gid
    )
    element_filters: list[StrategyNode] = []
    if derivation == Derivation.UNION:
        parents = _union_arm_parents(
            inputs.parent_builds,
            attrs,
            environment,
            inputs.needed,
            ctx.group_graph,
            ctx.built,
            candidates,
        )
    else:
        parents, element_filters, outputs = _merge_parents(
            gid,
            ctx,
            inputs.parent_builds,
            outputs,
            inputs.needed,
            inputs.atoms,
            inputs.carry_demands,
            candidates,
        )
    # ROOT scans source columns from datasources directly, not from their
    # group-graph predecessors. A `constraint`-edge predecessor (e.g. a
    # d1 aggregate feeding a HAVING-style filter on this root) is real
    # row-flow at SQL time (INNER JOIN to apply the filter) but doesn't
    # supply the root's primary scan columns. Pruning by parent outputs
    # there would strip every requested column and the root would never
    # build.
    if derivation not in (Derivation.ROOT, Derivation.UNNEST):
        wanted = outputs
        outputs = satisfiable_outputs(
            outputs,
            parents,
            environment.partial_sources,
            boundary=derivation == Derivation.ROWSET,
        )
        if not outputs:
            ctx.unbuilt[gid] = wanted
            return None
    outputs, parents, condition, at_grain = _shaped_parents(
        inputs, ctx, outputs, parents
    )
    if derivation == Derivation.BASIC:
        condition = _filtered_on_merge(condition, parents, inputs.parent_builds)
        if ctx.attrs[gid].keeps_rejected_rows:
            _keep_rejected_rows(parents, inputs.parent_builds)
    node = _generated_group_node(
        inputs, ctx, outputs, parents, condition, at_grain, element_filters
    )
    _trace_group_build(inputs, ctx, outputs, parents, node)
    if node is None:
        ctx.unbuilt[gid] = outputs
        return None
    return _finished_group_node(inputs, ctx, node)


def _build_groups(
    ctx: _GroupBuild,
    order: list[str],
    plan_scope: SpanScope,
    ownership: ExtentOwnership,
) -> None:
    """Builds every planned group in order into `ctx.built`."""
    group_graph, group_edges, attrs = ctx.group_graph, ctx.group_edges, ctx.attrs
    built, unbuilt = ctx.built, ctx.unbuilt
    for gid in order:
        if gid == FINAL_NODE_ID or gid in ctx.folds.inlined:
            continue
        plan_trace.set_context(gid)
        # a reader built without a parent that owed it rows fails on the
        # missing rows, not on the parent (a keyless join, say): raise the
        # cause, which `_search_concepts` falls back from
        _raise_if_unbuilt_group_owed(
            group_graph,
            attrs,
            built,
            {p: unbuilt[p] for p in group_graph.predecessors(gid) if p in unbuilt},
        )
        # Scope the group's extent routing over its whole build, including the
        # consumer-side re-sources `_parent_nodes_for` plans below.
        with under_span_scope(
            ctx.environment,
            _group_span_scope(
                plan_scope,
                ownership,
                gid,
                attrs,
                _parent_reads(group_graph, built, gid),
                group_graph,
                ctx.environment,
            ),
        ):
            node = _build_group(gid, ctx)
            if node is not None and _set_read_as_value(
                group_graph, group_edges, attrs, gid
            ):
                ctx.feeder_cache.sets[gid] = node
                ctx.value_forms.add(gid)
                node = _build_group(gid, ctx) or node
        if node is not None:
            built[gid] = node


def _set_read_as_value(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> bool:
    """A filter feeding a set that another group, FINAL included, also reads
    as a value (`count(tree_id ? c)` beside `tree_id in (tree_id ? c)`): the
    set is the rows `c` keeps, the value a CASE over every row."""
    return (
        attrs[gid].derivation == Derivation.FILTER
        and feeds_existence(group_graph, group_edges, gid)
        and any(
            edge_kind(group_edges, gid, succ) != EdgeKind.EXISTENCE
            for succ in group_graph.successors(gid)
        )
    )


def _read_as_set(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> bool:
    """Whether a group feeds a set and nothing reads its values. A set whose
    EXISTENCE edge was dropped (its consumer reaches it by lineage) is read
    by FINAL's membership only: built as a CASE stream, the rows its
    condition rejects would add NULL members (`Filters.set_holds_kept_rows`)."""
    if feeds_existence(group_graph, group_edges, gid):
        return True
    if not attrs[gid].feeds_set_past_lineage:
        return False
    if set(group_graph.successors(gid)) != {FINAL_NODE_ID}:
        return False
    final = attrs[FINAL_NODE_ID]
    read = set(final.final_contract.output_addresses if final.final_contract else ())
    read |= {c.address for atom in final.condition_atoms for c in atom.row_arguments}
    return not read & set(attrs[gid].output_concepts)


def _recomputed_twins(attrs: dict[str, GroupAttrs]) -> frozenset[str]:
    """Values a condition-phase group holds over every row that a select-phase
    aggregate recomputes over the kept rows (`final_cover._same_rows`); one a
    gate reads is the gate's own input, not a twin."""
    gated = {
        c.address
        for o in attrs.values()
        for atom in o.condition_atoms
        for c in atom.row_arguments
    }
    held = {
        m
        for o in attrs.values()
        if o.depth_label == DepthLabel.D1
        for m in o.output_concepts
        if m not in gated
    }
    return frozenset(
        m
        for o in attrs.values()
        if o.derivation in AGGREGATING_DERIVATIONS and o.depth_label != DepthLabel.D1
        for m in o.primary_members
        if m in held and m not in o.twin_reused
    )


def _without_condition_twins(
    inputs: _GroupInputs, attrs: dict[str, GroupAttrs]
) -> _GroupInputs:
    """A select-phase group joined to a condition-phase one for a gate reads
    its values too; one a select-phase aggregate recomputes over the kept rows
    is not that parent's to supply, or the reader takes the every-row value
    (`Filters.condition_twin_reads_other_rows`)."""
    if inputs.a.depth_label == DepthLabel.D1:
        return inputs
    twins = _recomputed_twins(attrs)
    builds: list[ParentBuild] = []
    for build in inputs.parent_builds:
        node = build.node
        if attrs[build.group_id].depth_label == DepthLabel.D1 and any(
            c.address in twins for c in node.output_concepts
        ):
            node = node.copy().set_output_concepts(
                assume_unique(
                    [c for c in node.output_concepts if c.address not in twins]
                )
            )
        builds.append(ParentBuild(build.group_id, node))
    return dc_replace(inputs, parent_builds=builds)
