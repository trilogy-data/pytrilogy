"""A group's inputs and its parents as its generator reads them: the parent
node chosen for each consumer, repeated aggregate inputs deduplicated at
their grain, window rows at grain and first-row reads."""

from collections.abc import (
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from dataclasses import replace as dc_replace
from typing import cast

from trilogy.core import graph as nx
from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    FunctionType,
    Granularity,
    Ordering,
    Purpose,
    WindowType,
)
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build import (
    BuildAggregateWrapper,
    BuildCaseWhen,
    BuildComparison,
    BuildConcept,
    BuildExpr,
    BuildFilterItem,
    BuildFunction,
    BuildGrain,
    BuildNumberingWindowItem,
    BuildOrderItem,
    BuildWhereClause,
    generate_concept_name,
)
from trilogy.core.models.build_environment import BuildEnvironment, SpanScope
from trilogy.core.models.core import arg_to_datatype
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.aggregate_rollup import (
    pending_rollups,
    sourced_arguments,
    sourced_function_arguments,
)
from trilogy.core.processing.condition_utility import (
    where_of,
)
from trilogy.core.processing.functional_dependency import (
    build_fd_determines_all,
    strict_fd_closure,
    strict_fd_determines,
    strict_fd_determines_all,
)
from trilogy.core.processing.join_key_groups import (
    axis_scalar_reads,
)
from trilogy.core.processing.nodes import (
    FilterNode,
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
    WindowNode,
)
from trilogy.core.processing.nodes.base_node import (
    readable_outputs,
)
from trilogy.utility import unique

from .concept_graph_base import _statement_scoped_relation_members
from .concept_graph_grains import (
    _function_of,
    _relation_mates,
)
from .constants import (
    AGGREGATING_DERIVATIONS,
    GROUPING_DERIVATIONS,
    REPEAT_BLIND_AGGREGATES,
    ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS,
)
from .edges import (
    EdgeMap,
)
from .existence_wiring import (
    _CleanFeederCache,
    _wire_existence,
)
from .extent_ownership import takes_a_value_on_padding
from .grain_contract import (
    _dedup_to_targets,
    _filtered_rows,
    _input_contract_carry_demands,
)
from .group_demand import (
    _group_needed,
    _group_outputs_and_atoms,
)
from .group_graph_base import read_row_parents
from .group_parts import (
    ParentBuild,
    RootRequest,
    _absent_regions,
    _GroupBuild,
    _GroupInputs,
    _project_basic_aggregate_inputs,
    _strict_leaf_subset_binds,
    _unnested_addresses,
)
from .history import V4History
from .models import (
    GroupAttrs,
    pairing_keys,
)
from .placement_base import accumulated_atoms_above
from .planned_keys import (
    _group_region_reads,
    _may_cover,
    _row_source_parents,
    _subtree_pinned_addresses,
)
from .projection import (
    concept_satisfiable,
    lineage_crosses_row_shape_barrier,
    renderable_addresses,
    widen_projection,
)
from .strategy_common import (
    _concept_at,
    _concepts_at,
    _leaf_datasources,
    _one_entity_beside_paired_facts,
    _output_addresses,
    _row_argument_addresses,
    _row_lineage_closure,
    under_span_scope,
)


def _valued_on_another_fact(
    members: Sequence[str], environment: BuildEnvironment
) -> bool:
    """A row derivation that takes a value where its own keys are absent
    (`case when amount > 6 ... else 'small'`), under a plan whose rows only a
    join of facts holds: no single source witnesses them, so the shared scan
    pads each fact's keys on the other's rows. It is computed on a slice of its
    own fact, before that padding."""
    keyspace = environment.span_scope.keyspace
    if not keyspace.rows_pair_facts:
        return False
    return any(
        takes_a_value_on_padding(
            m,
            keyspace.row_absent(keyspace.keys_of(m)),
            keyspace,
            environment,
        )
        for m in members
    )


def _reads_only_merged_attributes(
    members: Sequence[str], environment: BuildEnvironment
) -> bool:
    """A row derivation of merged attributes alone (`s_year + 1` under `union
    join w_year = s_year`) is a value of the attribute: computed on a slice of
    it, never on the rows that pair the arms."""
    concepts = [environment.concepts.get(m) for m in members]
    return bool(concepts) and all(
        c is not None and axis_scalar_reads(c, environment) for c in concepts
    )


def _drops_relation_side(
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    pgid: str,
    node: StrategyNode,
    other_pgid: str,
    other: StrategyNode,
) -> bool:
    """A WHERE gate over a rowset boundary's rows stands in for it only
    holding the boundary's join keys: one keyed by `t.city` pairs with no
    other side of `t.k = r.k`, and in `t`'s place it was crossed with `r` on
    nothing (`Rowsets.gate_keeps_its_relation`). A key's mate in a group that
    does not coalesce (`subset`, `merge`) is the key on every row, so a gate
    keyed by `t.k` holds `r.k` too; a `union` mate is NULL on the other
    side's rows. A key the gate carries beside its grain holds only where
    that grain determines the rowset's rows: `max(r.v0) by r.species` does
    not hold `r.tree_form` over rows keyed by `r.v0` too (135559)."""
    if (
        attrs[pgid].derivation != Derivation.ROWSET
        or not attrs[other_pgid].is_condition
    ):
        return False
    names = environment.rowsets_of(c.address for c in node.output_concepts)
    keys = environment.rowset_relation_keys(names)
    grain = set(attrs[other_pgid].grain_components) | other.resolve().grain.components
    held = grain
    if strict_fd_determines_all(environment, grain, node.resolve().grain.components):
        held = grain | {c.address for c in other.output_concepts}
    return bool(keys) and not _held_keys(environment, keys) & held


def _held_keys(environment: BuildEnvironment, keys: set[str]) -> set[str]:
    coalescing = environment.domain_graph.coalescing_relation_members()
    held = set(keys)
    for group in environment.scoped_join_relations():
        if group & keys and not group & coalescing:
            held |= group
    return held


def _parent_candidates(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    gid: str,
    aggregate_inputs: Sequence[str],
) -> list[tuple[str, StrategyNode]]:
    """`gid`'s built row parents; an aggregate's are the inputs it reads."""
    candidates: list[tuple[str, StrategyNode]] = []
    # Existence-kind edges feed a subselect, not the row stream;
    # `_wire_existence` wires them as side-channel parents post-build.
    for pgid in read_row_parents(group_graph, group_edges, attrs, gid):
        node = built.get(pgid)
        if node is not None:
            candidates.append((pgid, node))

    if attrs[gid].derivation == Derivation.AGGREGATE:
        candidates = [(pgid, built[pgid]) for pgid in aggregate_inputs if pgid in built]
    elif attrs[gid].inlined_members:
        raise ValueError(
            f"[v4] {gid} was planned to be computed inline along with "
            f"{list(attrs[gid].inlined_members)}, but is built. This is a "
            "planner bug."
        )
    return candidates


def _slices_roots(consumer: GroupAttrs, environment: BuildEnvironment) -> bool:
    # an unnest repeats its parent's rows, and its readers pair with it on
    # them: a slice of the list alone pairs on nothing
    return consumer.derivation != Derivation.UNNEST and (
        consumer.derivation in GROUPING_DERIVATIONS
        or _valued_on_another_fact(consumer.primary_members, environment)
        or _reads_only_merged_attributes(consumer.primary_members, environment)
        or _one_entity_beside_paired_facts(consumer.primary_members, environment)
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


def _provides(reads: _ParentReads, pgid: str, node: StrategyNode) -> set[str]:
    if isinstance(node, FilterNode) and node.conditions is not None:
        return set(reads.attrs[pgid].primary_members) & reads.needed
    return {
        address
        for o in node.output_concepts
        for address in (o.address, *(set(o.pseudonyms) & reads.spelled_only))
        if address in reads.needed
    }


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
    solid: bool,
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
    # of a parent that pads would group the padding and pair it back
    # null-safely (`_slice_scope`)
    # an aggregate's input slice may read one coalescing arm's rows
    arm_local = (
        reads.arms_delivered or reads.consumer.derivation == Derivation.AGGREGATE
    )
    return RootRequest(
        frozenset(slice_addresses),
        conditions,
        (
            _slice_scope(asked.scope, absent)
            if solid and asked
            else asked.scope if asked else reads.environment.span_scope
        ),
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
    # a planned region domain is read as built: a re-sourced slice is a fresh scan
    # holding no region, so the aggregate would compute its row-stream
    # arguments over the padded merge (`count(status)` counted the
    # customer with no order once the slice stopped hitting a stale cache)
    if _group_region_reads(reads.group_graph, attrs, pgid):
        return node.copy()
    parent_outputs = {concept.address for concept in node.output_concepts}
    slice_addresses = _slice_addresses(reads, parent_outputs)
    if not slice_addresses or slice_addresses == parent_outputs:
        return node.copy()
    carries_wrong_side = _carries_wrong_side(reads, parent_outputs - slice_addresses)
    slice_demand = slice_addresses | _row_argument_addresses(
        attrs[pgid].condition_atoms
    )
    asked = reads.root_requests.get(pgid)
    # a reader none of whose values exists on a region the parent pads
    # through a witness's own `~` reads a slice that pads none of it,
    # whatever it prunes
    absent = _absent_witness_spans(reads.consumer, environment.span_scope.keyspace)
    solid = (
        asked is not None
        and bool(absent - asked.scope.declined)
        and _pads_keys(node, reads.consumer)
    )
    # Adopt a narrower rebuild only when it strictly prunes the source set
    # (drops a join the slice no longer spans), or sheds a wrong side
    # (`_carries_wrong_side`). Otherwise re-deriving the same conditioned join
    # just to carry fewer columns is pure CTE duplication: share the
    # already-built ROOT and let column projection narrow it.
    if not (
        carries_wrong_side or solid or _strict_leaf_subset_binds(node, slice_demand)
    ):
        return node.copy()
    request = _slice_request(reads, pgid, slice_addresses, asked, absent, solid)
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
        or set(_leaf_datasources(sliced)) < set(_leaf_datasources(node))
    ):
        return node.copy()
    return sliced


def _covers(
    reads: _ParentReads,
    gid: str,
    covered: tuple[str, StrategyNode],
    cover: tuple[str, StrategyNode],
) -> bool:
    (pgid, node), (other_pgid, other_node) = covered, cover
    return (
        other_pgid != pgid
        and _may_cover(
            reads.group_graph,
            reads.attrs,
            gid,
            pgid,
            other_pgid,
            row_feeder=not node.existence_concepts and not node.force_group,
        )
        and _provides(reads, pgid, node) <= _provides(reads, other_pgid, other_node)
        and not _drops_relation_side(
            reads.attrs, reads.environment, pgid, node, other_pgid, other_node
        )
    )


def _covered_by_descendant(
    reads: _ParentReads,
    gid: str,
    pgid: str,
    node: StrategyNode,
    candidates: list[tuple[str, StrategyNode]],
) -> bool:
    """Two parents can each cover the other: a row stream below a set and a
    grouping sibling the set reads, both holding what the consumer needs.
    Dropped both, the consumer loses the columns they hold, so the lineage
    descendant stays (73510)."""
    return any(
        _covers(reads, gid, (pgid, node), other)
        and (
            pgid in nx.ancestors(reads.group_graph, other[0])
            or not _covers(reads, gid, other, (pgid, node))
        )
        for other in candidates
    )


def _parent_nodes_for(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    gid: str,
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    *,
    needed: set[str],
    root_requests: dict[str, RootRequest],
    mandatory_list: list[BuildConcept],
    complete_partials: bool = True,
    staged_conditions: list[BuildWhereClause] | None = None,
    feeder_cache: "_CleanFeederCache | None" = None,
    arms_delivered: bool = False,
    aggregate_inputs: Sequence[str] = (),
) -> list[ParentBuild]:
    """Look up the already-built StrategyNodes for `gid`'s lineage
    predecessors. Topological order guarantees they exist (or that the
    generator was skipped, in which case we just skip that parent).

    Drop an ancestor predecessor X when some descendant predecessor Y
    already provides everything X would contribute to `needed` (the set
    of concepts this group actually consumes). Pass-through nodes like
    filter re-expose their parent's columns, so root often ends up
    redundant once filter is in the candidate set. Including both creates
    multi-parent ambiguity for non-merge generators: no JOIN gets
    emitted and the SQL renderer references the dropped parent by name,
    yielding a binder error."""
    candidates = _parent_candidates(
        group_graph, group_edges, attrs, built, gid, aggregate_inputs
    )
    consumer = attrs[gid]
    reads = _ParentReads(
        group_graph,
        attrs,
        built,
        environment,
        graph,
        history,
        needed,
        needed - {o.address for _, node in candidates for o in node.output_concepts},
        root_requests,
        consumer,
        _slices_roots(consumer, environment),
        complete_partials,
        staged_conditions,
        feeder_cache,
        arms_delivered,
    )
    return [
        ParentBuild(pgid, _parent_for_consumer(reads, pgid, node))
        for pgid, node in candidates
        if not _covered_by_descendant(reads, gid, pgid, node, candidates)
    ]


def _output_spelling(
    concept: BuildConcept, outputs: dict[str, BuildConcept]
) -> BuildConcept | None:
    """The output naming `concept`'s column: itself, or a merge twin."""
    if concept.address in outputs:
        return outputs[concept.address]
    return next((o for o in outputs.values() if concept.address in o.pseudonyms), None)


def _row_content(arg: BuildConcept) -> BuildConcept:
    lineage = arg.lineage
    if isinstance(lineage, BuildFilterItem) and isinstance(
        lineage.content, BuildConcept
    ):
        return lineage.content
    return arg


def _aggregate_inputs_are_row_preserving(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    partials: Mapping[str, BuildConcept],
) -> bool:
    row_preserving_inputs: list[BuildConcept] = []
    for concept in outputs:
        if concept.address not in primary_addrs:
            continue
        if not isinstance(concept.lineage, BuildAggregateWrapper):
            continue
        for arg in sourced_function_arguments(concept, partials):
            # Only a top-level row-preserving BuildConcept arg lets the aggregate
            # skip input-grain normalization. Collecting the leaves of an inline
            # function arg (`sum(a - coalesce(b, 0))`) would skip normalization
            # even when the parent rows aren't yet at the aggregate's input
            # grain: miscounts, and a renamed ROLLUP key desyncs from its GROUP BY.
            if not isinstance(arg, BuildConcept):
                return False
            if (
                arg.derivation not in ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS
                or lineage_crosses_row_shape_barrier(arg)
            ):
                return False
            row_preserving_inputs.append(arg)
    if not row_preserving_inputs:
        return False
    # All-ROOT inputs are raw scan columns: the parent emits rows at the
    # datasource's natural (line) grain, which is usually FINER than the
    # aggregate's input grain (e.g. `count(order_number)` reads item|order line
    # rows). Skipping normalization would aggregate the un-deduped rows and
    # over-count, so force it: the inputs are regrouped to the aggregate's
    # input grain first.
    # A FILTER over a ROOT content is the same case: the filtered copy renders
    # as a per-row CASE, so the rows still arrive at the scan's line grain.
    # Classify the arg by its CONTENT's derivation. A KEY-purpose content is
    # one step further: aggregating a key ranges over the key's distinct
    # domain, but a DERIVED key (BASIC over row columns) is computed per scan
    # row, so its rows also arrive at line grain.
    if all(
        _row_content(arg).derivation == Derivation.ROOT
        or _row_content(arg).purpose == Purpose.KEY
        for arg in row_preserving_inputs
    ):
        return False
    available = _output_addresses(parents)
    return all(concept_satisfiable(arg, available) for arg in row_preserving_inputs)


def _pairs_repeated_elements(keys: set[str], node: StrategyNode) -> bool:
    """Rows of a parent row and one of its list's elements repeat once per
    repeat in the list (`[1, 1]`), so they are never unique on a grain of the
    row's key and the element (`Cover.repeated_element_counts_once`). A
    literal list has no parent row: its repeats are rows of their own, and a
    list declared `::unique` has none (`Cover.unique_list_pairs_are_distinct`)."""
    elements = keys & _unnested_addresses(node)
    return bool(keys & _unnested_addresses(node, repeating=True)) and bool(
        keys - elements
    )


def _keyed_finer(
    concept: BuildConcept, grain: set[str], environment: BuildEnvironment
) -> bool:
    """A filtered column claims the select's grain and holds a value per row
    it filters: its keys say so (`Windows.filtered_passenger_repeats_groups`)."""
    keys = concept.keys or set()
    return (
        concept.derivation == Derivation.FILTER
        and bool(keys)
        and not build_fd_determines_all(environment, grain, keys)
    )


def _at_or_above(
    concept: BuildConcept, grain: set[str], environment: BuildEnvironment
) -> bool:
    """A value the window's grain determines rides through its group:
    `max(height) by tree_form` beside a window over `species` is one value
    per species, though `tree_form` is no component of that grain. So does
    the column itself where the grain fixes it, the test FINAL elects a
    passthrough on (`_fold_descendant_contributors`): a rowset key carrying a
    grain of its own (`r.tag` at `r.tag, r.v2`) under a window over its
    partner's rows."""
    components = concept.grain.components
    return (
        components <= grain
        or build_fd_determines_all(environment, grain, components)
        or build_fd_determines_all(environment, grain, {concept.address})
    )


def _window_rows_at_grain(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    """A window ranks the distinct rows at the grain of what it reads. A
    parent finer than that (fact rows brought in only to compute a coarser
    aggregate the window orders by) repeats each row once per fact row, so it
    is grouped first. The group keeps every parent column at or above that
    grain, which a later pass may carry through the window."""
    needed = {c.address: c for c in outputs}
    supplied = _output_addresses(parents)
    for concept in outputs:
        # a value a parent hands over is read as itself: the column a
        # filtered or derived key was read off is no key of the window's rows
        # (`Filters.source_column_splits_null_group`)
        if concept.lineage is not None and concept.address not in supplied:
            needed |= {a.address: a for a in concept.lineage.concept_arguments}
    # the window's own grain: `rank(g)` ranks the distinct `g`, though `g`
    # (a property of `id`) sits at `id`
    grain = {
        component
        for concept in outputs
        if concept.derivation == Derivation.WINDOW and not concept.grain.abstract
        for component in concept.grain.components
    } or {
        component
        for concept in needed.values()
        if not concept.grain.abstract
        for component in concept.grain.components
    }
    kept = unique(
        [
            concept
            for parent in parents
            for concept in parent.output_concepts
            if concept.address in needed
            or concept.grain.abstract
            or (
                _at_or_above(concept, grain, environment)
                and not _keyed_finer(concept, grain, environment)
            )
        ],
        "address",
    )
    addresses = {concept.address for concept in kept}
    _show_hidden(parents, addresses)
    if all(
        build_fd_determines_all(
            environment, addresses, parent.resolve().grain.components
        )
        for parent in parents
    ):
        return parents
    return [
        GroupNode(
            output_concepts=kept,
            input_concepts=kept,
            environment=environment,
            parents=parents,
        )
    ]


def _show_hidden(parents: list[StrategyNode], addresses: set[str]) -> None:
    """A key of the window's rows a parent hides (a WHERE's merge hides the
    row key it joined on) is still a column the group reads."""
    for parent in parents:
        shown = parent.hidden_concepts & addresses
        if shown:
            parent.hidden_concepts -= shown
            parent.rebuild_cache()


def _at_input_grain(
    parent: StrategyNode,
    keys: set[str],
    environment: BuildEnvironment,
    seen: set[int] | None = None,
) -> bool:
    seen = seen or set()
    if id(parent) in seen:
        return False
    seen.add(id(parent))
    if _pairs_repeated_elements(keys, parent):
        return False
    resolved_grain = parent.resolve().grain.components
    unresolved = [
        component
        for component in resolved_grain
        if component not in keys
        and not strict_fd_determines(environment, keys, component)
    ]
    # A leftover component the stream pins to a single literal
    # (`channel = 'STORE'` under an all-channel union) can't split any
    # input-grain key group, so the rows are still unique at the input
    # grain without it. An unnested element can: a list repeats a value
    # (`[3, 3]`), so its rows are unique only on the element's ordinal.
    if not unresolved or set(unresolved) <= (
        _subtree_pinned_addresses(parent) - _unnested_addresses(parent)
    ):
        return True
    rows = _row_source_parents(parent)
    if isinstance(parent, SelectNode) and parent.force_group is False:
        return len(rows) == 1 and _at_input_grain(rows[0], keys, environment, seen)
    if isinstance(parent, MergeNode) and parent.force_group is not True:
        grained = [
            candidate
            for candidate in parent.parents
            if candidate.resolve().grain.components
        ]
        if len(grained) == 1:
            return _at_input_grain(grained[0], keys, environment, seen)
    return False


def _repeat_blind(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    partials: Mapping[str, BuildConcept],
) -> bool:
    """Every aggregate computed here reads its input's set of row values: a row
    repeated finer than the input grain changes none (`ValueSet.value_set_min_exact`).
    An inner aggregate's rows are no such set: the input grain completes them."""
    computed = [c for c in outputs if c.address in primary_addrs]
    return bool(computed) and all(
        isinstance(c.lineage, BuildAggregateWrapper)
        and c.lineage.function.operator in REPEAT_BLIND_AGGREGATES
        and not any(
            _scalar_of_aggregate(arg)
            for arg in _parent_supplied_args(c, primary_addrs, partials)
        )
        for c in computed
    )


def _parents_already_at_input_grain(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    input_grain: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """True when the parents already emit one row per aggregate-input-grain key,
    so the input-grain normalization GROUP is a no-op.

    When the SELECT sources its rows from the dimension keyed by the input
    grain, the rows are already unique at that grain, so deduping them is pure
    SQL bloat. Proven by resolving each parent's physical row grain and
    checking every component is functionally determined by the input-grain
    keys: fixing the input grain fixes the row. A finer parent key that the
    input grain does NOT determine (a per-item key under a per-order count)
    keeps the normalization, so a fact-line scan is still regrouped before
    aggregation.

    Never fires for non-standard grouping (ROLLUP/CUBE/GROUPING_SETS): those need
    the explicit normalization GROUP so a renamed grouping key stays in sync with
    its GROUP BY clause."""
    if not input_grain:
        return False
    if any(environment.pass_of(c) is not None for c in outputs):
        return False
    keys = set(input_grain)

    return all(_at_input_grain(parent, keys, environment) for parent in parents)


def _pads_keys(node: StrategyNode, group: GroupAttrs) -> bool:
    """Whether `node` emits rows some key `group` groups by is NULL on by a
    join's padding: the rows a GROUP_TO reader would group under one key."""
    nullable = {c.address for c in node.copy().resolve().nullable_concepts}
    return bool(nullable & group.grain_components)


def _slice_scope(parent: SpanScope, absent: frozenset[str]) -> SpanScope:
    """The scope a reader's slice of a ROOT parent is sourced under: the
    parent's, less the `~` a witness binds on a region none of the reader's
    values exists on (`_absent_witness_spans`). Any other span the reader may
    not extend it reads as the parent padded it: that padding is absence the
    reader's merge sheds."""
    return dc_replace(parent, unextended=parent.unextended | absent)


def _absent_witness_spans(group: GroupAttrs, keyspace: Keyspace) -> frozenset[str]:
    """The `~` the witnesses of each region `absent_spans` names bind on its
    keys: a slice joining through one pads that region's rows whichever
    source its spans were read off."""
    if group.derivation != Derivation.GROUP_TO or not group.primary_members:
        return frozenset()
    return frozenset().union(
        *(r.witness_spans for r in _absent_regions(group, keyspace) if r.spans)
    )


def _scalar_of_aggregate(concept: BuildConcept) -> bool:
    if concept.derivation == Derivation.AGGREGATE:
        return True
    return concept.derivation == Derivation.BASIC and any(
        _scalar_of_aggregate(c) for c in concept.concept_arguments
    )


def _reads_inner_aggregate_rows(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    grain: frozenset[str],
    partials: Mapping[str, BuildConcept],
) -> bool:
    """Every aggregate here reads only inner aggregates at `grain` and scalars of
    its keys, so its input rows are one per key: a finer parent fans them out."""
    args = [
        arg
        for c in outputs
        if c.address in primary_addrs and isinstance(c.lineage, BuildAggregateWrapper)
        for arg in _parent_supplied_args(c, primary_addrs, partials)
    ]
    return any(_scalar_of_aggregate(a) for a in args) and all(
        _function_of(a, set(grain)) for a in args
    )


def _scoped_join_twins(
    environment: BuildEnvironment, grain: frozenset[str]
) -> set[str]:
    """The other members of a scoped join relation a grain key is in, which
    pair with it wherever both sides hold the row."""
    twins: set[str] = set()
    for relation in environment.scoped_join_relations():
        if relation & grain:
            twins |= relation
    return twins - grain


def _applied_condition_reads(parents: list[StrategyNode]) -> set[str]:
    """Every concept the WHERE a parent already applied reads, through
    lineage: `min(r.v1) by r.city <= 2` reads `r.city`. A twin it reads kept
    through the dedup lets FINAL prove the aggregate side's padding fails it,
    as it does over the undeduped rows (36913)."""
    stack = [
        c
        for p in parents
        if p.preexisting_conditions is not None
        for c in p.preexisting_conditions.concept_arguments
    ]
    seen: set[str] = set()
    while stack:
        c = stack.pop()
        if c.address in seen:
            continue
        seen.add(c.address)
        if c.lineage:
            stack.extend(c.lineage.concept_arguments)
    return seen


def _parent_supplied_args(
    concept: BuildConcept, primary_addrs: set[str], partials: Mapping[str, BuildConcept]
) -> list[BuildConcept]:
    """Lineage args of `concept` that a PARENT has to supply.

    An arg that is itself a primary member is computed at this group (a `case`
    over `grouping(...)` reads the grouping virtual the same node emits), so the
    parent owns its inputs, not the arg itself. Walk through those; stop at
    everything else."""
    stack = sourced_arguments(concept, partials)
    seen: set[str] = set()
    supplied: list[BuildConcept] = []
    while stack:
        arg = stack.pop()
        if arg.address in seen:
            continue
        seen.add(arg.address)
        if arg.address in primary_addrs and arg.lineage is not None:
            stack.extend(arg.lineage.concept_arguments)
            continue
        supplied.append(arg)
    return supplied


def _finish_read_partials(
    node: StrategyNode,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """A BASIC over a summary's partial (`max(x) by * - max(x)` by form, off
    per-species maxima) reads the finished value: the rows are re-summed to
    the partial's own grain first. Computed off the partial, it is one value
    per summary row (`Rollup.value_off_a_partial_is_per_summary_row`)."""
    resolved = node.resolve()
    held = {o.address for o in node.output_concepts}
    # what the node already computed rides through as itself
    read = {
        arg.address
        for c in outputs
        if c.address in primary_addrs - held and c.lineage is not None
        for arg in c.lineage.concept_arguments
    }
    pending = [
        c
        for c in pending_rollups(resolved.rollup_concepts, resolved.grain)
        if c.address in read
    ]
    grains = {pairing_keys(c.grain.components) for c in pending}
    if len(grains) != 1 or not (keys := next(iter(grains))) or not keys <= held:
        return node
    closure = strict_fd_closure(environment, keys)
    partials = {c.address for c in pending}
    targets = [
        o
        for o in node.output_concepts
        if o.address in closure
        or o.address in partials
        or o.granularity == Granularity.SINGLE_ROW
    ]
    if not (read | {c.address for c in outputs if c.address in held}) <= {
        o.address for o in targets
    }:
        return node
    return _dedup_to_targets(node.copy(), targets, environment)


def _first_row_marker(partition: list[BuildConcept]) -> BuildConcept:
    """`row_number() over (partition by <partition>)`: 1 on one row per tuple."""
    lineage = BuildNumberingWindowItem(
        type=WindowType.ROW_NUMBER,
        arguments=[partition[0]],
        order_by=[BuildOrderItem(expr=partition[0], order=Ordering.ASCENDING)],
        over=partition,
    )
    name = generate_concept_name(lineage)
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=lineage.output_datatype,
        purpose=Purpose.PROPERTY,
        build_is_aggregate=False,
        derivation=Derivation.WINDOW,
        lineage=lineage,
        grain=BuildGrain(components={c.address for c in partition}),
    )


def _read_first_rows(
    outputs: list[BuildConcept],
    first_row_grains: dict[str, frozenset[str]],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], list[StrategyNode]]:
    """Point each member of `first_row_grains` at the first row per tuple of
    its grain (`sum(case when <marker> = 1 then amount end)`), the marker a
    window over the shared stream. One pass reads two facts joined below it,
    so each fact's rows repeat per row of the other; this is the dedup a pass
    of its own would have had (`group_rule_aggregates._first_row_grains`)."""
    available: dict[str, BuildConcept] = {}
    for parent in parents:
        for output in parent.output_concepts:
            for address in (output.address, *output.pseudonyms):
                available.setdefault(address, output)
    markers: dict[frozenset[str], BuildConcept] = {}
    rewritten: list[BuildConcept] = []
    for concept in outputs:
        grain = first_row_grains.get(concept.address)
        if grain is None or not isinstance(concept.lineage, BuildAggregateWrapper):
            rewritten.append(concept)
            continue
        missing = grain - set(available)
        if missing:
            raise UnresolvableQueryException(
                f"{concept.address} reads a stream repeating its rows, and the "
                f"stream does not carry {sorted(missing)} to read one row of each"
            )
        if grain not in markers:
            markers[grain] = _first_row_marker(
                [available[address] for address in sorted(grain)]
            )
        function = concept.lineage.function
        value, *rest = function.arguments
        first_only = BuildFunction(
            operator=FunctionType.CASE,
            arguments=[
                BuildCaseWhen(
                    comparison=BuildComparison(
                        left=markers[grain],
                        right=1,
                        operator=ComparisonOperator.EQ,
                    ),
                    expr=cast(BuildExpr, value),
                )
            ],
            output_data_type=arg_to_datatype(value),
            output_purpose=Purpose.PROPERTY,
            arg_count=-1,
        )
        lineage = dc_replace(
            concept.lineage,
            function=dc_replace(function, arguments=[first_only, *rest]),
        )
        rewritten.append(dc_replace(concept, lineage=lineage))
    if not markers:
        return outputs, parents
    stream = readable_outputs(parents)
    window = WindowNode(
        input_concepts=stream,
        output_concepts=[*stream, *markers.values()],
        environment=environment,
        parents=parents,
        nullable_concepts=unique(
            [c for p in parents for c in p.resolve().nullable_concepts], "address"
        ),
    )
    return rewritten, [window]


def _dedup_columns(
    normalize_addrs: set[str],
    aggregate_arg_addrs: set[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The parents' columns an aggregate's input dedup groups on: each address
    `normalize_addrs` names, as a parent spells it."""
    normalize_parent_output_by_addr: dict[str, BuildConcept] = {}
    for parent in parents:
        for output in parent.output_concepts:
            normalize_parent_output_by_addr.setdefault(output.address, output)
    # A parent may carry a needed address only under a pseudonym twin
    # (`count(actor)` over a boundary that emits `stages.event_id`, the
    # global-merge alias); dropping it here would dedup the input
    # stream at the wrong grain before the aggregate reads it.
    normalize_concepts: list[BuildConcept] = []
    matched_addrs: set[str] = set()
    for addr in sorted(normalize_addrs):
        concept_match = normalize_parent_output_by_addr.get(addr)
        if concept_match is None:
            concept_match = next(
                (
                    output
                    for output in normalize_parent_output_by_addr.values()
                    if addr in output.pseudonyms
                ),
                None,
            )
        if concept_match is None and addr in aggregate_arg_addrs:
            # An aggregate argument the parent never materialized (a
            # filter virtual the plan meant to re-derive at the
            # aggregate itself) must be computed BELOW the dedup:
            # re-deriving it above the normalization GROUP both
            # evaluates the filter on already-deduped rows and strands
            # the virtual's row inputs outside the projection. Widen
            # the parent that can render it.
            candidate = _concept_at(environment, addr)
            if candidate is not None:
                for parent in parents:
                    available = renderable_addresses(parent)
                    if not concept_satisfiable(candidate, available):
                        continue
                    widen_projection(
                        parent,
                        [candidate],
                        input_candidates=_row_lineage_closure(candidate),
                        available_addresses=available,
                    )
                    concept_match = candidate
                    break
                else:
                    # No parent renders it, so it is derived at the
                    # aggregate: keep the row columns it reads (a merge
                    # twin a parent outputs under its other name) in the
                    # dedup, which then groups on them too.
                    for arg in _row_lineage_closure(candidate)[1:]:
                        read = _output_spelling(arg, normalize_parent_output_by_addr)
                        if read is not None and read.address not in matched_addrs:
                            matched_addrs.add(read.address)
                            normalize_concepts.append(read)
        if concept_match is not None and concept_match.address not in matched_addrs:
            matched_addrs.add(concept_match.address)
            normalize_concepts.append(concept_match)
    return normalize_concepts


def _dedup_aggregate_input(
    a: GroupAttrs,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[list[StrategyNode], bool]:
    """An aggregate's parents normalized to the row grain implied by its
    arguments, and whether its input grain is its own (one input row per
    group: each aggregate is that row's value)."""
    derivation = a.derivation

    # Normalize aggregate inputs to the row grain implied by their
    # arguments before the aggregate runs. This is generic across aggregate
    # functions: the normalization preserves both the input-grain keys and
    # the argument columns the aggregate will read.
    repeats_input = (
        derivation == Derivation.AGGREGATE
        and bool(a.aggregate_input_grain)
        and bool(parents)
        and not _aggregate_inputs_are_row_preserving(
            outputs, primary_addrs, parents, environment.partial_sources
        )
        and not _parents_already_at_input_grain(
            outputs, parents, a.aggregate_input_grain, environment
        )
        and not _repeat_blind(outputs, primary_addrs, environment.partial_sources)
    )
    # An input grain that is the group's own is one input row per group: each
    # aggregate is that row's value, read off the repeated rows without a dedup
    # (`QueryDatasource.at_grain_aggregates`). A subtotal row spans many groups.
    at_grain = (
        repeats_input
        and a.aggregate_input_grain == a.grain_components
        and not any(environment.pass_of(c) is not None for c in outputs)
        and not _reads_inner_aggregate_rows(
            outputs,
            primary_addrs,
            a.aggregate_input_grain,
            environment.partial_sources,
        )
    )
    if not repeats_input or at_grain:
        return parents, at_grain
    normalize_addrs = set(a.aggregate_input_grain) | (
        _scoped_join_twins(environment, a.aggregate_input_grain)
        & _applied_condition_reads(parents)
    )
    aggregate_arg_addrs: set[str] = set()
    for c in outputs:
        normalize_addrs.add(c.address)
        if c.address not in primary_addrs or c.lineage is None:
            continue
        for arg in _parent_supplied_args(c, primary_addrs, environment.partial_sources):
            normalize_addrs.add(arg.address)
            aggregate_arg_addrs.add(arg.address)
    normalize_concepts = _dedup_columns(
        normalize_addrs, aggregate_arg_addrs, parents, environment
    )
    # a constant a parent hides (the all-rows marker) is free to show
    for parent in parents:
        shown = {
            c.address for c in normalize_concepts if c.derivation == Derivation.CONSTANT
        } & parent.hidden_concepts
        if shown:
            parent.hidden_concepts -= shown
            parent.rebuild_cache()
    if normalize_concepts:
        # a parent claiming the input grain is still not unique on it
        repeats_element = any(
            _pairs_repeated_elements(set(a.aggregate_input_grain), p) for p in parents
        )
        parents = [
            GroupNode(
                output_concepts=normalize_concepts,
                input_concepts=normalize_concepts,
                environment=environment,
                parents=parents,
                force_group=True if repeats_element else None,
            )
        ]
    return parents, at_grain


def _group_inputs(
    gid: str,
    ctx: _GroupBuild,
    derivation: Derivation,
    select_addrs: tuple[str, ...],
    outputs: list[BuildConcept],
) -> tuple[_GroupInputs, list[BuildConcept]]:
    """`gid`'s inputs, and its outputs with the intermediates it computes."""
    group_graph, group_edges, attrs = ctx.group_graph, ctx.group_edges, ctx.attrs
    environment = ctx.environment
    a = attrs[gid]
    primary_addrs = set(a.primary_members)
    outputs, atoms = _group_outputs_and_atoms(attrs, gid, outputs, environment)
    injected = where_of(atoms)
    preexisting = where_of(accumulated_atoms_above(group_graph, attrs, gid))
    needed = _group_needed(
        group_graph, group_edges, attrs, gid, outputs, injected, environment
    ) | {c.address for c in ctx.passthroughs.get(gid, ())}
    parent_builds = _parent_nodes_for(
        group_graph,
        group_edges,
        attrs,
        ctx.built,
        gid,
        environment,
        ctx.g,
        ctx.history,
        needed=needed,
        root_requests=ctx.root_requests,
        mandatory_list=ctx.mandatory_list,
        complete_partials=ctx.complete_partials,
        staged_conditions=ctx.staged_conditions,
        feeder_cache=ctx.feeder_cache,
        arms_delivered=ctx.arms_delivered,
        aggregate_inputs=ctx.folds.aggregate_inputs.get(gid, ()),
    )
    inputs = _GroupInputs(
        gid,
        a,
        derivation,
        select_addrs,
        primary_addrs,
        atoms,
        injected,
        preexisting,
        needed,
        parent_builds,
        {parent.group_id for parent in parent_builds},
        _input_contract_carry_demands(a),
    )
    return inputs, outputs


def _shaped_parents(
    inputs: _GroupInputs,
    ctx: _GroupBuild,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
) -> tuple[list[BuildConcept], list[StrategyNode], BuildWhereClause | None, bool]:
    """The parents as the generator reads them, with the outputs, the WHERE
    left to the generator, and whether an aggregate's input grain is its own."""
    gid, a, derivation = inputs.gid, inputs.a, inputs.derivation
    environment, primary_addrs = ctx.environment, inputs.primary_addrs
    injected = inputs.injected
    # For aggregating derivations, peel `injected` off into a pre-filter
    # wrapper so the GroupNode itself sees no `conditions`. GroupNode's
    # non-scalar-condition path reacts to a condition that references an
    # aggregate concept (`cp > 1.2 * avg`) by appending the condition's
    # row args to the group's outputs, which then leak into the GROUP BY
    # and shrink every row to a unique (state, cp, avg) bucket. Wrapping
    # in a SelectNode does the WHERE first; the GroupNode then aggregates
    # the filtered rows with a clean GROUP BY at the intended grain.
    condition_for_generator = injected
    # WINDOW gets the same peel: WindowNode has no `conditions` slot (its
    # generator folds them into `preexisting_conditions`, silently dropping
    # the filter), and WHERE-before-window is exactly the required
    # semantics: the window computes over the filtered rows.
    if (
        injected is not None
        and derivation in (*AGGREGATING_DERIVATIONS, Derivation.WINDOW)
        and parents
    ):
        parents = [_filtered_rows(parents, injected, environment)]
        condition_for_generator = None
    if derivation in (Derivation.BASIC, Derivation.FILTER) and len(parents) == 1:
        parents = [
            _finish_read_partials(parents[0], outputs, primary_addrs, environment)
        ]
    if derivation == Derivation.AGGREGATE and parents:
        parents = _project_basic_aggregate_inputs(
            outputs,
            primary_addrs,
            parents,
            ctx.folds.render(ctx.folds.aggregate_inputs.get(gid, ())),
            environment,
            region_spans=frozenset().union(
                *(
                    _group_region_reads(ctx.group_graph, ctx.attrs, build.group_id)
                    for build in inputs.parent_builds
                )
            ),
        )
    parents, at_grain = _dedup_aggregate_input(
        a, outputs, primary_addrs, parents, environment
    )
    if derivation == Derivation.WINDOW and parents:
        parents = _window_rows_at_grain(outputs, parents, environment)
    if derivation == Derivation.AGGREGATE and a.aggregate_first_row_grains:
        outputs, parents = _read_first_rows(
            outputs, a.aggregate_first_row_grains, parents, environment
        )
    return outputs, parents, condition_for_generator, at_grain
