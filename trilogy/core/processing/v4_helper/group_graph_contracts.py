"""The groups' input contracts, settled and refreshed once the reads are
applied."""

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import replace

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.author.lineage import UnionSelectLineage
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.environment import (
    BuildEnvironment,
)
from trilogy.core.models.build.functional_dependency import (
    strict_fd_determines,
)
from trilogy.core.models.build.lineage import BuildRowsetItem
from trilogy.core.models.build.rowsets import handle_content, rowset_of, rowsets_read_by

from .concept_graph_base import _statement_scoped_relation_members
from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    EdgeKind,
    EdgePhase,
)
from .edges import (
    EdgeMap,
    edge_kind,
    lineage_predecessors,
)
from .extent_ownership import (
    elect_extent_owners,
)
from .group_graph_base import (
    Demand,
    GroupedRowMemo,
    _BuiltGroups,
    _grouped_rows,
    _GroupGraphInputs,
    _scan_columns,
    row_parents,
    trace_group_graph,
)
from .group_graph_sets import _concept_sets
from .join_plan_held import carryable
from .join_plan_identity import authored_axes, merge_axes, row_identity
from .join_plan_model import final_predecessors
from .models import (
    ConceptSets,
    FinalAssemblyContract,
    GroupAttrs,
    GroupInputContract,
    InputChannel,
    pairing_keys,
)
from .projection import (
    iter_row_lineage,
)
from .region_domain_streams import key_aggregates_apart
from .region_groups import unshown_region_keys


def _color_phases(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    condition_group_ids: set[str],
) -> None:
    """Mark each edge as `pre_condition` or `post_condition`. Any edge from a
    condition-bearing group (or any descendant of one) is post-condition;
    everything earlier is pre-condition."""
    downstream: set[str] = set(condition_group_ids)
    for cgid in condition_group_ids:
        downstream |= nx.descendants(group_graph, cgid)
    for (u, v), attrs in group_edges.items():
        attrs.phase = (
            EdgePhase.POST_CONDITION if u in downstream else EdgePhase.PRE_CONDITION
        )


def _source_asked_root_keys(
    attrs: dict[str, GroupAttrs], environment: BuildEnvironment
) -> None:
    """A ROOT asked to carry a stored key its rows determine, held by no table
    beside its outputs, sources it: a lookup keeps its rows (`tree_id` ->
    `genus` through species, for a reader stitched on genus to a value by
    genus), and a scan cannot be widened through a join after the fact. A key
    its own tables bind is widened in place; a derived key (a spine, a merged
    name) is computed where it is read; a region domain pairs on its spans
    alone."""
    asked: dict[str, set[str]] = defaultdict(set)
    for group in attrs.values():
        for contract in group.input_contracts:
            asked[contract.parent_group_id] |= contract.required_grain
    tables = [_scan_columns(ds, environment) for ds in environment.datasources.values()]
    stored = frozenset().union(*tables)
    for gid, keys in asked.items():
        root = attrs[gid]
        if root.derivation != Derivation.ROOT or root.extent_spans:
            continue
        outputs = set(root.output_concepts)
        missing = sorted(
            key
            for key in keys - outputs
            if key in stored
            and (concept := environment.concepts.get(key)) is not None
            and concept.purpose == Purpose.KEY
            and concept.derivation == Derivation.ROOT
            # a table beside the outputs that binds it widens to it in place
            and not any(key in t and outputs <= t for t in tables)
            and strict_fd_determines(environment, outputs, key)
        )
        if missing:
            root.output_concepts = (*root.output_concepts, *missing)


def _refresh_final_contract(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    demand: "Demand",
) -> None:
    if FINAL_NODE_ID not in attrs:
        return
    mandatory_list = demand.mandatory_list
    environment = demand.environment
    output_addresses = demand.output_addresses
    # A bare axis-member projection (every output is a member of a scoped
    # join-key relation) has no dedup grain of its own: the output IS the
    # joined relation row-by-row, so a same-key fan-out (two this-year weeks
    # matching one next-year store) must survive into the result. Deduping to
    # the members' combined "grain" would collapse those rows to distinct key
    # pairs.
    scoped_members = environment.all_scoped_join_group_members()
    axis_only_projection = bool(scoped_members) and all(
        concept.address in scoped_members for concept in mandatory_list
    )
    # ...and only when some relation has BOTH sides projected: the row-by-row
    # contract is the author pairing the sides themselves. A SOLE projected
    # member of its relation is the unified axis, the coalesce of the domains,
    # deduped to the output grain.
    # A set-op rowset's member is no such side: its rows differ only by the
    # synthetic arm key, and a set op's projection is its distinct tuples.
    if axis_only_projection:
        row_sides = {
            concept.address for concept in mandatory_list if not _set_op_member(concept)
        }
        axis_only_projection = any(
            len({canonical, *members} & row_sides) >= 2
            for canonical, members in environment.scoped_join_key_groups.items()
        )
    # ...and a WHERE FINAL tests carries its columns at their own grain: when
    # every side's rows are just its projected member, those columns add only
    # rows the dedup to the outputs removes (`year` per sale line beside
    # `ticket`).
    groups = final_predecessors(group_graph, attrs)
    authored = authored_axes(groups, attrs, environment, demand.relation_edge_members)
    if axis_only_projection and attrs[FINAL_NODE_ID].condition_atoms:
        axes = merge_axes(groups, attrs, mandatory_list, authored)
        axis_only_projection = not all(
            row_identity(group_graph, attrs, gid, groups, axes, environment)
            <= output_addresses
            for gid in groups
        )
    attrs[FINAL_NODE_ID].final_contract = FinalAssemblyContract(
        output_addresses=output_addresses,
        required_grain=frozenset(BuildGrain.from_concepts(mandatory_list).components),
        authored_axes=authored,
        deduplicate_to_grain=not axis_only_projection,
        unshown_region_keys=unshown_region_keys(
            output_addresses,
            [a.extent_spans for a in attrs.values()],
            demand.keyspace,
            environment,
        ),
    )


def _set_op_member(concept: BuildConcept) -> bool:
    lineage = concept.lineage
    return isinstance(lineage, BuildRowsetItem) and isinstance(
        lineage.rowset.select, UnionSelectLineage
    )


def _consumer_required_input_grain(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    rows_pair_facts: bool = False,
) -> frozenset[str]:
    # A UNION stacks its arms; its grain names every arm's key and no arm can
    # carry another's, so it requires no input grain of them.
    if attrs[gid].derivation == Derivation.UNION:
        return frozenset()
    # A group's own derived output can be a grain component (a filter/rowset
    # concept whose identity IS its grain). Parents can't supply it; requiring
    # it as an input grain forces a parent to re-derive the concept (e.g. a
    # filter's per-row CASE at a merge that lacks the aggregate arg). Drop it.
    grain: set[str] = set(attrs[gid].grain_components) - set(attrs[gid].primary_members)
    row_preds = row_parents(group_graph, group_edges, gid)
    if _over_grouped_rows(attrs, gid, row_preds):
        grain = set()
    filtered = sum(attrs[p].derivation == Derivation.FILTER for p in row_preds)
    for pred in row_preds:
        # beside paired facts, a row derivation on its own slice joins the
        # rest on its grain, as an aggregate parent does
        sliced_row_derivation = (
            rows_pair_facts
            and attrs[pred].derivation == Derivation.BASIC
            and len(row_preds) > 1
            and bool(attrs[pred].grain_components)
        )
        if (
            attrs[pred].derivation in GROUPING_DERIVATIONS
            or attrs[pred].derivation == Derivation.ROWSET
            or sliced_row_derivation
        ):
            # A pred whose row stream reaches this consumer through a GROUPING
            # descendant pred that grouped the axis away has no such axis at
            # this merge: requiring it resurrects the raw pred as a parent CTE
            # beside the descendant, and the two share no joinable key (rollup
            # over union-joined rowsets: the raw `r` rowset beside the rollup
            # aggregate, whose ROLLUP grain is `channel` only). The
            # descendant's own grain, declared below on its own iteration, is
            # the merge axis.
            pred_grain = set(attrs[pred].grain_components)
            axis_grouped_away = any(
                other != pred
                and pred in nx.ancestors(group_graph, other)
                and attrs[other].derivation in GROUPING_DERIVATIONS
                and not (pred_grain <= set(attrs[other].output_concepts))
                for other in row_preds
            )
            if axis_grouped_away:
                continue
            grain |= pred_grain
        elif (
            attrs[gid].derivation in GROUPING_DERIVATIONS
            and len(row_preds) > 1
            and (
                attrs[pred].derivation == Derivation.UNNEST
                or (attrs[pred].derivation == Derivation.FILTER and filtered > 1)
            )
        ):
            # an unnest beside the rows it expands pairs with them on their
            # identity; on the grouping key alone, every row of a group meets
            # every element (`Unnest.coarse_pair_overcounts`). So do two
            # filtered row streams (`Rows.coarse_pair_squares`)
            grain |= attrs[gid].aggregate_input_grain
    return pairing_keys(grain)


def _over_grouped_rows(
    attrs: dict[str, GroupAttrs], gid: str, row_preds: Iterable[str]
) -> bool:
    """A BASIC whose every input a grouping parent outputs is computed on that
    parent's rows: its own grain (`store.sk` of `store.id as sid`) is no key
    of them (`sid` over an aggregate grouped by `store.id`)."""
    if attrs[gid].derivation != Derivation.BASIC:
        return False
    grouped = set().union(
        *(
            attrs[p].output_concepts
            for p in row_preds
            if attrs[p].derivation in GROUPING_DERIVATIONS
        )
    )
    return bool(grouped) and set(attrs[gid].input_concepts) <= grouped


# Consumers that JOIN their row parents (vs. stack/expand them). Only these need
# a bridge join key declared; UNION arms stack and UNNEST/RECURSIVE expand, so a
# shared key there is not a join condition.
_ROW_JOIN_CONSUMER_DERIVATIONS: set[Derivation] = {
    Derivation.AGGREGATE,
    Derivation.WINDOW,
    Derivation.GROUP_TO,
    Derivation.BASIC,
}


def _transitive_lineage_ancestors(
    seeds: frozenset[str], lineage_parents: dict[str, set[str]]
) -> set[str]:
    """All addresses reachable upward from `seeds` through concept lineage."""
    ancestors: set[str] = set()
    stack = list(seeds)
    while stack:
        addr = stack.pop()
        for parent in lineage_parents.get(addr, ()):
            if parent not in ancestors:
                ancestors.add(parent)
                stack.append(parent)
    return ancestors


def _shared_row_parent_join_keys(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    key_addresses: frozenset[str],
    lineage_parents: dict[str, set[str]],
) -> frozenset[str]:
    """Keys carried by >=2 row-stream parents of `gid` that bridge a fixed-grain
    dimension CTE to the fact scan: the join key their merge must use. A
    dimension derived from the source of the consumer's grouping key
    (`top_orders <- rank(order)` over the `order`-bearing fact) is its own CTE
    whose only link to the fact rows is that shared source key. Without
    declaring it, `_consumer_required_input_grain` yields only the consumer
    grain (which the fact parent lacks) and the merge degrades to ON 1=1.

    A key counts only when it is BOTH a lineage ancestor of the consumer's own
    grouping grain (the column the group key is derived from) AND not held by
    any parent as that parent's own grain. A grain-owning parent is the
    canonical dimension at the key and folds with the others, and a key
    unrelated to the grouping grain is co-carried by plain projections of a
    common scan; declaring either as a sourcing key over-constrains
    sourcing."""
    if attrs[gid].derivation not in _ROW_JOIN_CONSUMER_DERIVATIONS:
        return frozenset()
    rows = row_parents(group_graph, group_edges, gid)
    if len(rows) < 2:
        return frozenset()
    grain_ancestors = _transitive_lineage_ancestors(
        attrs[gid].grain_components, lineage_parents
    )
    if not grain_ancestors:
        return frozenset()
    counts: dict[str, int] = defaultdict(int)
    grain_owners: set[str] = set()
    for pred in rows:
        for addr in attrs[pred].output_concepts:
            counts[addr] += 1
            if addr in attrs[pred].grain_components:
                grain_owners.add(addr)
    return frozenset(
        addr
        for addr, n in counts.items()
        if n >= 2
        and addr in grain_ancestors
        and addr in key_addresses
        and addr not in grain_owners
    )


def _rowset_relation_keys(
    row_parents: list[str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    input_grain: frozenset[str],
) -> frozenset[str]:
    """The statement relations tying a rowset row parent to its siblings.

    `count(rs2.oid)` by `name` under `subset join rs2.cid = customer_id` reads
    `name` off a customers scan and `oid` off the rowset: neither is the other's
    key, and the declared relation is their only link. Without it the sibling
    projects `name` alone and the merge cross-joins. Only a relation reaching a
    ROOT concept: two rowsets pair through their own handles. A `union join`
    counts only when the consumer's input grain holds its coalesced axis
    (`_aggregate_axis_members`)."""
    if len(row_parents) < 2:
        return frozenset()
    rowsets = frozenset().union(*(_group_rowsets(attrs[pred]) for pred in row_parents))
    if not rowsets:
        return frozenset()
    statement = _statement_scoped_relation_members(environment)
    coalescing = environment.domain_graph.coalescing_relation_members()
    keys: set[str] = set()
    for relation in environment.scoped_join_relations():
        if not relation & statement or (
            relation & coalescing and not relation & input_grain
        ):
            continue
        concepts = [
            c for addr in relation if (c := environment.concepts.get(addr)) is not None
        ]
        if any(c.derivation == Derivation.ROOT for c in concepts) and any(
            rowset_of(c) in rowsets for c in concepts
        ):
            keys |= relation
    return frozenset(keys)


def _group_rowsets(group: GroupAttrs) -> frozenset[str]:
    """The rowset a ROWSET group is the boundary of; empty for any other."""
    return frozenset() if group.boundary is None else frozenset({group.boundary})


def _edge_relation_keys(
    relation_keys: frozenset[str],
    parent: GroupAttrs,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The side of a consumer's statement relations one row parent sources: a
    rowset its own handles, any other parent the members no rowset feeds
    (`subset join rs2.cid = customer_id` asks the rowset for `rs2.cid` and the
    customers scan for `customer_id`). A member it already outputs it carries
    either way."""
    own = _group_rowsets(parent)
    return frozenset(
        key
        for key in relation_keys
        if key in parent.output_concepts
        or (
            (
                rowsets := rowsets_read_by(
                    c for c in [environment.concepts.get(key)] if c is not None
                )
            )
            <= own
            and bool(rowsets) == bool(own)
        )
    )


def _grouped_row_grain(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    memo: GroupedRowMemo,
) -> frozenset[str] | None:
    """The grain a row parent computed off aggregates is one row per, which a
    row-grain sibling must carry to pair with it; None when no aggregate
    feeds it. Off aggregates alone it is theirs (`ay / ax` over two
    aggregates by `cls` is one row per `cls`, whatever grain the BASIC group
    was labelled at); a row parent whose outputs a grouped parent also
    supplies (`cls` beside `avg(y) by cls`) is read off that one. Off other
    rows too it is the group's own (a `case` over `cls` rows and `avg(y) by
    cls`, at `species`). `memo` is shared across one pass; a group still
    being walked (a malformed cycle) reads as None."""
    found = _grouped_rows(group_graph, group_edges, attrs, gid, memo)
    return found[0] if found else None


def _consumer_sibling_grains(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    grouped_grains: GroupedRowMemo,
) -> frozenset[str]:
    """The grains `gid`'s row parents already stand at, which a dimension
    parent beside them is projected to rather than asked to carry: the grain
    of any parent computed off aggregates, and the spans of any region
    domain. No pairing reads them; they only fix the projection."""
    rows = row_parents(group_graph, group_edges, gid)
    # A non-grouping consumer pairing a GROUPING row parent (a population
    # aggregate at grain G) with row-grain siblings reads the sibling at G
    # (`sum(z) by x + w`: the w rows project to x before the sum joins).
    grouping_parent_grain: frozenset[str] = frozenset()
    if attrs[gid].derivation not in GROUPING_DERIVATIONS and len(rows) >= 2:
        grouping_parent_grain = frozenset().union(
            *(
                _grouped_row_grain(
                    group_graph, group_edges, attrs, pred, grouped_grains
                )
                or frozenset()
                for pred in rows
            )
        )
    domain_spans: frozenset[str] = frozenset().union(
        *(attrs[pred].extent_spans for pred in rows)
    )
    return pairing_keys(grouping_parent_grain | domain_spans)


def _rowset_body_shapes_rows(
    handle: BuildRowsetItem, environment: BuildEnvironment
) -> bool:
    """A rowset's body groups or windows its rows when any of its columns does."""
    for addr in handle.rowset.derived_concepts:
        content = handle_content(environment.concepts.get(addr))
        if content is not None and any(
            c.derivation in GROUPING_DERIVATIONS for c in iter_row_lineage(content)
        ):
            return True
    return False


def _shapes_rows_here(group: GroupAttrs, environment: BuildEnvironment) -> bool:
    if group.derivation in GROUPING_DERIVATIONS:
        return True
    if group.derivation != Derivation.ROWSET:
        return False
    handles = {
        concept.lineage.rowset.name: concept.lineage
        for addr in group.members
        if (concept := environment.concepts.get(addr)) is not None
        and isinstance(concept.lineage, BuildRowsetItem)
    }
    return any(
        _rowset_body_shapes_rows(handle, environment) for handle in handles.values()
    )


def _refresh_shapes_rows(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> None:
    """Mark each group whose rows a grouping stage shapes: its own, a rowset
    body's it reads out, or that of any group its rows flow from. A condition
    an aggregate answers filters the rows it constrains; it does not shape them."""
    for gid in (g for g in nx.topological_sort(group_graph) if g in attrs):
        attrs[gid].shapes_rows = _shapes_rows_here(attrs[gid], environment) or any(
            attrs[pred].shapes_rows
            for pred in lineage_predecessors(group_graph, group_edges, gid)
            if pred in attrs
        )


def _channel_contracts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> tuple[GroupInputContract, ...]:
    """Each parent edge's channel, before any edge's keys are read."""
    input_grain = attrs[gid].input_grain
    contracts = []
    for pred in sorted(group_graph.predecessors(gid)):
        if pred == FINAL_NODE_ID or pred not in attrs:
            continue
        is_existence = edge_kind(group_edges, pred, gid) == EdgeKind.EXISTENCE
        contracts.append(
            GroupInputContract(
                parent_group_id=pred,
                consumer_group_id=gid,
                channel=(
                    InputChannel.EXISTENCE if is_existence else InputChannel.ROW_STREAM
                ),
                may_project_dimension=(
                    bool(input_grain)
                    and not is_existence
                    and attrs[pred].derivation not in GROUPING_DERIVATIONS
                ),
            )
        )
    return tuple(contracts)


def _refresh_input_contracts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    demand: "Demand",
    rows_pair_facts: bool = False,
) -> None:
    environment = demand.environment
    key_addresses = demand.key_addresses
    lineage_parents = demand.lineage_parents
    grouped_grains: GroupedRowMemo = {}
    consumers = [
        gid for gid in group_graph.nodes if gid != FINAL_NODE_ID and gid in attrs
    ]
    _refresh_shapes_rows(group_graph, group_edges, attrs, environment)
    # every grain and channel first: what a parent can carry reads its own
    # input grain, and the rows it is stitched on (`GroupAttrs.joined_on`)
    for gid in consumers:
        attrs[gid].input_grain = _consumer_required_input_grain(
            group_graph, group_edges, attrs, gid, rows_pair_facts
        )
        attrs[gid].input_contracts = _channel_contracts(
            group_graph, group_edges, attrs, gid
        )
    for gid in consumers:
        input_grain = attrs[gid].input_grain
        # a bridge widens the consumer's sourcing and fixes the projection; no
        # pairing reads it
        sourcing_keys = _shared_row_parent_join_keys(
            group_graph, group_edges, attrs, gid, key_addresses, lineage_parents
        )
        attrs[gid].sourcing_keys = sourcing_keys
        relation_keys = _rowset_relation_keys(
            row_parents(group_graph, group_edges, gid),
            attrs,
            environment,
            attrs[gid].aggregate_input_grain,
        )
        attrs[gid].projection_grain = sourcing_keys | _consumer_sibling_grains(
            group_graph, group_edges, attrs, gid, grouped_grains
        )
        attrs[gid].input_contracts = tuple(
            (
                replace(
                    contract,
                    required_grain=carryable(
                        group_graph,
                        attrs,
                        contract.parent_group_id,
                        input_grain,
                        environment,
                    ),
                    relation_keys=carryable(
                        group_graph,
                        attrs,
                        contract.parent_group_id,
                        _edge_relation_keys(
                            relation_keys, attrs[contract.parent_group_id], environment
                        ),
                        environment,
                    ),
                )
                if contract.channel == InputChannel.ROW_STREAM
                else contract
            )
            for contract in attrs[gid].input_contracts
        )


def _write_concept_sets(attrs: dict[str, GroupAttrs], sets: ConceptSets) -> None:
    """Write the stated sets onto the groups still in the graph; a group
    folded since they were stated is gone."""
    for gid, anchors in sets.pin_anchors.items():
        if gid in attrs:
            attrs[gid].grain_pin_anchors = anchors
    for gid, outputs in sets.outputs.items():
        if gid not in attrs:
            continue
        attrs[gid].output_concepts = tuple(sorted(outputs))
        attrs[gid].input_concepts = tuple(sorted(sets.inputs[gid]))


def _settle_contracts(
    stmt: _GroupGraphInputs,
    built: _BuiltGroups,
    sets: ConceptSets,
    condition_group_ids: set[str],
) -> None:
    """Color phases, write the concept sets, and set every input contract, the
    FINAL contract and the extent owners."""
    graph, edges, attrs, demand = built.graph, built.edges, built.attrs, stmt.demand
    _color_phases(graph, edges, condition_group_ids)
    _write_concept_sets(
        attrs,
        _concept_sets(graph, edges, attrs, built.buckets, demand, stated=sets),
    )
    key_aggregates_apart(graph, attrs, stmt.keyspace, stmt.environment)
    _refresh_input_contracts(graph, edges, attrs, demand, stmt.keyspace.rows_pair_facts)
    _source_asked_root_keys(attrs, demand.environment)
    _refresh_final_contract(graph, attrs, demand)
    attrs[FINAL_NODE_ID].extent_ownership = elect_extent_owners(
        graph, attrs, stmt.keyspace
    )
    trace_group_graph(
        "phases colored, concept sets written, contracts and extent owners set",
        graph,
        edges,
        attrs,
    )
