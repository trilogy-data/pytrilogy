"""The ROOT grouping rule: relation sides, cosourced components and keyed
root buckets."""

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Granularity, Purpose

from .constants import DepthLabel, EdgeKind
from .edges import EdgeMap, edge_kind, lineage_subgraph, lineage_successors
from .group_rule_base import (
    EnsureAssignedFn,
    NodeItem,
    _add_members,
    _bucket_for,
    _components,
    _lineage_reach,
    _sig_digest,
    _split_by_label,
)
from .models import ConceptAttrs, GroupBucket, RootReason


def _property_key_pairs(
    main_items: list[NodeItem], properties_only: bool = True
) -> list[tuple[str, str]]:
    """(property root, key root) pairs among `main_items`: a property and its
    declared key sit on one entity row, so they co-source even when no lineage
    joins them. A key collapsed onto another identity (scoped join, `merge
    into`) is present under the canonical address only; the mate's pseudonyms
    declare the identity. Without `properties_only`, a key determined by
    another root pairs with it too."""
    node_by_addr = {data.address: node for node, data in main_items}
    node_by_pseudonym: dict[str, str] = {}
    for node, data in main_items:
        for pseudonym in data.pseudonyms:
            node_by_pseudonym.setdefault(pseudonym, node)
    pairs: list[tuple[str, str]] = []
    for node, data in main_items:
        if properties_only and data.purpose != Purpose.PROPERTY:
            continue
        for key_addr in data.keys | data.determining_key_roots:
            key_node = node_by_addr.get(key_addr) or node_by_pseudonym.get(key_addr)
            if key_node is not None and key_node != node:
                pairs.append((node, key_node))
    return pairs


def _relation_side_partitions(
    main_items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
) -> list[list[NodeItem]]:
    """Partition roots by graph connectivity EXCLUDING relation edges.

    A RELATION edge is an authored join-axis equality between two DIFFERENT
    lineages (`union join rank orders.oid order by orders.amt desc =
    customers.rnk`): its sides recombine at a merge ABOVE the computed
    member, never inside one scan. So the axis must not license co-bucketing,
    and the zero-reach bailout in `_cosource_component_groups` must apply per
    side rather than swallowing both sides into one scan bucket (which
    degrades the join to a cross product; no scan can render the computed
    member as a column). Property roots sharing a declared key are FD-related
    (one entity row, one scan) and stay together even when the key itself is
    not demanded. With no relation edges in the graph this returns a single
    partition."""
    relation_pairs = {
        frozenset((u, v))
        for u, v in concept_graph.edges
        if edge_kind(concept_edges, u, v) == EdgeKind.RELATION
    }
    if len(main_items) < 2:
        return [main_items]
    roots = {node for node, _ in main_items}
    lineage = lineage_subgraph(concept_graph, concept_edges)
    if not any(_rooted_on_both_sides(pair, roots, lineage) for pair in relation_pairs):
        return [main_items]
    links = [
        (u, v)
        for u, v in concept_graph.edges
        if frozenset((u, v)) not in relation_pairs
    ]
    # A root the others determine sits on their entity row, so on their side,
    # key or not (`trees` binds `species` beside `tree_id`).
    filter_pairs = _filter_column_pairs(main_items)
    pinned = {column for _, column in filter_pairs}
    entity_links = _property_key_pairs(main_items, properties_only=False)
    by_key: dict[str, list[str]] = defaultdict(list)
    for node, data in main_items:
        if data.purpose == Purpose.PROPERTY:
            for key_addr in data.keys:
                by_key[key_addr].append(node)
    for key_mates in by_key.values():
        entity_links += [(key_mates[0], other) for other in key_mates[1:]]
    links += filter_pairs + [(u, v) for u, v in entity_links if not {u, v} & pinned]
    adjacency: dict[str, set[str]] = defaultdict(set)
    for u, v in links:
        adjacency[u].add(v)
        adjacency[v].add(u)
    partitions: list[list[NodeItem]] = []
    assigned: set[str] = set()
    for seed, _ in main_items:
        if seed in assigned:
            continue
        component = {seed}
        frontier = [seed]
        while frontier:
            current = frontier.pop()
            for neighbor in adjacency.get(current, ()):
                if neighbor not in component:
                    component.add(neighbor)
                    frontier.append(neighbor)
        members = [item for item in main_items if item[0] in component]
        assigned.update(item[0] for item in members)
        partitions.append(members)
    if not _relation_splits(partitions, relation_pairs, roots, lineage):
        return [main_items]
    return partitions


def _filter_column_pairs(main_items: list[NodeItem]) -> list[tuple[str, str]]:
    """A WHERE column sits on the side of the root whose scan reads the WHERE
    (`ConceptAttrs.scan_filtered`), not on its entity's: `city`, `species` or
    `bucket` beside a summary count rolled through a relation filters the
    summary's rows, not the list's (`Cover.filtered_relation_resum_exact`)."""
    filtered = [node for node, data in main_items if data.scan_filtered]
    columns = [node for node, data in main_items if data.where_row_arg]
    return [(f, c) for f in filtered for c in columns]


def _side_roots(node: str, roots: set[str], lineage: nx.DiGraph) -> set[str]:
    if node in roots:
        return {node}
    return nx.ancestors(lineage, node) & roots if node in lineage else set()


def _relation_splits(
    partitions: list[list[NodeItem]],
    relation_pairs: set[frozenset[str]],
    roots: set[str],
    lineage: nx.DiGraph,
) -> bool:
    """Whether the partitions are the sides of a relation: some relation reads
    its two sides from different partitions, and every partition is a side of
    one. A partition reading no side (a bare key output beside a merged axis,
    `city` beside `unnest(...)` merged into `ecoregion_id`) is related to the
    rows by its datasource, not by any edge, so sourcing it apart cross-joins
    it; like a zero-reach root it keeps every root in one scan."""
    separated = False
    sided: set[int] = set()
    for pair in relation_pairs:
        left, right = (
            {
                i
                for i, members in enumerate(partitions)
                if any(node in sides for node, _ in members)
            }
            for sides in (_side_roots(node, roots, lineage) for node in pair)
        )
        separated |= left != right
        sided |= left | right
    return separated and len(sided) == len(partitions)


def _rooted_on_both_sides(
    pair: frozenset[str], roots: set[str], lineage: nx.DiGraph
) -> bool:
    """Whether each side of a relation reads one of these roots. A side that is
    a rowset handle is a leaf no scan sources: the roots then stay one scan,
    and sourcing finds the path to the declared key."""
    return all(_side_roots(node, roots, lineage) for node in pair)


def _is_row_stream_output(
    node: str,
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str],
) -> bool:
    """`node` is an output, or a row-level derivation of it is: its rows are
    rows of the statement, whatever aggregate reads it besides."""
    visited = {node}
    stack = [node]
    while stack:
        cur = stack.pop()
        if concept_attrs[cur].address in output_addresses:
            return True
        for nxt in lineage_successors(concept_graph, concept_edges, cur):
            if nxt in visited or concept_attrs[nxt].derivation in (
                Derivation.AGGREGATE,
                Derivation.GROUP_TO,
                Derivation.UNION,
            ):
                continue
            visited.add(nxt)
            stack.append(nxt)
    return False


def _root_reach(
    node: str,
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
) -> tuple[set[str], bool]:
    """Forward lineage reach of a root, following only LINEAGE edges (a
    d1->d0 ordering rides its own CONSTRAINT edge and is excluded here), and
    whether it feeds a UNION. A UNION consumer is the arm's projection, not a
    shared consumer: roots feeding it converge there the way output roots
    converge at FINAL, so it is recorded as convergence rather than reach."""
    seen: set[str] = set()
    visited = {node}
    stack = [node]
    stacked = False
    while stack:
        cur = stack.pop()
        for nxt in lineage_successors(concept_graph, concept_edges, cur):
            if nxt in visited:
                continue
            if concept_attrs[nxt].derivation == Derivation.UNION:
                stacked = True
                continue
            visited.add(nxt)
            stack.append(nxt)
            # A pure output alias is a 1:1 relabel of its own source, not
            # a shared consumer that forces a join. Counting it as reach
            # is what makes `select x as t` take the split path where
            # `select x` bails to the safe single bucket; walk through it
            # to whatever really consumes it instead.
            if not concept_attrs[nxt].is_rename:
                seen.add(nxt)
    return seen, stacked


def _model_graph(
    main_items: list[NodeItem], concept_graph: nx.DiGraph, concept_edges: EdgeMap
) -> nx.Graph:
    """The concept graph undirected, less memberships, plus each PROPERTY
    root's edge to its KEY root."""
    # A membership (`x in set`) is a side-channel subselect, never a join,
    # so its EXISTENCE edge relates no two models.
    undirected = concept_graph.to_undirected()
    undirected.remove_edges_from(
        (u, v)
        for (u, v), edge in concept_edges.items()
        if edge.kind == EdgeKind.EXISTENCE
    )
    # A PROPERTY root and its KEY root are FD-related even when the
    # lineage graph never joins them (a pure two-alias projection
    # `select cust_id as x, cname as y` has one BASIC per root and
    # no shared consumer); the table binding both is what relates
    # them, and splitting them cross-joins ON 1=1 (cartesian rows).
    # Properties only: two KEYS related through a fact FK (user_id
    # on posts) must NOT co-source; `count(user_id)` reads the
    # users table, not the post FK column's deduped domain.
    for node, key_node in _property_key_pairs(main_items):
        undirected.add_edge(node, key_node)
    return undirected


def _aggregate_reach(
    reaches: list[set[str]], concept_attrs: dict[str, ConceptAttrs]
) -> list[bool]:
    return [
        any(
            concept_attrs[x].derivation in (Derivation.AGGREGATE, Derivation.GROUP_TO)
            for x in reach
        )
        for reach in reaches
    ]


def _link_shared_bindings(
    undirected: nx.Graph, main_items: list[NodeItem], aggregate_reach: list[bool]
) -> None:
    """A PROPERTY root and another root BOUND BY THE SAME DATASOURCE sit on
    one physical row stream (`select group_id as g, nullable_amount as v`:
    the fact binds its FK column beside its property; each root feeds
    only its own rename, so no shared consumer relates them and splitting
    cross-joins ON 1=1 with any WHERE applied to just one leg). Only when
    NEITHER root feeds a grain-collapsing consumer: an aggregate defines
    its own input domain (`count(user_id)` counts the users table, not
    the fact FK column's fan) and must keep its independent source."""
    n = len(main_items)
    for i in range(n):
        node_i, data_i = main_items[i]
        if data_i.purpose != Purpose.PROPERTY or not data_i.datasource_bindings:
            continue
        if aggregate_reach[i]:
            continue
        for j in range(n):
            if i == j or aggregate_reach[j]:
                continue
            node_j, data_j = main_items[j]
            if data_i.datasource_bindings & data_j.datasource_bindings:
                undirected.add_edge(node_i, node_j)


def _link_where_scans(undirected: nx.Graph, main_items: list[NodeItem]) -> None:
    """A WHERE row argument filters every scan of the select's rows: a root
    bound beside it is read under it, aggregate or not. Without a shared
    consumer (a summary serving one aggregate, the trees another) the
    split would read the other scan unfiltered
    (`Rollup.where_filters_every_scan`). A dimension's column filters
    every scan binding its key (`tree_form` the trees, through `species`).
    So does a WHERE aggregate's key, which pairs the gate with the rows
    (`Filters.gate_keys_tie_the_scans`)."""
    n = len(main_items)
    for i in range(n):
        node_i, data_i = main_items[i]
        if (
            not (data_i.where_row_arg or data_i.where_gate_key)
            or not data_i.datasource_bindings
        ):
            continue
        determinants = data_i.keys | data_i.determining_key_roots
        bindings = data_i.datasource_bindings.union(
            *(
                data_k.datasource_bindings
                for _, data_k in main_items
                if data_k.address in determinants
            )
        )
        for j in range(n):
            node_j, data_j = main_items[j]
            if i != j and bindings & data_j.datasource_bindings:
                undirected.add_edge(node_i, node_j)


def _output_components(
    main_items: list[NodeItem],
    reaches: list[set[str]],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str],
) -> tuple[dict[int, int], list[bool]]:
    """Each output root's model component (roots sharing one co-source), and
    whether each root feeds an aggregate. Only roots in the same
    weakly-connected component of the concept graph co-source: roots in
    different components (unrelated models, no join/merge path) only meet at
    a cross-product of single-row aggregates; forcing them into one scan
    yields an unsourceable disconnected root group (`select sum(av), sum(bv)`
    over two unrelated models)."""
    n = len(main_items)
    # `reaches` holds node ids; map to addresses to test membership.
    addr_of = {node: data.address for node, data in main_items}
    output_roots = [
        i
        for i in range(n)
        if addr_of[main_items[i][0]] in output_addresses
        or any(concept_attrs[x].address in output_addresses for x in reaches[i])
    ]
    undirected = _model_graph(main_items, concept_graph, concept_edges)
    aggregate_reach = _aggregate_reach(reaches, concept_attrs)
    _link_shared_bindings(undirected, main_items, aggregate_reach)
    _link_where_scans(undirected, main_items)
    comp_of: dict[str, int] = {}
    for ci, comp in enumerate(nx.connected_components(undirected)):
        for node in comp:
            comp_of[node] = ci
    output_component = {i: comp_of.get(main_items[i][0], -1 - i) for i in output_roots}
    return output_component, aggregate_reach


def _row_streams(
    main_items: list[NodeItem],
    output_component: dict[int, int],
    aggregate_reach: list[bool],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str],
) -> list[bool]:
    """Two output roots whose reach is a ROW STREAM (`upper(name)` beside
    `quantity * 2`) recombine at FINAL as one row stream, and the axis that
    pairs them (the fact's FK) is a datasource fact no lineage edge shows:
    sourced apart, the merge has nothing to join on (`ON 1=1`). Co-source
    them whatever their component, as the direct spelling `name, quantity`
    is (a leaf output has no reach, so it never splits). An aggregate
    defines its own input domain and keeps its independent source, unless
    its input is a row of the statement besides (`customer_id` beside
    `count(customer_id) by *`)."""
    return [
        i in output_component
        and (
            not aggregate_reach[i]
            or _is_row_stream_output(
                main_items[i][0],
                concept_graph,
                concept_edges,
                concept_attrs,
                output_addresses,
            )
        )
        for i in range(len(main_items))
    ]


def _cosource_component_groups(
    main_items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str],
) -> list[list[NodeItem]]:
    """The co-source decision for one side-partition of root concepts: reach
    overlap unions, the zero-reach single-bucket bailout, and output-converging
    co-sourcing. See `partition_roots` for the full rules."""
    walked = [
        _root_reach(node, concept_graph, concept_edges, concept_attrs)
        for node, _ in main_items
    ]
    reaches = [reach for reach, _ in walked]
    feeds_union = [stacked for _, stacked in walked]
    # Bail out to one bucket if any root has zero reach; see partition_roots.
    can_split = bool(main_items) and all(reaches)
    if not can_split:
        return [list(main_items)] if main_items else []

    n = len(main_items)
    # Co-source roots that converge at the query output projection: each
    # output root maps to its concept-graph component id, and roots sharing
    # one merge.
    output_component: dict[int, int] = {}
    aggregate_reach: list[bool] = []
    if output_addresses:
        output_component, aggregate_reach = _output_components(
            main_items,
            reaches,
            concept_graph,
            concept_edges,
            concept_attrs,
            output_addresses,
        )
    row_stream = _row_streams(
        main_items,
        output_component,
        aggregate_reach,
        concept_graph,
        concept_edges,
        concept_attrs,
        output_addresses,
    )
    related = [
        (i, j)
        for i in range(n)
        for j in range(i + 1, n)
        if reaches[i] & reaches[j]
        or (i in output_component and output_component[i] == output_component.get(j))
        or (row_stream[i] and row_stream[j])
        or (feeds_union[i] and feeds_union[j])
    ]
    return [
        [main_items[i] for i in member_indices]
        for member_indices in _components(n, related)
    ]


def _feeds_only_global_aggregates(
    node: str,
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str],
) -> bool:
    """Every path from `node` ends at a `by *` aggregate, through row-level
    BASIC/FILTER steps only: its rows exist only to be collapsed into a
    constant of the query, which the aggregate sources on its own."""
    visited = {node}
    stack = [node]
    while stack:
        cur = stack.pop()
        succs = list(concept_graph.successors(cur))
        if not succs or concept_attrs[cur].address in output_addresses:
            return False
        for nxt in succs:
            if edge_kind(concept_edges, cur, nxt) != EdgeKind.LINEAGE:
                return False
            data = concept_attrs[nxt]
            if data.derivation == Derivation.AGGREGATE:
                # only a written `by *` is a constant of the query; a bare
                # total is the select's own aggregate over its rows
                # (`select sum(pred)`, `SelectGrain.bare_is_select_grain`)
                if (
                    not set(data.grain_components) <= {ALL_ROWS_ADDRESS}
                    or not data.fixed_grain
                ):
                    return False
                continue
            if data.derivation not in (Derivation.BASIC, Derivation.FILTER):
                return False
            if nxt not in visited:
                visited.add(nxt)
                stack.append(nxt)
    return True


def _global_aggregate_inputs(
    main_items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str],
) -> list[NodeItem]:
    """Roots read only by `by *` aggregates, on no table the other roots read.
    Left in the row stream they cross-join their whole table onto its rows
    (#953); the aggregate's one-row result is all the rows need. Under a WHERE
    see `_peel_exact_under_where`."""
    peeled = [
        (n, d)
        for n, d in main_items
        if not (d.scan_filtered or d.relation_only)
        and d.datasource_bindings
        and _feeds_only_global_aggregates(
            n, concept_graph, concept_edges, concept_attrs, output_addresses
        )
    ]
    peeled_nodes = {n for n, _ in peeled}
    rest = [(n, d) for n, d in main_items if n not in peeled_nodes]
    rest_bindings = {b for _, d in rest for b in d.datasource_bindings}
    if not rest or any(d.datasource_bindings & rest_bindings for _, d in peeled):
        return []
    if not _peel_exact_under_where(
        peeled, rest, concept_graph, concept_edges, concept_attrs, output_addresses
    ):
        return []
    return peeled


def _peel_exact_under_where(
    peeled: list[NodeItem],
    rest: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str],
) -> bool:
    """A WHERE filters every scan of the select's rows, and a select's
    aggregate reads the rows it kept. When no atom reads a peeled table and it
    shares no column the row stream could join it on, those rows are the
    peeled table's whole whenever the row stream kept a row, and none
    otherwise: an existence gate. A selected value that reads the total
    beside the kept rows holds it already (no kept row, no value), so when
    every one does the peel reads the table once instead of once per kept row
    (#972). A value of the total alone keeps the scan in the row stream."""
    where_args = [n for n, d in concept_attrs.items() if d.where_row_arg]
    if not where_args:
        return True
    filtered = set(where_args).union(
        *(nx.ancestors(concept_graph, n) for n in where_args)
    )
    peeled_bindings = frozenset().union(*(d.datasource_bindings for _, d in peeled))
    if filtered & {n for n, _ in peeled} or any(
        concept_attrs[n].datasource_bindings & peeled_bindings for n in filtered
    ):
        return False
    peeled_columns = frozenset().union(*(d.datasource_columns for _, d in peeled))
    if any(d.datasource_columns & peeled_columns for _, d in rest):
        return False
    reads_total, reads_rows = (
        _selected_readers(
            [n for n, _ in items],
            concept_graph,
            concept_edges,
            concept_attrs,
            output_addresses,
        )
        for items in (peeled, rest)
    )
    return bool(reads_total) and reads_total <= reads_rows


def _selected_readers(
    nodes: list[str],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    output_addresses: frozenset[str],
) -> set[str]:
    """The selected columns whose lineage reads any of `nodes`.
    `output_addresses` holds the WHERE's row arguments too; those are not
    selected values."""
    seen = set(nodes).union(
        *(
            _lineage_reach(n, lineage_successors, concept_graph, concept_edges)
            for n in nodes
        )
    )
    return {
        n
        for n in seen
        if concept_attrs[n].address in output_addresses
        and not concept_attrs[n].where_row_arg
    }


def _holds(
    members: list[NodeItem],
    concept_attrs: dict[str, ConceptAttrs],
    test: Callable[[ConceptAttrs], bool],
) -> bool:
    return any(test(concept_attrs[node]) for node, _ in members)


def _filtered_scans_with_filter_columns(
    components: list[list[NodeItem]], concept_attrs: dict[str, ConceptAttrs]
) -> list[list[NodeItem]]:
    """A scan-filtered root reads the WHERE on its own scan, so it is sourced
    with the WHERE's row columns: split from them, its scan hosts no atom and
    reads every row (`min(min(height) by tree_form)` beside `min(min(height)
    by city)` under `city = 'A'`)."""
    filtered = [_holds(m, concept_attrs, lambda a: a.scan_filtered) for m in components]
    filters = [_holds(m, concept_attrs, lambda a: a.where_row_arg) for m in components]
    if not any(f and not w for f, w in zip(filtered, filters)):
        return components
    merged = [m for m, f, w in zip(components, filtered, filters) if f or w]
    if len(merged) < 2:
        return components
    rest = [m for m, f, w in zip(components, filtered, filters) if not (f or w)]
    return [[item for members in merged for item in members], *rest]


def partition_roots(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """Partition root concepts into independent scan buckets per label.

    Two roots co-source iff their downstream lineage reach overlaps: a
    shared consumer (aggregate, basic, etc.) means the planner has to
    join them into one row stream. Disjoint reach means the two roots
    feed entirely separate sub-plans that only meet again at a later
    cross-product merge (e.g. two global aggregates joined 1=1), so
    they can be sourced independently.

    Splitting is only safe when the concept graph proves independence:
    every non-existence root has non-zero reach. A zero-reach root is a
    leaf SELECT output or an inline WHERE filter arg (``date.year=2024``)
    whose membership in a row stream is implicit: the d1 condition node
    isn't materialized in the concept graph and the datasource FK that
    ties it to a fact table lives elsewhere. With no signal to place it,
    everything stays in one bucket so no filter is dropped.

    Reach is also extended to the query's output projection: roots whose
    lineage lands in ``output_addresses`` all recombine at the FINAL node,
    so they are co-sourced even when their concept-graph reach is disjoint.
    Every output column is a separate leaf here (the projection that unifies
    them is only added to the group graph later), so without this they would
    split and the FINAL merge would degrade to a ``1=1`` cross product (four
    customer attributes, each feeding only its own SELECT alias).

    Existence-only roots (concepts only referenced as existence_args)
    always stay in their own buckets so the existence wiring picks them
    up as side-channel sources.
    """
    reads = _RootReads(concept_graph, concept_edges, concept_attrs, output_addresses)
    buckets: list[GroupBucket] = []
    for label_value, sub_items in _split_by_label(items).items():
        split = _split_root_items(sub_items, reads)
        buckets += _keyed_root_buckets(label_value, split.main, reads)
        buckets += [
            _component_bucket(label_value, members, "global_input")
            for members in _cosource_with(split.global_inputs, reads)
        ]
        buckets += _coarse_root_buckets(label_value, split.coarse)
        if split.single_row:
            # Distinct id from the keyed `grp:root:root:∅` bucket so they stay
            # separate scans the FINAL node cross-joins.
            buckets.append(
                _root_bucket(
                    label_value, RootReason.SINGLE_ROW, split.single_row, "single_row"
                )
            )
        buckets += [
            _root_bucket(
                label_value,
                RootReason.EXISTENCE,
                [(node, data)],
                f"existence:{data.address}",
            )
            for node, data in split.existence_only
        ]
    return buckets


@dataclass(frozen=True)
class _RootReads:
    """What every root-partition step reads of the concept graph."""

    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    output_addresses: frozenset[str]


@dataclass(frozen=True)
class _RootSplit:
    """One label's roots by the kind of bucket they go to."""

    existence_only: list[NodeItem]
    single_row: list[NodeItem]
    coarse: list[NodeItem]
    global_inputs: list[NodeItem]
    main: list[NodeItem]


def _split_root_items(sub_items: list[NodeItem], reads: _RootReads) -> _RootSplit:
    existence_only_nodes = [(n, d) for n, d in sub_items if d.existence_only]
    main_items = [(n, d) for n, d in sub_items if not d.existence_only]
    # Single-row roots (a grand-total precomputed value, a constant, a `<*>`
    # watermark) join by cross product, never by a key. Co-bucketing one with
    # keyed roots from a different scan yields an unsourceable group (no join
    # key links a grand-total table to a dimension), and a zero-reach
    # single-row output would otherwise force the
    # conservative single-bucket bailout to swallow every keyed root. Pull
    # them out: same-source single rows still share one scan (one bucket
    # together), and the FINAL node cross-joins them onto the keyed plan.
    # A scan-filtered root reads a finer table under the WHERE, so it is
    # no single-row scan: it stays with the filter columns.
    single_row_items = [
        (n, d)
        for n, d in main_items
        if d.granularity == Granularity.SINGLE_ROW and not d.scan_filtered
    ]
    main_items = [
        (n, d)
        for n, d in main_items
        if d.granularity != Granularity.SINGLE_ROW or d.scan_filtered
    ]
    coarse_items = [(n, d) for n, d in main_items if d.coarse_rolled]
    main_items = [(n, d) for n, d in main_items if not d.coarse_rolled]
    global_inputs = _global_aggregate_inputs(
        main_items,
        reads.concept_graph,
        reads.concept_edges,
        reads.concept_attrs,
        reads.output_addresses,
    )
    peeled_nodes = {n for n, _ in global_inputs}
    main_items = [(n, d) for n, d in main_items if n not in peeled_nodes]
    return _RootSplit(
        existence_only_nodes, single_row_items, coarse_items, global_inputs, main_items
    )


def _cosource_with(items: list[NodeItem], reads: _RootReads) -> list[list[NodeItem]]:
    return _cosource_component_groups(
        items,
        reads.concept_graph,
        reads.concept_edges,
        reads.concept_attrs,
        reads.output_addresses,
    )


def _keyed_root_buckets(
    label: str, main_items: list[NodeItem], reads: _RootReads
) -> list[GroupBucket]:
    """The keyed roots' row streams: co-sourced per relation side."""
    component_groups: list[list[NodeItem]] = []
    for side_items in _relation_side_partitions(
        main_items, reads.concept_graph, reads.concept_edges
    ):
        component_groups.extend(_cosource_with(side_items, reads))
    component_groups = _filtered_scans_with_filter_columns(
        component_groups, reads.concept_attrs
    )
    kind = "split" if len(component_groups) > 1 else None
    return [_component_bucket(label, members, kind) for members in component_groups]


def _coarse_root_buckets(label: str, coarse_items: list[NodeItem]) -> list[GroupBucket]:
    coarse_by_grain: dict[frozenset[str], list[NodeItem]] = defaultdict(list)
    for node, data in coarse_items:
        coarse_by_grain[data.grain_components].append((node, data))
    buckets: list[GroupBucket] = []
    for grain, members in coarse_by_grain.items():
        bucket = _root_bucket(
            label,
            RootReason.ENTITY,
            members,
            # not `dim:`: an entity peel onto the same key reads the
            # dimension's table, which stores no rolled value
            f"rolled:{'|'.join(sorted(grain))}",
        )
        bucket.dim_keys = grain
        buckets.append(bucket)
    return buckets


def _component_bucket(
    label: str, members: list[NodeItem], kind: str | None
) -> GroupBucket:
    """A co-sourced scan: the label's one row stream, or under `kind` one of
    several, told apart by its members."""
    if kind is None:
        return _root_bucket(label, RootReason.ROW_STREAM, members)
    digest = _sig_digest([data.address for _, data in members])
    return _root_bucket(label, RootReason.COMPONENT, members, f"{kind}:{digest}")


def _root_bucket(
    label: str,
    reason: RootReason,
    members: list[NodeItem],
    discriminator: str = "",
) -> GroupBucket:
    bucket = _bucket_for(DepthLabel.ROOT, Derivation.ROOT, frozenset(), label=label)
    bucket.reason = reason
    bucket.discriminator = discriminator
    _add_members(bucket, members)
    return bucket
