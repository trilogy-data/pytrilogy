"""The AGGREGATE grouping rule: grouped and standard aggregates by grouping
mode."""

from collections import defaultdict

from trilogy.core import graph as nx
from trilogy.core.enums import AggregateGroupingMode, Derivation, FunctionType

from .constants import REPEAT_BLIND_AGGREGATES, DepthLabel
from .edges import EdgeMap, existence_predecessors, lineage_predecessors
from .group_rule_base import (
    EnsureAssignedFn,
    NodeItem,
    _add_member,
    _add_members,
    _bucket_for,
    _by_shape,
    _components,
    _lineage_layers,
    _lineage_reach,
    _sig_digest,
    _stop_signature,
)
from .models import ConceptAttrs, GroupBucket, nulls_grouping_keys


def _apply_grouping_mode(
    bucket: GroupBucket,
    grouping_mode: AggregateGroupingMode | None,
    *extra: str,
) -> None:
    """Record an aggregate's GROUP BY mode on its bucket. A pass's members are
    partitioned apart from standard aggregates before any bucket is built
    (`partition_aggregates`), so the mode needs no id segment of its own.
    ``extra`` appends discriminator segments for rules that also split on
    their own signature."""
    segments: list[str] = []
    if grouping_mode is not None:
        bucket.grouping_mode = grouping_mode
    segments += extra
    if segments:
        bucket.discriminator = ":".join(segments)


def partition_aggregates(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """Partition aggregates by output grain and required input grain.

    Two aggregates at the same output grain can share one input stream only
    when their arguments are valid at the same row grain. For example,
    `count(customer_id)` and `sum(account_balance)` both read customer-grain
    rows and can share; `count(order_id)` and `sum(line_amount)` split when the
    latter needs line-grain rows.

    STANDARD aggregates split by ``input_grain`` (the row grain their arguments
    need). ROLLUP/CUBE/GROUPING_SETS aggregates instead co-source by *upstream
    population*: members at the same output grain and mode whose
    stop-signatures are equal or nest assemble into one combined fact and roll
    up once. Equal signatures cover differing argument sub-grains over a shared
    root (a line-grain sum beside store-grain dimensions); nesting covers a
    shared root plus same-grain derived transforms (row measures beside
    ``group(..) by order, item`` values at that same row grain). One ROLLUP CTE
    per source, rejoined on the grouping dims, is fragile (null-safety on
    rolled-up keys) and slower."""
    standard = [(n, d) for n, d in items if not nulls_grouping_keys(d.grouping_mode)]
    grouped = [(n, d) for n, d in items if nulls_grouping_keys(d.grouping_mode)]
    buckets = _partition_standard_aggregates(
        standard, concept_graph, concept_edges, concept_attrs
    )
    buckets += _partition_grouped_aggregates(
        grouped,
        concept_graph,
        concept_edges,
        concept_attrs,
        primary_group,
        ensure_assigned,
    )
    return buckets


def _arg_rowset_populations(
    node: str,
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
) -> frozenset[str]:
    """Rowset labels an aggregate's arguments read from. A rowset is an opaque
    row population: two same-grain aggregates whose arguments live in different
    rowsets cannot share one input stream; the shared scan would cross-join
    the bodies and fan each argument by the other side's cardinality (two
    global counts over an `except(...)` and a `union(...)` rowset). The walk
    stops AT a rowset member; the body behind it is a separate planning scope."""
    pops: set[str] = set()
    visited: set[str] = {node}
    stack: list[str] = [node]
    while stack:
        current = stack.pop()
        for pred in lineage_predecessors(concept_graph, concept_edges, current):
            if pred in visited:
                continue
            visited.add(pred)
            rowset = concept_attrs[pred].boundary
            if rowset is not None:
                pops.add(rowset)
                continue
            stack.append(pred)
    return frozenset(pops)


AggKey = tuple[str, DepthLabel, frozenset[str], frozenset[str], frozenset[str]]


def _fold_distinct_rewritable_buckets(
    entries: dict[AggKey, list[NodeItem]],
) -> dict[AggKey, set[str]]:
    """Fold a coarser-input-grain bucket whose every member is a
    distinct-rewritable COUNT into a sibling bucket whose input grain nests
    it, returning the target-key -> member-address map of counts that must
    render COUNT(DISTINCT ...) there.

    Two same-output-grain aggregates normally split when their arguments need
    different row grains (`sum(return_quantity)` reads return lines,
    `count(order_id)` reads deduped orders). But a count OF A KEY is
    DISTINCT-counting by definition, so its dedup folds into the aggregate and
    the split (sibling CTE + re-join at the output grain) is pure overhead.

    Nesting is LITERAL membership in the finer stream's row identity (its
    input grain plus the shared output grain, so an output key rides as the
    GROUP BY key beside the finer-grain rows). Deliberately NOT an FD closure:
    `post_id` FD-determines `user_id`, but a count of `user_id` beside
    post-grain sums must still count over the USER population, not the users
    reachable through posts. Nor onto a stream that binds a counted key
    partially (a `~order_id` shipments fact): it carries only a subset of the
    key's values."""
    distinct_by_key: dict[AggKey, set[str]] = defaultdict(set)
    changed = True
    while changed:
        changed = False
        for key in sorted(entries, key=repr):
            _label, _depth_label, grain, input_grain, populations = key
            if not input_grain or input_grain == grain:
                continue
            members = entries[key]
            if not all(d.aggregate_distinct_rewritable for _, d in members):
                continue
            for target in sorted(entries, key=repr):
                if target == key or target[:3] != key[:3] or target[4] != populations:
                    continue
                target_grain = target[3]
                # Only fold onto a genuine finer row stream, never onto a
                # bucket already at its output grain (no shared dedup to save,
                # and an out-grain stream rarely determines the counted key).
                if not target_grain or target_grain == target[2]:
                    continue
                if not (set(input_grain) <= set(target_grain) | set(target[2])):
                    continue
                if any(
                    d.counted_key in t.aggregate_partial_keys
                    for _, d in members
                    for _, t in entries[target]
                ):
                    continue
                entries[target].extend(members)
                distinct_by_key[target] |= {d.address for _, d in members}
                distinct_by_key[target] |= distinct_by_key.pop(key, set())
                del entries[key]
                changed = True
                break
            if changed:
                break
    return distinct_by_key


def _key_streams(
    layer: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
) -> list[list[NodeItem]]:
    """`layer`, less the aggregates of a key that a sibling's rows hold in part:
    a total of another aggregate reads that aggregate's rows, which lack a key
    its source binds `~` and has no row for (`count(city) by *` beside `sum(x)
    by *` and `sum(x) by city`)."""
    below = {
        node: [
            concept_attrs[pred]
            for pred in lineage_predecessors(concept_graph, concept_edges, node)
        ]
        for node, _ in layer
    }
    totals = {
        node
        for node, reads in below.items()
        if any(r.derivation == Derivation.AGGREGATE for r in reads)
    }
    partial = {
        address
        for node in totals
        for read in below[node]
        if read.derivation == Derivation.AGGREGATE
        for address in read.aggregate_partial_keys
    }
    keyed = {
        node
        for node, reads in below.items()
        if node not in totals and any(r.address in partial for r in reads)
    }
    if not keyed:
        return [layer]
    return [
        [(n, d) for n, d in layer if n not in keyed],
        [(n, d) for n, d in layer if n in keyed],
    ]


def _partition_standard_aggregates(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
) -> list[GroupBucket]:
    entries: dict[AggKey, list[NodeItem]] = {}
    for node, data in items:
        populations = _arg_rowset_populations(
            node, concept_graph, concept_edges, concept_attrs
        )
        key = (
            data.label,
            data.depth_label,
            data.grain_components,
            data.aggregate_input_grain,
            populations,
        )
        entries.setdefault(key, []).append((node, data))
    distinct_by_key = _fold_distinct_rewritable_buckets(entries)
    groups = [
        (key, layer_index, layer)
        for key, members in entries.items()
        for layer_index, layer in enumerate(
            stream
            for whole in _lineage_layers(members, concept_graph, concept_edges)
            for stream in _key_streams(
                whole, concept_graph, concept_edges, concept_attrs
            )
        )
    ]
    buckets: list[GroupBucket] = []
    for key, layer_index, layer, split in _split_cyclic_groups(
        groups, concept_graph, concept_edges
    ):
        label, depth_label, grain, input_grain, populations = key
        bucket = _bucket_for(depth_label, layer[0][1].derivation, grain, label=label)
        segments: list[str] = []
        if input_grain and input_grain != grain:
            segments.append("input:" + "|".join(sorted(input_grain)))
        if populations:
            segments.append("pop:" + "|".join(sorted(populations)))
        # Layer 0 keeps the unsplit group id; only later layers are
        # discriminated.
        if layer_index:
            segments.append(f"layer:{layer_index}")
        if split is not None:
            segments.append(f"split:{split}")
        if segments:
            bucket.discriminator = ":".join(segments)
        if input_grain:
            bucket.aggregate_input_grain = input_grain
        bucket.populations = populations
        layer_addrs = {data.address for _, data in layer}
        bucket.aggregate_distinct_addrs = distinct_by_key.get(key, set()) & layer_addrs
        _add_members(bucket, layer)
        buckets.append(bucket)
    return buckets


def _feeding_predecessors(graph: nx.DiGraph, edges: EdgeMap, node: str) -> list[str]:
    """What `node` reads, rows or a membership's set: a gate beside two sets
    reads both, and each set's condition its own aggregates."""
    return lineage_predecessors(graph, edges, node) + existence_predecessors(
        graph, edges, node
    )


def _split_cyclic_groups(
    groups: list[tuple[AggKey, int, list[NodeItem]]],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
) -> list[tuple[AggKey, int, list[NodeItem], int | None]]:
    """Groups that read each other through their members' lineage, split by
    each member's depth among the aggregates. `_lineage_layers` splits a
    consumer from its producer within one group; across groups, two members
    that are each fine alone can still meet: `min(h) by form`, re-aggregated
    from `min(h) by species`, beside `sum(h) by form`, which a `by species`
    filter beside `min(h) by species` reads, is a cycle of two groups."""
    members = {node for _, _, layer in groups for node, _ in layer}
    ancestors = {
        node: _lineage_reach(node, _feeding_predecessors, concept_graph, concept_edges)
        & (members - {node})
        for node in members
    }
    owner = {
        node: str(i) for i, (_, _, layer) in enumerate(groups) for node, _ in layer
    }
    graph = nx.DiGraph()
    graph.add_nodes_from(owner.values())
    graph.add_edges_from(
        (owner[a], owner[node])
        for node in members
        for a in ancestors[node]
        if owner[a] != owner[node]
    )
    cyclic = {
        int(i)
        for component in nx.strongly_connected_components(graph)
        if len(component) > 1
        for i in component
    }
    if not cyclic:
        return [(key, index, layer, None) for key, index, layer in groups]
    # longest-path depth, capped: a set's existence edge into a gate beside it
    # can close a loop through members that read each other
    depth: dict[str, int] = dict.fromkeys(members, 0)
    for _ in range(len(members)):
        changed = False
        for node in sorted(members):
            want = max((depth[a] + 1 for a in ancestors[node]), default=0)
            if want > depth[node] and want <= len(members):
                depth[node] = want
                changed = True
        if not changed:
            break
    out: list[tuple[AggKey, int, list[NodeItem], int | None]] = []
    for i, (key, index, layer) in enumerate(groups):
        if i not in cyclic:
            out.append((key, index, layer, None))
            continue
        by_depth: dict[int, list[NodeItem]] = defaultdict(list)
        for item in layer:
            by_depth[depth.get(item[0], 0)].append(item)
        out += [(key, index, by_depth[d], d) for d in sorted(by_depth)]
    return out


def _partition_grouped_aggregates(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
) -> list[GroupBucket]:
    """ROLLUP/CUBE/GROUPING_SETS bucketing: union-find merge members at the same
    (label, depth, grain, mode) whose stop-signatures are equal or nest."""
    buckets: list[GroupBucket] = []
    for (label, depth_label, grain, grouping_mode), members in _by_shape(items).items():
        sigs = [
            _stop_signature(
                node,
                Derivation.AGGREGATE,
                concept_graph,
                concept_edges,
                concept_attrs,
                primary_group,
                ensure_assigned,
            )
            for node, _ in members
        ]
        n = len(members)
        nested = [
            (i, j)
            for i in range(n)
            for j in range(i + 1, n)
            if sigs[i] <= sigs[j] or sigs[j] <= sigs[i]
        ]
        for member_indices in _components(n, nested):
            bucket = _bucket_for(depth_label, Derivation.AGGREGATE, grain, label=label)
            shared_sig: frozenset[str] = frozenset().union(
                *(sigs[i] for i in member_indices)
            )
            _apply_grouping_mode(
                bucket, grouping_mode, f"sig:{_sig_digest(shared_sig)}"
            )
            for i in member_indices:
                node, data = members[i]
                if data.aggregate_input_grain:
                    bucket.aggregate_input_grain = frozenset(
                        set(bucket.aggregate_input_grain)
                        | set(data.aggregate_input_grain)
                    )
                _add_member(bucket, node, data)
            # One pass reads one row stream. A count of a key counts at the
            # key's grain, and the stream repeats the key wherever it is
            # finer: a grouping key the counted key does not determine (its
            # rows repeat on a subtotal), or a sibling's finer or foreign
            # input (two facts joined below the pass). DISTINCT on the counted
            # value is the dedup a pass of its own would have had.
            residual = bucket.aggregate_input_grain - grain
            bucket.aggregate_distinct_addrs = {
                members[i][1].address
                for i in member_indices
                if (counted := members[i][1].counted_key) is not None
                and (
                    members[i][1].aggregate_input_grain != frozenset({counted})
                    or residual - {counted}
                )
            }
            bucket.aggregate_first_row_grains = _first_row_grains(
                [members[i][1] for i in member_indices], grain
            )
            buckets.append(bucket)
    return buckets


def _first_row_grains(
    members: list[ConceptAttrs], grain: frozenset[str]
) -> dict[str, frozenset[str]]:
    """Members of one pass whose input rows the shared stream repeats: the
    stream carries a sibling's input grain theirs does not (two facts joined
    below the pass). Each reads the first row per tuple of its own input grain,
    whose grouping keys are one row's, so the dedup never crosses a group.

    A member whose input grain is the grouping grain reads opaque values (a
    `group(..)` it re-aggregates) and is left alone, as is a grouping()
    identity's grain, which never fans the stream; a counted key is DISTINCT."""
    stream = frozenset().union(
        *(
            m.aggregate_input_grain
            for m in members
            if m.aggregate_operator
            not in (FunctionType.GROUPING, FunctionType.GROUPING_ID)
        )
    )
    return {
        m.address: m.aggregate_input_grain | grain
        for m in members
        if m.aggregate_operator not in REPEAT_BLIND_AGGREGATES
        and m.counted_key is None
        and m.aggregate_input_grain - grain
        and not stream <= m.aggregate_input_grain | grain
    }
