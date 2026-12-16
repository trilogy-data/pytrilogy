"""The signature grouping rules: filters, basics and windows bucketed by
their stopping signature and grain."""

from collections.abc import Callable
from dataclasses import dataclass
from functools import partial

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation

from .constants import DepthLabel, EdgeKind
from .edges import (
    EdgeMap,
    edge_kind,
    feeds_existence,
    lineage_predecessors,
    lineage_successors,
)
from .group_rule_aggregates import _apply_grouping_mode
from .group_rule_base import (
    EnsureAssignedFn,
    NodeItem,
    _add_member,
    _add_members,
    _bucket_for,
    _by_shape,
    _components,
    _feeds_extra_signature_group,
    _lineage_layers,
    _lineage_reach,
    _sig_digest,
    _split_by_label,
    _stop_signature,
)
from .models import ConceptAttrs, GroupBucket


def _can_merge_nested_signatures(
    left: frozenset[str], right: frozenset[str], root_gids: set[str]
) -> bool:
    if not left or not right:
        return False
    if left <= right:
        smaller = left
    elif right <= left:
        smaller = right
    else:
        return False
    return not smaller & root_gids


def _drop_bypassed_nests(
    merged: list[tuple[int, int]],
    nodes: list[str],
    sigs: list[frozenset[str]],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
) -> list[tuple[int, int]]:
    """Split a bucket whose producer reaches another member through a concept
    the bucket leaves out: the bucket would feed and read that concept's group
    (`b_all` by `*` beside `b_all * x`, with a `case ... b_all` at a coarser
    grain between them). The producer's nested-signature merges go first, its
    equal-signature ones only if those leave the bypass in place. Repeated to
    fixpoint, since a split can strand another member's path."""
    if not any(sigs[i] != sigs[j] for i, j in merged):
        return merged
    paired = {k for pair in merged for k in pair}
    down = {
        k: _lineage_reach(nodes[k], lineage_successors, concept_graph, concept_edges)
        for k in paired
    }
    up = {
        k: _lineage_reach(nodes[k], lineage_predecessors, concept_graph, concept_edges)
        for k in paired
    }
    while True:
        producers = _bypassing_producers(merged, nodes, down, up)
        if not producers:
            return merged
        incident = [pair for pair in merged if set(pair) & producers]
        nested = [pair for pair in incident if sigs[pair[0]] != sigs[pair[1]]]
        dropped = set(nested or incident)
        merged = [pair for pair in merged if pair not in dropped]


def _bypassing_producers(
    merged: list[tuple[int, int]],
    nodes: list[str],
    down: dict[int, frozenset[str]],
    up: dict[int, frozenset[str]],
) -> set[int]:
    out: set[int] = set()
    for component in _components(len(nodes), merged):
        if len(component) < 2:
            continue
        names = {nodes[k] for k in component}
        for a in component:
            for b in component:
                if a != b and nodes[b] in down[a] and (down[a] & up[b]) - names:
                    out.add(a)
    return out


def _partition_by_signature_and_grain(
    items: list[NodeItem],
    own_derivation: Derivation,
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    extra_signature: Callable[[str], frozenset[str]] | None = None,
    allow_signature_subset: bool = False,
    signature_exempt: frozenset[str] = frozenset(),
    merge_terminal_siblings: bool = False,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """Generic signature+grain bucketing. Used for derivations whose
    upstream identity should split buckets even when row-shape (depth /
    grain) matches: BASIC (rename chains, derived columns) and FILTER
    (specialized basics, same scan-compatibility story).

    Within a label, two nodes share a bucket iff their stop-signatures
    are equal AND one's grain is a subset of the other's; the bucket grain
    is the union, so a chain of derivations at progressively finer grains
    still co-sources when they share an upstream.

    ``signature_exempt`` nodes waive only the signature test (the grain
    test still applies): see `partition_filters_by_signature`.

    ``merge_terminal_siblings`` waives the grain test for an equal-signature
    pair nothing downstream reads and whose grain keys are all statement
    outputs: FINAL already relates those keys, so one projection at the union
    grain renders both without asking the upstream for a new key relation
    (a day key beside a warehouse key would force the fact that links them)."""
    rules = _SignatureRules(
        own_derivation,
        concept_graph,
        concept_edges,
        concept_attrs,
        primary_group,
        ensure_assigned,
        extra_signature,
        allow_signature_subset,
        signature_exempt,
        merge_terminal_siblings,
        output_addresses,
    )
    buckets: list[GroupBucket] = []
    for label_value, sub_items in _split_by_label(items).items():
        rows = _signature_rows(sub_items, rules)
        for member_indices in _components(len(rows.nodes), _merged_pairs(rows, rules)):
            buckets.append(_signature_bucket(label_value, member_indices, rows, rules))
    return buckets


@dataclass(frozen=True)
class _SignatureRules:
    """The rule's switches and the graph every signature step reads."""

    own_derivation: Derivation
    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    primary_group: dict[str, str]
    ensure_assigned: EnsureAssignedFn
    extra_signature: Callable[[str], frozenset[str]] | None
    allow_signature_subset: bool
    signature_exempt: frozenset[str]
    merge_terminal_siblings: bool
    output_addresses: frozenset[str]


@dataclass(frozen=True)
class _SignatureRows:
    """One label's nodes, indexed alike: what a pair's merge test reads."""

    items: list[NodeItem]
    nodes: list[str]
    sigs: list[frozenset[str]]
    root_gids: set[str]
    grains: list[frozenset[str]]
    unread: list[bool]
    terminal: list[bool]
    one_scan: list[bool]
    pins: list[frozenset[str]]


def _signature_rows(
    sub_items: list[NodeItem], rules: _SignatureRules
) -> _SignatureRows:
    nodes = [node for node, _ in sub_items]
    sigs = [_node_signature(node, rules) for node in nodes]
    # after the signatures: reading a stop is what assigns its group
    root_gids = (
        {
            gid
            for node, gid in rules.primary_group.items()
            if rules.concept_attrs[node].derivation == Derivation.ROOT
        }
        if rules.allow_signature_subset
        else set()
    )
    grains = [data.grain_components for _, data in sub_items]
    unread = [
        rules.merge_terminal_siblings
        and not lineage_successors(rules.concept_graph, rules.concept_edges, node)
        for node, _ in sub_items
    ]
    terminal = [
        unread[i] and grains[i] <= rules.output_addresses for i in range(len(nodes))
    ]
    one_scan = _one_scan_siblings(sub_items, sigs, root_gids, grains, unread, rules)
    pins = [data.grain_pin_anchors for _, data in sub_items]
    return _SignatureRows(
        sub_items, nodes, sigs, root_gids, grains, unread, terminal, one_scan, pins
    )


def _node_signature(node: str, rules: _SignatureRules) -> frozenset[str]:
    sig = _stop_signature(
        node,
        rules.own_derivation,
        rules.concept_graph,
        rules.concept_edges,
        rules.concept_attrs,
        rules.primary_group,
        rules.ensure_assigned,
    )
    if rules.extra_signature is not None:
        sig |= rules.extra_signature(node)
    return sig


def _one_scan_siblings(
    sub_items: list[NodeItem],
    sigs: list[frozenset[str]],
    root_gids: set[str],
    grains: list[frozenset[str]],
    unread: list[bool],
    rules: _SignatureRules,
) -> list[bool]:
    """Siblings over one scan read its rows, so it already relates their
    keys. Merged only when FINAL has nothing else to pair them through:
    every output is a sibling or a column of that scan (an aggregate pairs
    them on its keys), and no such column is a sibling's grain key (the
    scan is then a contributor carrying the rest). WHERE-only columns are
    no outputs."""
    n = len(sub_items)
    where_only = {
        data.address for data in rules.concept_attrs.values() if data.where_row_arg
    }
    one_scan = []
    for sig in sigs:
        members = [k for k in range(n) if unread[k] and sigs[k] == sig]
        siblings = {sub_items[k][1].address for k in members}
        scan = {
            rules.concept_attrs[node].address
            for node, gid in rules.primary_group.items()
            if gid in sig
        }
        rest = rules.output_addresses - where_only - siblings
        one_scan.append(
            len(sig) == 1
            and sig <= root_gids
            and rest <= scan
            and not rest & frozenset().union(*(grains[k] for k in members))
        )
    return one_scan


def _merged_pairs(
    rows: _SignatureRows, rules: _SignatureRules
) -> list[tuple[int, int]]:
    n = len(rows.nodes)
    merged = [
        (i, j)
        for i in range(n)
        for j in range(i + 1, n)
        if _pair_merges(i, j, rows, rules)
    ]
    return _drop_bypassed_nests(
        merged, rows.nodes, rows.sigs, rules.concept_graph, rules.concept_edges
    )


def _pair_merges(i: int, j: int, rows: _SignatureRows, rules: _SignatureRules) -> bool:
    sigs, grains = rows.sigs, rows.grains
    # a pinned value evaluates on the select's rows, which a
    # sibling at its reads' grain may be kept off (`solid_groups`)
    if rows.pins[i] != rows.pins[j]:
        return False
    signatures_match = sigs[i] == sigs[j] or (
        rows.nodes[i] in rules.signature_exempt
        and rows.nodes[j] in rules.signature_exempt
    )
    signatures_nest = rules.allow_signature_subset and _can_merge_nested_signatures(
        sigs[i], sigs[j], rows.root_gids
    )
    if not signatures_match and not signatures_nest:
        return False
    if signatures_nest and not signatures_match:
        smaller_idx = i if sigs[i] <= sigs[j] else j
        extra = (sigs[i] | sigs[j]) - sigs[smaller_idx]
        if _feeds_extra_signature_group(
            rows.nodes[smaller_idx],
            extra,
            rules.concept_graph,
            rules.concept_edges,
            rules.primary_group,
        ):
            return False
    return (
        grains[i] <= grains[j]
        or grains[j] <= grains[i]
        or (
            sigs[i] == sigs[j]
            and (
                (rows.terminal[i] and rows.terminal[j])
                or (rows.unread[i] and rows.unread[j] and rows.one_scan[i])
            )
        )
    )


def _signature_bucket(
    label: str, member_indices: list[int], rows: _SignatureRows, rules: _SignatureRules
) -> GroupBucket:
    merged_grain: frozenset[str] = frozenset().union(
        *(rows.grains[i] for i in member_indices)
    )
    depths = {rows.items[i][1].depth_label for i in member_indices}
    group_depth = DepthLabel.D1 if DepthLabel.D1 in depths else next(iter(depths))
    shared_sig: frozenset[str] = frozenset().union(
        *(rows.sigs[i] for i in member_indices)
    )
    # Stable signature representation: hash the sorted stop-set so
    # two component-equal sigs produce the same discriminator and
    # two disjoint sigs produce different ones. Group ids include
    # the discriminator so colliding (label, depth, grain) buckets
    # stay distinct.
    discriminator = f"sig:{_sig_digest(shared_sig)}"
    if pin := rows.pins[member_indices[0]]:
        discriminator += f":pin:{'|'.join(sorted(pin))}"
    bucket = _bucket_for(
        depth_label=group_depth,
        derivation=rules.own_derivation,
        grain=merged_grain,
        label=label,
    )
    bucket.discriminator = discriminator
    _add_members(bucket, [rows.items[i] for i in member_indices])
    return bucket


def partition_windows(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """Same-grain windows co-source, except when one reads another's output.
    SQL forbids a window function inside another window's OVER clause
    (`sum(x) over (order by rank() over (...))` is a parser error), so a window
    whose partition/order lineage includes a sibling window needs its own CTE
    over the producer's. Layering is the aggregate rule's producer/consumer
    split applied to the default depth+grain partition."""
    buckets: list[GroupBucket] = []
    for (label, depth_label, grain, grouping_mode), members in _by_shape(items).items():
        for index, layer in enumerate(
            _lineage_layers(members, concept_graph, concept_edges)
        ):
            bucket = _bucket_for(
                depth_label, layer[0][1].derivation, grain, label=label
            )
            # Layer 0 keeps the undiscriminated group id; only later layers are
            # discriminated.
            _apply_grouping_mode(
                bucket, grouping_mode, *(() if index == 0 else (f"wlayer:{index}",))
            )
            _add_members(bucket, layer)
            buckets.append(bucket)
    return buckets


def partition_basics_by_signature(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """Group BASICs by `(label, stop-signature, grain-subset)`. See
    `_partition_by_signature_and_grain` for the full story; BASIC's
    stop walks through other BASICs and stops at any non-BASIC."""
    return _partition_by_signature_and_grain(
        items,
        Derivation.BASIC,
        concept_graph,
        concept_edges,
        concept_attrs,
        primary_group,
        ensure_assigned,
        allow_signature_subset=True,
        merge_terminal_siblings=True,
        output_addresses=output_addresses,
    )


def partition_filters_by_signature(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """FILTERs are specialized BASICs: same scan-compatibility story.
    Two filters that look identical by depth/grain but read from
    disjoint upstreams (one over a basic chain, one over customer roots)
    should not be co-sourced; their disjoint parent groups would form a
    back-edge through any shared downstream consumer.

    That back-edge risk needs a downstream consumer to route through.
    A FILTER that is a projected output AND a lineage sink has none (its
    only consumer is the FINAL merge, which is a sink), so such filters
    recombine into one row anyway and are exempted from the signature
    split (they still must be grain-comparable). Mirrors `partition_roots`'
    output-convergence co-sourcing. Without it, a membership subselect
    requesting several cross-grain `_virt_filter` concepts (HAVING-derived
    existence feeders) sources one CTE per concept plus a merge, instead of
    one feeder CTE."""

    # A FILTER concept that is itself a semijoin RHS (an existence SOURCE, with
    # an outgoing EXISTENCE edge: `pcid in store_buyers`) is functionally an
    # independent sub-query. Co-bucketing two of them forces one shared scan
    # carrying two mutually-exclusive predicates, which can only render as
    # row-preserving CASE columns, blocking predicate pushdown and dim pruning.
    # Give each its own bucket so it sources as a single-predicate WHERE
    # sub-query (mirrors the ROOT `existence:` solos).
    solo_items: list[NodeItem] = []
    shared_items: list[NodeItem] = []
    for node, data in items:
        if feeds_existence(concept_graph, concept_edges, node):
            solo_items.append((node, data))
        else:
            shared_items.append((node, data))

    # `output_addresses` folds in condition args, so a D1 (WHERE-recursion)
    # filter can carry a projected address without being a projected OUTPUT;
    # exempting one would waive the signature split for a node that does have a
    # downstream consumer.
    output_sinks = frozenset(
        node
        for node, data in shared_items
        if concept_attrs[node].address in output_addresses
        and data.depth_label != DepthLabel.D1
        and concept_graph.out_degree(node) == 0
    )

    buckets = _partition_by_signature_and_grain(
        shared_items,
        Derivation.FILTER,
        concept_graph,
        concept_edges,
        concept_attrs,
        primary_group,
        ensure_assigned,
        extra_signature=partial(
            _existence_signature, concept_graph, concept_edges, concept_attrs
        ),
        signature_exempt=output_sinks,
    )
    for node, data in solo_items:
        solo = _bucket_for(
            depth_label=data.depth_label,
            derivation=Derivation.FILTER,
            grain=data.grain_components,
            label=data.label,
        )
        solo.discriminator = f"existence:{concept_attrs[node].address}"
        _add_member(solo, node, data)
        buckets.append(solo)
    return buckets


def _existence_signature(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    node: str,
) -> frozenset[str]:
    return frozenset(
        f"exist:{concept_attrs[pred].address}"
        for pred, _ in concept_graph.in_edges(node)
        if edge_kind(concept_edges, pred, node) == EdgeKind.EXISTENCE
    )
