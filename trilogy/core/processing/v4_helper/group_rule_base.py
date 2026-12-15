"""The bucket records and reads every grouping rule shares."""

import hashlib
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Sequence

from trilogy.core import graph as nx
from trilogy.core.enums import AggregateGroupingMode, Derivation

from .constants import DepthLabel
from .edges import (
    EdgeMap,
    lineage_predecessors,
    lineage_set_predecessors,
    lineage_successors,
)
from .models import ConceptAttrs, GroupBucket


def _sig_digest(parts: Collection[str]) -> str:
    """Digest of a set of names, order-blind. Stable across processes: group
    ids must not vary with hash salting."""
    sig_repr = "|".join(sorted(parts)) or "none"
    return hashlib.sha256(sig_repr.encode("utf-8")).hexdigest()[:12]


NodeItem = tuple[str, ConceptAttrs]


EnsureAssignedFn = Callable[[Derivation], None]


def _bucket_for(
    depth_label: DepthLabel,
    derivation: Derivation,
    grain: frozenset[str],
    label: str = "",
) -> GroupBucket:
    return GroupBucket(
        depth_label=depth_label,
        derivation=derivation,
        grain_components=grain,
        label=label,
    )


def _split_by_label(items: list[NodeItem]) -> dict[str, list[NodeItem]]:
    """Per-label partition. Two concepts in different sub-graphs (e.g.
    outer query vs. rowset internals) never share a bucket regardless
    of grain or derivation; they're different planning scopes."""
    by_label: dict[str, list[NodeItem]] = defaultdict(list)
    for node, data in items:
        by_label[data.label].append((node, data))
    return by_label


def _add_member(bucket: GroupBucket, node: str, data: ConceptAttrs) -> None:
    bucket.add_member(data.address, node, data.depth_label)


def _add_members(bucket: GroupBucket, items: Iterable[NodeItem]) -> None:
    for node, data in items:
        _add_member(bucket, node, data)


ShapeKey = tuple[str, DepthLabel, frozenset[str], AggregateGroupingMode | None]


def _by_shape(items: list[NodeItem]) -> dict[ShapeKey, list[NodeItem]]:
    """Items sharing `(label, depth_label, grain, grouping_mode)`, keys in
    first-seen order."""
    by_shape: dict[ShapeKey, list[NodeItem]] = defaultdict(list)
    for node, data in items:
        by_shape[
            (data.label, data.depth_label, data.grain_components, data.grouping_mode)
        ].append((node, data))
    return by_shape


def _lineage_layers(
    members: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
) -> list[list[NodeItem]]:
    """Split same-key members into build layers so no bucket holds both a
    member and a CONSUMER of it, through its lineage or through a set whose
    condition reads it (`count(id ? k in (k ? max(x) by k > 4))` by `k`).

    Two aggregates at one output grain normally co-source when their arguments
    need the same row grain. But `count(line ? owc > 1) by order_id` where
    `owc <- count_distinct(wh) by order_id` puts both at order grain over
    line-grain rows, while the count's filtered input reads owc's OUTPUT: one
    CTE cannot compute a value and consume it. Merging them wires
    aggregate->filter->aggregate onto a single node and the group graph
    2-cycles (the strategy builder's cycle guard then raises).

    Layer i holds members whose longest chain of in-bucket lineage ancestors is
    i, so each layer's inputs are complete before it builds. This is the
    aggregate twin of `_feeds_extra_signature_group`'s producer/consumer split
    for BASIC."""
    if len(members) < 2:
        return [members]
    addrs = {node for node, _ in members}
    ancestors = {
        node: _lineage_reach(node, _computed_from, concept_graph, concept_edges)
        & (addrs - {node})
        for node in addrs
    }
    if not any(ancestors.values()):
        return [members]
    # Longest-path layering, relaxation-capped so a (malformed) lineage cycle
    # terminates instead of recursing.
    level: dict[str, int] = dict.fromkeys(addrs, 0)
    for _ in range(len(addrs)):
        changed = False
        for node in addrs:
            want = max((level[a] + 1 for a in ancestors[node]), default=0)
            if want > level[node]:
                level[node] = want
                changed = True
        if not changed:
            break
    by_level: dict[int, list[NodeItem]] = defaultdict(list)
    for node, data in members:
        by_level[level[node]].append((node, data))
    return [by_level[i] for i in sorted(by_level)]


def _computed_from(graph: nx.DiGraph, edges: EdgeMap, node: str) -> list[str]:
    """What `node` is computed from: its rows, and a set its own lineage
    reads. A WHERE membership filters its host's rows and computes nothing."""
    return lineage_predecessors(graph, edges, node) + lineage_set_predecessors(
        graph, edges, node
    )


def _root(uf: list[int], x: int) -> int:
    while uf[x] != x:
        uf[x] = uf[uf[x]]
        x = uf[x]
    return x


def _components(n: int, related: Iterable[tuple[int, int]]) -> list[list[int]]:
    """Connected components of indices 0..n-1 given the related pairs, each in
    index order and ordered by smallest member (group ids derive from bucket
    order)."""
    uf = list(range(n))
    for i, j in related:
        uf[_root(uf, j)] = _root(uf, i)
    groups: dict[int, list[int]] = defaultdict(list)
    for i in range(n):
        groups[_root(uf, i)].append(i)
    return list(groups.values())


def overlap_components(sets: Sequence[Collection[str]]) -> list[list[int]]:
    """Connected components of `sets` (as indices) under sharing an element."""
    first: dict[str, int] = {}
    return _components(
        len(sets),
        [
            (first.setdefault(e, i), i)
            for i, members in enumerate(sets)
            for e in members
        ],
    )


def _stop_signature(
    node: str,
    recurse_through: Derivation,
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
) -> frozenset[str]:
    """Walk lineage ancestors upward, recursing through nodes whose
    derivation matches ``recurse_through`` and stopping at any other
    derivation. Returns the set of primary-group ids the stopping nodes
    belong to. Two nodes with the same stop-set read from the same
    upstream transforms, regardless of how many same-derivation hops sit
    between them.

    Triggers ``ensure_assigned(derivation)`` on each stop so we can look
    up its primary_group id without privileging non-recursing derivations
    in the orchestrator's call order."""
    sig: set[str] = set()
    visited: set[str] = {node}
    stack: list[str] = [node]
    while stack:
        current = stack.pop()
        for pred in lineage_predecessors(concept_graph, concept_edges, current):
            if pred in visited:
                continue
            visited.add(pred)
            pred_derivation = concept_attrs[pred].derivation
            if pred_derivation == recurse_through:
                stack.append(pred)
                continue
            ensure_assigned(pred_derivation)
            gid = primary_group.get(pred)
            if gid is not None:
                sig.add(gid)
    return frozenset(sig)


def _feeds_extra_signature_group(
    node: str,
    extra_gids: frozenset[str],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    primary_group: dict[str, str],
) -> bool:
    """True if `node` is a lineage ANCESTOR of any concept in `extra_gids`,
    i.e. `node` feeds a (non-BASIC, barrier) group the larger-signature node
    consumes. Subset-nest-merging would then place a producer and a consumer
    of that barrier in one bucket, which 2-cycles through the barrier (a BASIC
    feeds a window that a second BASIC reads; a naive nest would merge both
    into one group). Walks lineage out-edges (parent -> child = input ->
    consumer)."""
    targets = {n for n, g in primary_group.items() if g in extra_gids}
    return bool(targets) and not targets.isdisjoint(
        _lineage_reach(node, lineage_successors, concept_graph, concept_edges)
    )


def _lineage_reach(
    node: str,
    step: Callable[[nx.DiGraph, EdgeMap, str], Iterable[str]],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
) -> frozenset[str]:
    reach: set[str] = set()
    stack = [node]
    while stack:
        for nxt in step(concept_graph, concept_edges, stack.pop()):
            if nxt not in reach:
                reach.add(nxt)
                stack.append(nxt)
    return frozenset(reach)
