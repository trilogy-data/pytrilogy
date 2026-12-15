"""A hub's alternatives resolved: the one parent the graph keeps for a
concept reachable several ways."""

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.models.build_environment import BuildEnvironment

from .constants import (
    EdgeKind,
)
from .edges import (
    EdgeMap,
    add_edge,
)
from .models import ConceptAttrs
from .projection import (
    concept_satisfiable,
)


def _is_datasource_node(
    attrs: dict[str, ConceptAttrs], nid: str, datasource_addresses: frozenset[str]
) -> bool:
    a = attrs.get(nid)
    return (
        a is not None
        and a.derivation == Derivation.ROOT
        and a.address in datasource_addresses
    )


def _lineage_ancestors(
    graph: nx.DiGraph, edges: EdgeMap, node: str, *, follow_alt: bool = True
) -> set[str]:
    """Ancestors of `node` reachable purely through LINEAGE edges (optionally
    excluding ALTERNATIVE-tagged ones, to walk only the committed backbone)."""
    seen: set[str] = set()
    stack = [node]
    while stack:
        n = stack.pop()
        for p in graph.predecessors(n):
            if p in seen:
                continue
            ea = edges.get((p, n))
            if ea is None or ea.kind != EdgeKind.LINEAGE:
                continue
            if not follow_alt and ea.alt_group is not None:
                continue
            seen.add(p)
            stack.append(p)
    return seen


def _datasource_footprint(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    node: str,
    datasource_addresses: frozenset[str],
) -> set[str]:
    """The datasource scans an arm pulls in: its datasource-bound ROOT lineage
    ancestors (inclusive). This is read off the already-built graph, not a
    re-derivation of source-resolution logic."""
    return {
        n
        for n in (_lineage_ancestors(graph, edges, node) | {node})
        if _is_datasource_node(attrs, n, datasource_addresses)
    }


def _remove_node(graph: nx.DiGraph, edges: EdgeMap, n: str) -> None:
    for p in list(graph.predecessors(n)):
        edges.pop((p, n), None)
    for s in list(graph.successors(n)):
        edges.pop((n, s), None)
    graph.remove_node(n)


def _backbone_datasource_nodes(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    datasource_addresses: frozenset[str],
    sink_ids: set[str],
) -> set[str]:
    """Datasource scans the query already performs along NON-alternative
    lineage: the context an arm's cost is measured against. An arm reusing one
    of these adds no new scan."""
    roots: set[str] = set()
    for sink in sink_ids:
        if sink not in graph:
            continue
        for anc in _lineage_ancestors(graph, edges, sink, follow_alt=False) | {sink}:
            if _is_datasource_node(attrs, anc, datasource_addresses):
                roots.add(anc)
    return roots


def _pick_alternative(
    alts: list[str],
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
    committed: set[str],
) -> str:
    """Score each arm and keep the best: satisfiable first, then maximal reuse of
    already-committed scans, then fewest new scans, then shallowest, then lowest
    address (deterministic). `max` returns the first of equal-key elements, so
    iterating address-sorted makes ties resolve to the lowest address."""

    def key(nid: str) -> tuple[int, int, int, int]:
        origin = environment.alias_origin_lookup.get(attrs[nid].address)
        satisfiable = origin is not None and concept_satisfiable(
            origin, set(datasource_addresses)
        )
        fp = _datasource_footprint(graph, edges, attrs, nid, datasource_addresses)
        return (
            1 if satisfiable else 0,
            len(fp & committed),
            -len(fp - committed),
            -len(_lineage_ancestors(graph, edges, nid)),
        )

    return max(sorted(alts), key=key)


def _contract_hub(
    graph: nx.DiGraph, edges: EdgeMap, hub: str, winner: str, sinks: set[str]
) -> None:
    """Redirect the hub's successors onto the chosen arm, then drop the hub. A
    hub that was itself a sink hands its sink role to the winner."""
    for succ in list(graph.successors(hub)):
        ea = edges.get((hub, succ))
        kind = ea.kind if ea is not None else EdgeKind.LINEAGE
        if succ != winner and not graph.has_edge(winner, succ):
            add_edge(graph, edges, winner, succ, kind)
    hub_is_sink = hub in sinks
    _remove_node(graph, edges, hub)
    if hub_is_sink:
        sinks.discard(hub)
        sinks.add(winner)


def _prune_orphan_branch(
    graph: nx.DiGraph, edges: EdgeMap, start: str, sinks: set[str]
) -> None:
    """Drop a losing arm: the start node and any lineage ancestor that, having
    lost its only consumer, now feeds nothing. Cascades up but stops at nodes
    still shared with a surviving arm (they keep another successor) and never
    removes a sink."""
    if start not in graph:
        return
    candidates = {start} | _lineage_ancestors(graph, edges, start)
    changed = True
    while changed:
        changed = False
        for n in list(candidates):
            if n not in graph or n in sinks:
                continue
            if graph.out_degree(n) == 0:
                _remove_node(graph, edges, n)
                candidates.discard(n)
                changed = True


def resolve_alternatives(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
    sink_ids: set[str],
) -> None:
    """Collapse every pseudonym hub to its cheapest satisfiable arm.

    Hubs are processed in a stable order; each pick folds its scan footprint into
    `committed`, so correlated hubs (two struct fields drawn from the same pair
    of arrays) converge on one array rather than scanning both. Afterward no
    ALTERNATIVE-tagged edge remains and the graph is AND-only again."""
    hubs = sorted({v for (_, v), a in edges.items() if a.alt_group is not None})
    if not hubs:
        return
    sinks = set(sink_ids)
    committed = _backbone_datasource_nodes(
        graph, edges, attrs, datasource_addresses, sinks
    )
    for hub in hubs:
        if hub not in graph:
            continue
        alts = sorted(
            p
            for p in graph.predecessors(hub)
            if (ea := edges.get((p, hub))) is not None and ea.alt_group is not None
        )
        if not alts:
            continue
        winner = _pick_alternative(
            alts, graph, edges, attrs, environment, datasource_addresses, committed
        )
        committed |= _datasource_footprint(
            graph, edges, attrs, winner, datasource_addresses
        )
        _contract_hub(graph, edges, hub, winner, sinks)
        for loser in alts:
            if loser != winner:
                _prune_orphan_branch(graph, edges, loser, sinks)
