"""The components a discovery's concept graph splits into, with rowset
islands welded to their consumers."""

from collections.abc import Sequence
from typing import TYPE_CHECKING

from trilogy.core import graph as gx
from trilogy.core.enums import Derivation, Granularity
from trilogy.core.models.build_args import BuildConceptArgs
from trilogy.core.models.build_concept import BuildAggregateWrapper, BuildConcept
from trilogy.core.models.build_environment import BuildEnvironment, EnvCache
from trilogy.core.models.build_items import BuildFilterItem
from trilogy.core.models.build_lineage import BuildRowsetItem
from trilogy.core.processing.discovery_utility import _anchor_nodes, _reads_through
from trilogy.core.union_find import find

if TYPE_CHECKING:
    from trilogy.core.graph_models import ReferenceGraph

ROWSET_ISLAND_HUB_PREFIX = "rowset_island~"


def _crossjoinable(concept: BuildConcept) -> bool:
    """Single-row / constant / literal-derived concepts cross-join into any
    component, so they never cause a disconnection (mirrors
    calculate_graph_relevance; the literal-derived extension covers multi-row
    generated values like ``unnest([1,2])`` and derivations over them)."""
    return (
        concept.granularity == Granularity.SINGLE_ROW
        or concept.derivation == Derivation.CONSTANT
        or _literal_derived(concept)
    )


def _literal_derived(concept: BuildConcept, _seen: set[str] | None = None) -> bool:
    """Generated purely from literals, transitively: ``unnest([1,2])``, ``sum(1)``,
    a window over either. No datasource anywhere in the derivation means the value
    can be produced beside any component without a join (these plan as cross
    joins), so it must not count toward disconnection."""
    if concept.derivation == Derivation.CONSTANT:
        return True
    if concept.derivation == Derivation.ROOT or concept.lineage is None:
        return False
    seen = _seen if _seen is not None else set()
    if concept.address in seen:
        return True
    seen.add(concept.address)
    return all(
        _literal_derived(arg, seen)
        for arg in concept.concept_arguments
        if isinstance(arg, BuildConcept)
    )


def _first_component(concept: BuildConcept, comp_of: dict[str, int]) -> int | None:
    return next((comp_of[n] for n in _anchor_nodes(concept) if n in comp_of), None)


def _existence_addresses(concept: BuildConcept) -> set[str]:
    """The set side of a membership (`k in <set>`): planned by its own feeder,
    it filters the left side and is never a row read."""
    lineage = concept.lineage
    if not isinstance(lineage, BuildConceptArgs):
        return set()
    return {c.address for group in lineage.existence_arguments for c in group}


def _graph_sources(concept: BuildConcept) -> list[BuildConcept]:
    """The inputs a derivation is read from, as `add_concept` wires them, less
    a membership's set side: a FILTER's condition args are not join inputs
    unless its content is grainless."""
    if isinstance(concept.lineage, BuildFilterItem):
        sources: Sequence[BuildConcept] = concept.lineage.content_concept_arguments
        if not any(
            s.derivation != Derivation.CONSTANT
            and s.granularity != Granularity.SINGLE_ROW
            for s in sources
        ):
            sources = list(concept.lineage.where.row_arguments)
    else:
        sources = concept.concept_arguments
    sets = _existence_addresses(concept)
    return [s for s in sources if isinstance(s, BuildConcept) and s.address not in sets]


def _reading_anchors(
    concept: BuildConcept, grain_only: dict[str, set[str]], bound: set[str]
) -> list[BuildConcept]:
    """The concepts a derivation's rows are read from: what its lineage reaches
    below the derivations computed from their inputs (ROOT and bound concepts,
    rowset outputs, unnests...). A derivation is producible only where every
    one of them is, so its connectivity is theirs, never its own node's: a
    node whose inputs span components is a bridge nobody declared.
    Crossjoinable inputs and an aggregate's grain-only `by` keys are skipped,
    as their edges are."""
    if not _reads_through(concept, bound):
        return [concept]
    anchors: list[BuildConcept] = []
    seen: set[str] = {concept.address}
    stack = [concept]
    while stack:
        current = stack.pop()
        skipped = grain_only.get(current.address, set())
        for arg in _graph_sources(current):
            if arg.address in seen or arg.address in skipped or _crossjoinable(arg):
                continue
            seen.add(arg.address)
            if _reads_through(arg, bound):
                stack.append(arg)
            else:
                anchors.append(arg)
    return anchors or [concept]


_GRAIN_ONLY_CACHE: EnvCache[dict[str, set[str]]] = EnvCache()


def _aggregate_grain_only_parents(
    environment: BuildEnvironment,
) -> dict[str, set[str]]:
    """Map each aggregate concept address -> the addresses of its grain-only
    ``by`` keys: grain components that are NOT functional inputs of the measure.

    An aggregate can be regrouped to any grain, so an edge from it to its ``by``
    key is not a join relationship and must not bridge otherwise-unconnected
    components. ``add_concept`` adds a graph edge for every ``concept_argument``,
    and an aggregate's ``concept_arguments`` include its ``by`` keys, so
    ``sum(a.measure) by b.key`` would otherwise connect the separate ``a`` and
    ``b`` subgraphs. Mirrors the "aggregate up to an arbitrary grain can be
    joined in later" rule in ``calculate_graph_relevance``.
    """
    # Callers only read the map.
    cached = _GRAIN_ONLY_CACHE.lookup(environment)
    if cached is not None:
        return cached
    return _GRAIN_ONLY_CACHE.store(
        environment, _compute_grain_only_parents(environment)
    )


def _compute_grain_only_parents(
    environment: BuildEnvironment,
) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    for c in environment.concepts.values():
        if not isinstance(c, BuildConcept):
            continue
        if c.derivation != Derivation.AGGREGATE or not c.grain.components:
            continue
        if isinstance(c.lineage, BuildAggregateWrapper):
            measure = c.lineage.function.concept_arguments
        elif c.lineage is not None:
            measure = c.lineage.concept_arguments
        else:
            measure = []
        measure_addrs = {a.address for a in measure if isinstance(a, BuildConcept)}
        if not measure_addrs:
            # Literal measure (sum(1), count(1)): the grain keys ARE the row
            # demand, so those edges are real join relationships.
            continue
        grain_only = set(c.grain.components) - measure_addrs
        if grain_only:
            out[c.address] = grain_only
    return out


def island_rowsets_for_connectivity(
    g: "ReferenceGraph", cg, grain_only: dict[str, set[str]] | None = None
) -> None:
    """Apply the islanding invariant to the undirected connectivity copy ``cg``.

    A rowset is a materialized result: from outside, only its declared outputs
    are reachable, never the base concepts behind its select. The raw graph
    links those internals, so a shared base looks like a phantom bridge to
    another rowset (masking a genuine scoped-join disconnection).

    Severs every edge crossing a rowset boundary, then re-welds (a) each
    rowset's own outputs through its OWN hub, (b) external downstream
    consumers of a declared output, and (c) outputs related across rowsets by
    a scoped-join pseudonym."""
    members_by_rowset: dict[str, list[str]] = {}
    nodes_by_address: dict[str, list[str]] = {}
    rowset_nodes: set[str] = set()
    for node, concept in g.concepts.items():
        if concept.derivation != Derivation.ROWSET:
            continue
        rowset_nodes.add(node)
        nodes_by_address.setdefault(concept.address, []).append(node)
        if isinstance(concept.lineage, BuildRowsetItem):
            members_by_rowset.setdefault(concept.lineage.rowset.name, []).append(node)

    if not rowset_nodes:
        return

    island = rowset_nodes | {
        n for n in cg.nodes if isinstance(n, str) and n.startswith("rowset~")
    }
    cg.remove_edges_from(
        [(u, v) for u, v in cg.edges if (u in island) != (v in island)]
    )

    for name, members in members_by_rowset.items():
        hub = f"{ROWSET_ISLAND_HUB_PREFIX}{name}"
        cg.add_node(hub)
        cg.add_edges_from((hub, m) for m in members if m in cg)
        _weld_rowset_consumers(g, cg, hub, members, island, grain_only or {})

    for node in rowset_nodes:
        concept = g.concepts[node]
        for pseudonym in concept.pseudonyms:
            if pseudonym == concept.address:
                continue
            for other in nodes_by_address.get(pseudonym, []):
                if node in cg and other in cg:
                    cg.add_edge(node, other)


def _weld_rowset_consumers(
    g: "ReferenceGraph",
    cg,
    hub: str,
    members: list[str],
    island: set[str],
    grain_only: dict[str, set[str]],
) -> None:
    """Re-weld through the hub what a rowset's outputs reach downstream: the
    pseudonyms a declared join gave them, and the derivations read off this
    rowset alone (`rs.n * 2`, and derivations over those). A derivation that
    also reads another rowset or a base concept is a join nobody declared, so
    its input edges are severed on every side and it bridges nothing; the gate
    judges it by its inputs (`_reading_anchors`). Only upstream navigation into
    the rowset's base concepts stays severed. A consumer that merely groups
    `by` an output (grain-only parent) is skipped: that edge would bridge
    unrelated models through an aggregate's grouping key, the same bridge
    `_aggregate_grain_only_parents` drops."""
    owned = set(members)
    frontier = list(members)
    while frontier:
        reached: list[str] = []
        for member in frontier:
            member_address = g.concepts[member].address
            for consumer in g.successors(member):
                if consumer in island or consumer not in cg or consumer in owned:
                    continue
                consumer_concept = g.concepts.get(consumer)
                if consumer_concept is None or (member, consumer) in g.pseudonyms:
                    cg.add_edge(hub, consumer)
                    continue
                if member_address in grain_only.get(consumer_concept.address, set()):
                    continue
                inputs = _graph_inputs(g, consumer, grain_only)
                if all(node in owned for node in inputs):
                    cg.add_edge(hub, consumer)
                    owned.add(consumer)
                    reached.append(consumer)
                else:
                    cg.remove_edges_from(
                        [
                            (consumer, node)
                            for node in inputs
                            if cg.has_edge(consumer, node)
                        ]
                    )
        frontier = reached


def _graph_inputs(
    g: "ReferenceGraph", node: str, grain_only: dict[str, set[str]]
) -> list[str]:
    """The concept nodes a derivation node is read from: its predecessors less
    its pseudonyms (a relation, not a read), crossjoinable inputs, its
    grain-only `by` keys and a membership's set side."""
    concept = g.concepts[node]
    skipped = grain_only.get(concept.address, set()) | _existence_addresses(concept)
    return [
        source
        for source in g.predecessors(node)
        if source in g.concepts
        and (source, node) not in g.pseudonyms
        and not _crossjoinable(g.concepts[source])
        and g.concepts[source].address not in skipped
    ]


def _bound_addresses(g: "ReferenceGraph") -> set[str]:
    """Addresses of the concept nodes adjacent to a datasource node, read off
    the datasource nodes rather than every concept's neighbourhood."""
    concepts = g.concepts
    out: set[str] = set()
    for ds in g.datasources:
        for node in (*g.successors(ds), *g.predecessors(ds)):
            concept = concepts.get(node)
            if concept is not None:
                out.add(concept.address)
    return out


def _detach_bridging_derivations(
    g: "ReferenceGraph", cg, grain_only: dict[str, set[str]], bound: set[str]
) -> None:
    """A derivation no datasource binds is producible only where every input
    is, so its node relates nothing: `av + bv` over two unrelated models joined
    them through its own node. Its input edges are dropped, then restored only
    once its inputs sit in one component (a benign chain re-attaches layer by
    layer; a bridge stays loose, and the gate reads it by its anchors)."""
    detached: dict[str, list[str]] = {}
    for node, concept in g.concepts.items():
        if node not in cg or not _reads_through(concept, bound):
            continue
        # a membership's set side relates nothing: severed for good
        sets = _existence_addresses(concept)
        cg.remove_edges_from(
            [
                (node, source)
                for source in g.predecessors(node)
                if source in g.concepts
                and g.concepts[source].address in sets
                and cg.has_edge(node, source)
            ]
        )
        inputs = [i for i in _graph_inputs(g, node, grain_only) if cg.has_edge(node, i)]
        if inputs:
            cg.remove_edges_from([(node, i) for i in inputs])
            detached[node] = inputs
    if not detached:
        return
    component: dict[str, int] = {}
    for i, members in enumerate(gx.connected_components(cg)):
        for member in members:
            component[member] = i
    parent = {i: i for i in set(component.values())}
    restored = True
    while detached and restored:
        restored = False
        for node, inputs in list(detached.items()):
            roots = {find(parent, component[i]) for i in inputs if i in component}
            if len(roots) != 1:
                continue
            parent[find(parent, component[node])] = roots.pop()
            cg.add_edges_from([(node, i) for i in inputs])
            del detached[node]
            restored = True


def _component_map(
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    excluded_addresses: frozenset[str] = frozenset(),
    grain_only: dict[str, set[str]] | None = None,
    bound: set[str] | None = None,
) -> "tuple[dict[str, int], ReferenceGraph]":
    """Build the connectivity map node -> weakly-connected-component id, dropping
    aggregate grain-only edges and islanding rowsets first. Shared by
    ``disconnected_components`` and the connected-equivalent suggestion path so both
    judge reachability identically. Returns the map and the graph it was built on.

    ``excluded_addresses`` are treated as absent for reachability only. A nested
    select must not reach connectivity through the outputs of the construct it
    is the body of (`yr -> rs.yr -> rowset~rs -> rs.oname -> oname` makes two
    unrelated models look joined). Dropped from the undirected COPY only:
    surviving concepts still name these addresses as pseudonyms, so narrowing
    the environment is not an option."""
    if grain_only is None:
        grain_only = _aggregate_grain_only_parents(environment)

    # undirected copy, so edges can be dropped without mutating the shared graph
    cg = g.to_undirected()
    if grain_only:
        for node, concept in g.concepts.items():
            keys = grain_only.get(concept.address)
            if not keys or node not in cg:
                continue
            for neighbor in list(gx.neighbors(cg, node)):
                neighbor_concept = g.concepts.get(neighbor)
                if neighbor_concept is not None and neighbor_concept.address in keys:
                    cg.remove_edge(node, neighbor)

    island_rowsets_for_connectivity(g, cg, grain_only)
    _detach_bridging_derivations(
        g, cg, grain_only, bound if bound is not None else _bound_addresses(g)
    )

    if excluded_addresses:
        for node, concept in g.concepts.items():
            if concept.address in excluded_addresses and node in cg:
                cg.remove_node(node)

    comp_of: dict[str, int] = {}
    for i, component in enumerate(gx.connected_components(cg)):
        for node in component:
            comp_of[node] = i
    return comp_of, g


def connectivity_map(
    environment: BuildEnvironment, g: "ReferenceGraph"
) -> dict[str, int]:
    """`_component_map` over `g` with nothing excluded, for callers running
    several gates over one graph."""
    return _component_map(environment, g)[0]


def disconnected_components(
    environment: BuildEnvironment,
    concepts: list[BuildConcept],
    g: "ReferenceGraph",
    excluded_addresses: frozenset[str] = frozenset(),
    grain_only: dict[str, set[str]] | None = None,
    bound: set[str] | None = None,
    comp_of: dict[str, int] | None = None,
) -> list[list[BuildConcept]]:
    """Partition concepts by true join reachability: two concepts share a group
    iff their reference-graph nodes are in the same weakly-connected component.
    More than one group means a genuinely unconnected set, a missing join or
    merge rather than a grain conflict.

    Pass the resolution's graph as ``g`` to reuse it; otherwise one is built
    from ``environment``. Crossjoinable (single-row/constant) concepts are
    skipped. Aggregate grain-only ``by`` edges are dropped first (see
    ``_aggregate_grain_only_parents``).

    Rowsets are islanded (``island_rowsets_for_connectivity``): a base concept
    reachable only by navigating into a rowset's derivation is not a join
    path; a rowset pairs with one only through a declared relation.

    A derivation sits with the concepts it reads (``_reading_anchors``); one
    whose reads span components also lists those reads, the pairing no
    declared relation connects.

    See ``_component_map`` for ``excluded_addresses``.
    """
    if grain_only is None:
        grain_only = _aggregate_grain_only_parents(environment)
    if bound is None:
        bound = _bound_addresses(g)
    if comp_of is None:
        comp_of, g = _component_map(
            environment, g, excluded_addresses, grain_only, bound
        )

    # concept -> the component id it resolves into; a concept whose nodes are
    # absent from the graph gets a synthetic per-address component so it surfaces
    # rather than silently vanishing.
    buckets: dict[object, list[BuildConcept]] = {}
    placed: set[str] = set()
    for concept in concepts:
        if _crossjoinable(concept) or concept.address in placed:
            continue
        anchors = _reading_anchors(concept, grain_only, bound)
        cids: list[int | str] = []
        for anchor in anchors:
            cid: int | None = _first_component(anchor, comp_of)
            cids.append(f"orphan::{anchor.address}" if cid is None else cid)
        buckets.setdefault(cids[0], []).append(concept)
        placed.add(concept.address)
        if len(set(cids)) == 1:
            continue
        for anchor, bucket in zip(anchors, cids):
            if anchor.address not in placed:
                buckets.setdefault(bucket, []).append(anchor)
                placed.add(anchor.address)

    groups = [sorted(grp, key=lambda c: c.address) for grp in buckets.values()]
    return sorted(groups, key=lambda grp: min(c.address for c in grp))
