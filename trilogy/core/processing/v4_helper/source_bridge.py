"""A bridge between the chosen sources: the concepts it carries and its plan."""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from trilogy.core.enums import Derivation
from trilogy.core.graph_models import is_concept_node, node_address
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import is_grain_pinned
from trilogy.core.processing.join_key_groups import without_transits
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    subgraph_concepts,
)
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.v4_helper.network_model import (
    CONNECTOR_NODE_PREFIX,
    SourceNetwork,
    SourceSolution,
)
from trilogy.core.processing.v4_helper.projection import defaults_a_member
from trilogy.core.processing.v4_helper.source_request import (
    BridgePlan,
    SourceRequest,
    _chosen_source_concepts,
    _requested_concepts,
)
from trilogy.utility import unique


def _defers_to_direct(
    network: SourceNetwork, solution: SourceSolution, environment: BuildEnvironment
) -> bool:
    """A one-scan solution is `_direct_source`'s job: it is the renderer for
    a single assignment and knows the grain-aware scoring and the
    force-group the bridge emitter has no reason to apply. Routing it
    through the bridge drops the GROUP BY that collapses a scan at finer
    grain than the request. A union stays here; `_direct_source` cannot
    render one. A solution leaning on an INJECTED binding (a pinned probe
    the graph never offered) is the exception: `_direct_source`'s
    graph-scored select cannot see it, only the bridge emitter's
    `_datasource_renders_probe` path renders it. Likewise a scan that
    computes a merged key through the key's derived origin instead of
    reading a stored column: only the emitter's `renders_derived_key`
    path renders that, and `_direct_source` would re-source the key
    from a stored (possibly partial) column instead."""
    return (
        len(solution.sources) == 1
        and not (sole := network.candidates[solution.sources[0]]).is_union
        and not any(binding.injected for binding in sole.bindings.values())
        and not _renders_merged_key_inline(network, solution, environment)
    )


def _keep_addresses(network: SourceNetwork, solution: SourceSolution) -> set[str]:
    return (
        set(network.terminals)
        | solution.connectors
        | {
            column
            for node in solution.sources
            for owed in network.candidates[node].owes.values()
            for column in owed
        }
    )


def _carry_class(
    bridge_concepts: list[BuildConcept],
    address: str,
    request: SourceRequest,
    network: SourceNetwork,
    solution: SourceSolution,
) -> None:
    """Add the concepts one kept class address needs to `bridge_concepts`."""
    named = any(concept.address == address for concept in bridge_concepts)
    # An already-named address is revisited only when it is a DEMOTED merge
    # key, which no scan can emit off its own columns.
    if named and not _is_demoted_merge_key(
        request.environment.concepts.get(address), request.environment
    ):
        return
    # a requested aggregate is read as itself: another spelling of its
    # value (a WHERE gate's twin) is no column of the rows it is read on
    if any(
        concept.is_aggregate
        and network.equivalence.get(concept.address, concept.address) == address
        for concept in bridge_concepts
    ):
        return
    # A class address is only a label: the representative may spell any
    # member (the `_virt_` canonical, the authored key, a merged key's raw
    # origin), and which one follows from naming, not semantics. Carry, per
    # CHOSEN source, the concept behind the binding that source actually
    # reads (its own side's variant), so each scan materializes its side and
    # the merge joins them on the pseudonym equivalence (the
    # `renders_derived_key` contract downstream). Even for a requested
    # name: a scan chosen beside the table storing the key still renders
    # the key only through its own derived origin. Never the whole class,
    # nor the representative's own concept: an unread member would hand a
    # scan an output it cannot emit, or the join a column the authored FK
    # already provides.
    carried = _chosen_source_concepts(
        request.environment, network, solution.sources, address
    )
    for resolved in carried:
        if not any(concept.address == resolved.address for concept in bridge_concepts):
            bridge_concepts.append(resolved)
    if named or carried:
        return
    # No chosen scan binds the class (a derived connector's alias): carry
    # the address itself, unless a bridge concept already stands for it.
    connector = request.environment.concepts.get(address)
    if connector is not None and not any(
        network.equivalence.get(concept.address, concept.address) == address
        for concept in bridge_concepts
    ):
        bridge_concepts.append(connector)


def _bridge_concepts(
    request: SourceRequest,
    concepts: list[BuildConcept],
    network: SourceNetwork,
    solution: SourceSolution,
    keep_addresses: set[str],
    connector_aliases: list[str],
) -> list[BuildConcept]:
    bridge_concepts = [
        concept
        for concept in concepts
        if network.equivalence.get(concept.address, concept.address) in keep_addresses
    ]
    for address in sorted(keep_addresses):
        _carry_class(bridge_concepts, address, request, network, solution)
    for alias in connector_aliases:
        concept = request.environment.concepts.get(alias)
        if concept is not None and not any(
            existing.address == alias for existing in bridge_concepts
        ):
            bridge_concepts.append(concept)
    _carry_joined_scalars(request, bridge_concepts, network, solution)
    return bridge_concepts


def _carry_joined_scalars(
    request: SourceRequest,
    bridge_concepts: list[BuildConcept],
    network: SourceNetwork,
    solution: SourceSolution,
) -> None:
    """A requested scalar of columns no one chosen scan binds together
    (`len(native_ecoregions) + len(native_biomes)` off two species tables) is
    no scan's column: the merge computes it on the joined rows. Nor is the
    default a joined row takes where it names no member of the scan."""
    carried = {concept.address for concept in bridge_concepts}
    for concept in _requested_concepts(request):
        if concept.address in carried:
            continue
        leaves = _scalar_leaves(concept, carried, request.environment)
        if not leaves:
            continue
        if not defaults_a_member(concept, request.environment) and any(
            _classes(leaves, network)
            <= _classes(network.candidates[node].bindings, network)
            for node in solution.sources
        ):
            continue
        bridge_concepts.append(concept)
        carried.add(concept.address)


def _classes(addresses: Iterable[str], network: SourceNetwork) -> set[str]:
    return {network.equivalence.get(a, a) for a in addresses}


def _scalar_leaves(
    concept: BuildConcept, carried: set[str], environment: BuildEnvironment
) -> set[str] | None:
    """The carried columns a scalar reads, or None when it is no scalar of
    them."""
    if concept.address in carried:
        return {concept.address}
    # a pinned value is evaluated on the select's rows, not the joined ones
    if (
        concept.derivation != Derivation.BASIC
        or concept.lineage is None
        or is_grain_pinned(concept)
    ):
        return None
    leaves: set[str] = set()
    for argument in concept.lineage.concept_arguments:
        found = _scalar_leaves(
            environment.concepts.get(argument.address) or argument,
            carried,
            environment,
        )
        if found is None:
            return None
        leaves |= found
    return leaves


def _bridge_answers(
    request: SourceRequest, bridge_concepts: list[BuildConcept]
) -> bool:
    """A requested concept the bridge cannot carry means the bridge is not an
    answer to THIS request, however good its source pick is: a single-row `<*>`
    watermark (excluded from the search because it joins by cross product, and
    the bridge emitter has no cross join) or a rowset output with no backing
    scan both render as INVALID_REFERENCE. `_direct_source` handles them.

    No carve-out for the terminals the search drops as DECOMPOSABLE: "the
    emitter can compute this inline" is a claim about lineage, and it does not
    survive a parent that is itself only reachable through a rowset body."""
    bridged_addresses = {concept.address for concept in bridge_concepts}
    # a constant is a literal in any projection: `_emit_bridge` carries it
    inline = {c.address for c in request.outputs if _is_constant(c)}
    return {c.address for c in _requested_concepts(request)} - inline <= (
        bridged_addresses
    )


def _keeps_node(
    node: str,
    kept_nodes: set[str],
    network: SourceNetwork,
    keep_addresses: set[str],
) -> bool:
    """Keep concept nodes by ADDRESS, not by `concept_to_node`: a graph concept
    node carries an `@grain` suffix that need not match the default-grain
    spelling, and deleting the graph's own node severs the datasource edge
    that binds it."""
    if node in kept_nodes:
        return True
    if not is_concept_node(node):
        return False
    address = node_address(node)
    # `keep_addresses` is in equivalence-class terms; a graph node may spell a
    # non-canonical member of the same class.
    return network.equivalence.get(address, address) in keep_addresses


def _renders_merged_key_inline(
    network: SourceNetwork, solution: SourceSolution, environment: BuildEnvironment
) -> bool:
    """The chosen scan computes a merged key (`merge trim(raw) into species`)
    off its own columns instead of reading a stored column for it."""
    groups = environment.scoped_join_key_groups
    if not groups:
        return False
    # the search labels a class by its representative, which may be the
    # origin's `_virt_` canonical rather than any authored member
    merged = {
        network.equivalence.get(member, member)
        for canonical, members in groups.items()
        for member in (canonical, *members)
    }
    for node, addresses in solution.assignments.items():
        bindings = network.candidates[node].bindings
        for address in addresses:
            binding = bindings.get(address)
            if binding is not None and not binding.stored and address in merged:
                return True
    return False


def _is_demoted_merge_key(
    concept: BuildConcept | None, environment: BuildEnvironment
) -> bool:
    """`concept` is a merge key the merge DEMOTED: a lineage-less ROOT whose
    only value source is a pseudonym origin's derivation (`merge first_org into
    org.code` leaves `org.code` bare while `first_org` keeps the split). No scan
    can emit it off its own columns, so the origin has to be carried explicitly.
    """
    if concept is None or concept.derivation != Derivation.ROOT or concept.lineage:
        return False
    return bool(environment.merge_origins(concept))


def _bridge_scanned(
    request: SourceRequest,
    plan: BridgePlan,
    ds_node: str,
    ds_obj: BuildDatasource | BuildUnionDatasource | None,
    concept_nodes: list[str],
) -> list[BuildConcept]:
    # a condition's argument is asked for by its own name too (a WHERE
    # twin beside the select's alias of one stored aggregate)
    scanned = subgraph_concepts(
        concept_nodes, request.environment, [*request.outputs, *plan.concepts]
    )
    if ds_node in plan.joined_scans and isinstance(ds_obj, BuildDatasource):
        # its rows meet the join before any re-aggregation
        scanned = unique(
            scanned
            + [request.environment.concepts[a] for a in ds_obj.grain.components],
            "address",
        )
    return scanned


def _drop_redundant_subset_sources(
    parents: list[StrategyNode],
) -> list[StrategyNode]:
    """Drop a permissive bridge source wholly covered by one richer source.

    The caller limits this to aggregate fact-population searches. A key-only
    dimension cannot connect anything the richer fact source does not already
    connect, and completing its domain would add groups outside the aggregate's
    observed population.
    """
    kept: list[StrategyNode] = []
    for index, parent in enumerate(parents):
        outputs = {concept.address for concept in parent.usable_outputs}
        if outputs and any(
            outputs <= {concept.address for concept in other.usable_outputs}
            for other_index, other in enumerate(parents)
            if other_index != index
        ):
            continue
        kept.append(parent)
    return kept


def _is_constant(concept: BuildConcept) -> bool:
    return concept.derivation == Derivation.CONSTANT


def _bridge_plan(
    bridge: BridgePlan,
    parents: list[StrategyNode],
    sides: Mapping[int, str],
    environment: BuildEnvironment,
    unsearched: Mapping[str, frozenset[str]] | None = None,
) -> PlannedPairs:
    """The search's joins as the bridge merge's plan: each parent pairs with
    another only on what the search joined their sources on. A derived
    connector's subplan returns rows at its own grain, finer than the keys the
    search binds it on, so it pairs on that grain too. A side the search did
    not choose (a gap-filled scan, a connector for a concept no scan covered)
    pairs with every other side on what `unsearched` names for it."""
    unsearched = unsearched or {}
    connectors = {CONNECTOR_NODE_PREFIX + alias for alias in bridge.connector_aliases}
    names = {sides.get(id(parent), "") for parent in parents}
    unplanned = names - bridge.scans - connectors - unsearched.keys()
    if unplanned:
        raise ValueError(
            f"Bridge sides {sorted(unplanned)} are no source the search chose "
            "or the bridge planned. This is a planner bug."
        )
    datasources = bridge.graph.datasources
    keys = without_transits(
        bridge.join_keys,
        {
            name: ds.identifier
            for name in names
            if isinstance(ds := datasources.get(name), BuildDatasource)
        },
        environment,
    )
    for name, own in unsearched.items():
        for other in names - {name}:
            pair = frozenset({name, other})
            keys[pair] = keys.get(pair, frozenset()) | own
    return PlannedPairs.over_scans(
        {id(parent): frozenset({sides[id(parent)]}) for parent in parents},
        keys,
        bridge.graph.datasources,
        grain_paired=frozenset(
            name for name in names if name.startswith(CONNECTOR_NODE_PREFIX)
        ),
    )
