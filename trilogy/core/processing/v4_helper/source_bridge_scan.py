"""The concept nodes a bridge's datasource scan attaches."""

from __future__ import annotations

from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass

from trilogy.core.enums import Derivation
from trilogy.core.graph_models import (
    ReferenceGraph,
    concept_to_node,
    is_concept_node,
    is_datasource_node,
    node_address,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    _is_rollable_aggregate,
    source_rollup_concepts,
)
from trilogy.core.processing.join_key_groups import is_join_key_group
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
    member_binding_datasources,
    probe_member_address,
)
from trilogy.core.processing.v4_helper.projection import inline_scalar
from trilogy.core.processing.v4_helper.source_request import (
    BridgePlan,
    SourceRequest,
    _arms,
)


def _concept_node_grain_addresses(node: str) -> set[str]:
    marker = "@Grain<"
    if marker not in node:
        return set()
    grain = node.split(marker, maxsplit=1)[1].rsplit(">", maxsplit=1)[0]
    return {address for address in grain.split(",") if address}


def _concept_has_non_basic_merge_origin(
    concept: BuildConcept, environment: BuildEnvironment
) -> bool:
    """`concept` is a merge key whose value comes from a non-BASIC (recursive /
    aggregate) origin: its real lineage lives in `alias_origin_lookup` under the
    concept's address or a pseudonym, while `environment.concepts` holds a demoted
    lineage-less ROOT. Such a key is materialized by `_derived_connector_nodes`,
    never a raw scan. A BASIC merge origin (`p_last <- split(p_name)`) computes
    inline on the scan, so it is excluded."""
    return any(
        not inline_scalar(origin) for origin in environment.merge_origins(concept)
    )


def _bridge_concept_nodes(
    request: SourceRequest, plan: BridgePlan, ds_node: str, bridge_addresses: set[str]
) -> list[str]:
    concept_nodes = _local_concept_nodes_for_datasource(
        plan.graph,
        ds_node,
        bridge_addresses,
        request.environment,
    )
    concept_nodes.extend(
        _original_datasource_concept_nodes(
            request.graph,
            plan.graph,
            ds_node,
            bridge_addresses,
            request.environment,
        )
    )
    concept_nodes.extend(
        _datasource_grain_concept_nodes(
            plan.graph,
            ds_node,
            concept_nodes,
            request.environment,
        )
    )
    return sorted(set(concept_nodes))


def _datasource_grain_concept_nodes(
    graph: ReferenceGraph,
    ds_node: str,
    concept_nodes: list[str],
    environment: BuildEnvironment,
) -> list[str]:
    selected_addresses = {
        node_address(node) for node in concept_nodes if is_concept_node(node)
    }
    datasource = graph.datasources.get(ds_node)
    if datasource is None:
        return []
    grain_addresses: set[str] = set()
    for node in concept_nodes:
        if is_concept_node(node) and isinstance(datasource, BuildUnionDatasource):
            grain_addresses.update(_concept_node_grain_addresses(node))
    for address in selected_addresses:
        concept = environment.concepts.get(address)
        if concept is None:
            continue
        # a merged attribute is read as itself, not at either arm's key
        if is_join_key_group(address, environment):
            continue
        grain_addresses.update(concept.grain.components)
    if not grain_addresses or ds_node not in graph:
        return []
    nodes = [
        neighbor
        for neighbor in graph.neighbors(ds_node)
        if is_concept_node(neighbor) and node_address(neighbor) in grain_addresses
    ]
    node_addresses = {node_address(node) for node in nodes}
    for address in sorted(grain_addresses - node_addresses):
        concept = environment.concepts.get(address)
        if concept is None or not _datasource_can_output(datasource, address):
            continue
        nodes.append(concept_to_node(concept))
    return nodes


def _datasource_can_output(
    datasource: BuildDatasource | BuildUnionDatasource,
    address: str,
) -> bool:
    return all(
        any(concept.address == address for concept in arm.output_concepts)
        for arm in _arms(datasource)
    )


def _datasource_binds_canonical(
    datasource: BuildDatasource | BuildUnionDatasource, concept: BuildConcept
) -> bool:
    return all(
        any(
            bound.canonical_address == concept.canonical_address
            for bound in arm.output_concepts
        )
        for arm in _arms(datasource)
    )


def _datasource_rolls_up_to(
    datasource: BuildDatasource | BuildUnionDatasource | None,
    concept: BuildConcept,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> bool:
    """`datasource` binds a rollable aggregate that rolls up to `concept` at
    `concept`'s own grain: the anonymous-alias analogue of binding it outright.

    A named metric reaches its summary table because query and column share an
    address; an agent-authored `sum(x) as total` shares an address with nothing,
    and its grain-pinned canonical differs from the column's, so only the
    lineage-signature rollup check can relate them. A stacked family rolls
    up what every arm does (`Stack.stacked_summary_sum_exact`)."""
    if datasource is None:
        return False
    if not (concept.is_aggregate and _is_rollable_aggregate(concept)):
        return False
    return bool(
        source_rollup_concepts(
            datasource=datasource,
            requested_concepts=[concept],
            concepts_by_address=environment.concepts,
            datasources=datasources,
            target_grain=concept.grain,
            # a binding the search took only with its join (`JOINED`)
            joined=True,
        )
    )


def _datasource_renders_derived(
    datasource: BuildDatasource | BuildUnionDatasource | None,
    concept: BuildConcept,
) -> bool:
    """Every ROOT leaf of `concept`'s lineage is an output column of `datasource`.

    A scoped-merged BASIC derived key has one canonical variant per join side
    (`da <- o.amt+1` pseudonym of `db <- c.cost+1`); only the side whose base
    column this scan binds can compute its inline expression. The sibling scan
    produces the other variant and the merge joins them on the pseudonym
    equivalence -- assigning a scan the variant it cannot render emits that
    variant's lineage against a column it lacks (INVALID_REFERENCE).

    A key can also be bound to a scan directly: a derived key merged into a
    physical column (`merge d1 into ~s1`, `s1 <- base+1`) is exposed by the
    `facts` scan as its own `d1` column, so that scan renders it even though its
    lineage root (`base`) lives elsewhere -- check the direct binding first."""
    if datasource is None:
        return False
    if _datasource_can_output(datasource, concept.address):
        return True
    roots = [
        source for source in concept.sources if source.derivation == Derivation.ROOT
    ]
    if not roots:
        return True
    return all(_datasource_can_output(datasource, source.address) for source in roots)


def _datasource_renders_probe(
    datasource: BuildDatasource | BuildUnionDatasource | None,
    address: str,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> bool:
    """A presence probe pins side identity: post-substitution every key-group
    member's binding shares the canonical address, so lineage-based checks pass
    on BOTH sides of the scoped relation, but the probe is NULL exactly where
    the member's side is absent, so only a scan physically carrying the
    member's authored column (via `origin_address`) may compute it. Computing
    it on the complement side makes the probe never-NULL and the null test a
    silent no-op. Non-probe concepts pass through.

    Graph nodes carry the probe's canonical `_virt_func_*` address; the
    `_virt_presence_*` identity (whose hash names the pinned member) lives on
    the resolved concept's own `.address`."""
    concept = environment.canonical_concepts.get(address)
    probe_address = concept.address if concept is not None else address
    if not is_presence_probe(probe_address):
        return True
    if not isinstance(datasource, BuildDatasource):
        return False
    member = probe_member_address(probe_address, environment)
    if member is None:
        return True
    # identifier, not name: a self-import's copy shares the datasource name
    return datasource.identifier in {
        ds.identifier for ds in member_binding_datasources(member, datasources)
    }


def _original_datasource_concept_nodes(
    source_graph: ReferenceGraph,
    bridge_graph: ReferenceGraph,
    ds_node: str,
    bridge_addresses: set[str],
    environment: BuildEnvironment,
) -> list[str]:
    concept_nodes: list[str] = []
    if ds_node not in source_graph:
        return concept_nodes
    ds_obj = source_graph.datasources.get(ds_node)
    for neighbor in source_graph.neighbors(ds_node):
        if not is_concept_node(neighbor):
            continue
        address = node_address(neighbor)
        if address not in bridge_addresses or address not in environment.concepts:
            continue
        if not _datasource_renders_probe(
            ds_obj, address, environment, source_graph.scope.datasources
        ):
            continue
        if neighbor not in bridge_graph:
            bridge_graph.add_node(neighbor)
            if neighbor in source_graph.concepts:
                bridge_graph.concepts[neighbor] = source_graph.concepts[neighbor]
        if not bridge_graph.has_edge(ds_node, neighbor):
            bridge_graph.add_edge(ds_node, neighbor)
        concept_nodes.append(neighbor)
    return concept_nodes


@dataclass(frozen=True)
class _BridgeScan:
    """One datasource scan of a bridge and the addresses the bridge asks of
    it."""

    graph: ReferenceGraph
    datasource: BuildDatasource | BuildUnionDatasource | None
    bridge_addresses: set[str]
    # `canonical_concepts` keeps one concept per canonical address, so a query
    # alias and an identically-derived named metric (`sum(x) as total` beside
    # a declared `total_x`) collide there and the winner may not be the
    # address the request asked for. `_renders_materialized_canonical` matches
    # on the canonical instead.
    bridge_canonicals: set[str]
    environment: BuildEnvironment

    @classmethod
    def of(
        cls,
        graph: ReferenceGraph,
        ds_node: str,
        bridge_addresses: set[str],
        environment: BuildEnvironment,
    ) -> _BridgeScan:
        bridge_canonicals = {
            concept.canonical_address
            for address in bridge_addresses
            if (concept := environment.concepts.get(address)) is not None
        }
        return cls(
            graph,
            graph.datasources.get(ds_node),
            bridge_addresses,
            bridge_canonicals,
            environment,
        )

    def can_output(self, address: str) -> bool:
        return self.datasource is not None and _datasource_can_output(
            self.datasource, address
        )


def _passes_merge_origin(scan: _BridgeScan, canonical: BuildConcept) -> bool:
    """A recursive/aggregate merge key (`recursive_parent` merged into a
    dimension key) is reachable from this scan only through its
    reverse-lineage (the scan provides its recursive INPUTS), but its value is
    materialized by `_derived_connector_nodes`, not the scan. It is attached
    here only when this datasource genuinely binds it as a column (the
    property-side re-import scan keyed on it); otherwise the bridge would emit
    it from the input scan and strand the connector."""
    return _concept_has_non_basic_merge_origin(
        canonical, scan.environment
    ) and not scan.can_output(canonical.address)


def _renders_derived_key(scan: _BridgeScan, canonical: BuildConcept) -> bool:
    """Bridge addresses are keyed by `.address`, but a derived concept's graph
    node uses its `.canonical_address` (a `_virt_func_*` name), so a derived
    merge key (`da <- o.amt+1` merged/joined with `db <- c.cost+1`) is missed
    unless we also match the node concept's `.address`. Restricted to a
    BASIC-derived key this datasource can actually render (every ROOT leaf of
    its lineage is a bound column): a scoped-merged key exposes one variant
    per join side (INNER links them as pseudonyms; FULL keeps them distinct to
    coalesce), and only the side binding the base column may compute the
    inline expression; the sibling scan supplies the other variant and the
    join relates them. Assigning a scan a variant it cannot render emits an
    unbound column (INVALID_REFERENCE); a recursive/complex merge key must
    instead come from `_derived_connector_nodes`."""
    return (
        canonical.derivation == Derivation.BASIC
        and canonical.address in scan.bridge_addresses
        and (
            scan.can_output(canonical.address)
            or (
                inline_scalar(canonical)
                and _datasource_renders_derived(scan.datasource, canonical)
            )
        )
    )


def _renders_materialized_canonical(
    scan: _BridgeScan, canonical: BuildConcept, address: str
) -> bool:
    """A datasource-materialized aggregate/window (`customer_order_count` in a
    summary table) is requested by its `.address` but reaches this scan under
    its `_virt_agg_*` canonical node; match the canonical too, but only when
    the scan physically BINDS it as a column. Without the binding guard a fact
    scan would emit the aggregate via its reverse-lineage edge (order_id ->
    count) and recompute it wrongly; with it, only the summary table that owns
    the column emits it. Restricted to AGGREGATE/WINDOW: a plain root concept
    already matches via `address in bridge_addresses` (its canonical IS its
    address), and widening this to every derivation re-sources probe/filter
    members off the wrong scan."""
    datasource = scan.datasource
    return (
        canonical.derivation in (Derivation.AGGREGATE, Derivation.WINDOW)
        and (
            canonical.address in scan.bridge_addresses
            or address in scan.bridge_canonicals
        )
        and datasource is not None
        and (
            # By canonical: when two requested names share one, the
            # `canonical_concepts` winner need not be the bound one.
            _datasource_binds_canonical(datasource, canonical)
            # ...or it binds a finer rollable aggregate that rolls up to
            # it, which is how an anonymous alias reaches a summary table.
            or _datasource_rolls_up_to(
                datasource,
                canonical,
                scan.environment,
                scan.graph.scope.datasources,
            )
        )
    )


def _scan_attaches(scan: _BridgeScan, canonical: BuildConcept, address: str) -> bool:
    """Whether the scan emits the bridge's `address` (canonically `canonical`)."""
    datasource, environment = scan.datasource, scan.environment
    return (
        (
            address in scan.bridge_addresses
            or _renders_derived_key(scan, canonical)
            or _renders_materialized_canonical(scan, canonical, address)
        )
        and _datasource_renders_probe(
            datasource, address, environment, scan.graph.scope.datasources
        )
        and _scan_renders_root(
            datasource, canonical, scan.bridge_addresses, environment
        )
    )


def _local_concept_nodes_for_datasource(
    graph: ReferenceGraph,
    ds_node: str,
    bridge_addresses: set[str],
    environment: BuildEnvironment,
) -> list[str]:
    scan = _BridgeScan.of(graph, ds_node, bridge_addresses, environment)
    queue: deque[str] = deque([ds_node])
    seen: set[str] = {ds_node}
    concepts: dict[str, str] = {}
    while queue:
        node = queue.popleft()
        for neighbor in graph.neighbors(node):
            if neighbor in seen:
                continue
            if is_datasource_node(neighbor):
                continue
            seen.add(neighbor)
            if not is_concept_node(neighbor):
                continue
            address = node_address(neighbor)
            canonical = environment.canonical_concepts.get(address)
            if canonical is None:
                queue.append(neighbor)
                continue
            if _passes_merge_origin(scan, canonical):
                queue.append(neighbor)
                continue
            if _scan_attaches(scan, canonical, address):
                concepts.setdefault(address, neighbor)
            queue.append(neighbor)
    return sorted(concepts.values())


def _scan_renders_root(
    datasource: BuildDatasource | BuildUnionDatasource | None,
    concept: BuildConcept,
    bridge_addresses: set[str],
    environment: BuildEnvironment,
) -> bool:
    """A lineage-less key is reachable from a scan through a merge partner's
    lineage without the scan holding it: `raw_a` reaches `species` through
    `trim(raw_species)` when the bridge chose `published` for `species`. The
    scan renders the key only off a column spelling it or through a carried
    origin it computes inline; otherwise the key is another scan's."""
    if datasource is None or concept.lineage is not None:
        return True
    spellings = environment.value_classes.get(concept.address, (concept.address,))
    if any(_datasource_can_output(datasource, spelling) for spelling in spellings):
        return True
    return any(
        origin.address in bridge_addresses
        and inline_scalar(origin)
        and _datasource_renders_derived(datasource, origin)
        for origin in environment.merge_origins(concept)
    )
