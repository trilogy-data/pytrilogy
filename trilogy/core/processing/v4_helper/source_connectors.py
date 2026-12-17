"""A cover's derived connectors: which a bridge must materialize, and how."""

from __future__ import annotations

from dataclasses import dataclass

from trilogy.core.models.build_concept import BuildConcept
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.v4_helper.network_candidates import connector_join_keys
from trilogy.core.processing.v4_helper.network_model import CONNECTOR_NODE_PREFIX
from trilogy.core.processing.v4_helper.source_request import BridgePlan, SourceRequest
from trilogy.core.processing.v4_helper.source_search import _search_node
from trilogy.utility import UniqueList, unique


def _split_connector_aliases(chosen: set[str]) -> list[str]:
    """A derived-connector choice (`connector~<alias>`) is not a scan: its alias
    concept rides in `plan.concepts` and `_derived_connector_nodes` plans the
    `alias_origin_lookup` origin as a parent. Only real scans face the
    datasource-registry checks, so the aliases leave `chosen`."""
    connector_aliases = sorted(
        node.removeprefix(CONNECTOR_NODE_PREFIX)
        for node in chosen
        if node.startswith(CONNECTOR_NODE_PREFIX)
    )
    chosen -= {f"{CONNECTOR_NODE_PREFIX}{alias}" for alias in connector_aliases}
    return connector_aliases


@dataclass(frozen=True)
class _ConnectorScope:
    """What every derived connector of one bridge is planned against: the
    addresses the scans already source and the aliases the search forced."""

    request: SourceRequest
    plan: BridgePlan
    covered: set[str]
    forced: set[str]


def _skips_connector(
    scope: _ConnectorScope,
    concept_covered: bool,
    alias: str,
    origin: BuildConcept,
    planned: set[str],
) -> bool:
    """Skip non-derived origins, anything a datasource already sources (the
    concept itself or its origin: a merge key a scan stores never needs its
    merge partner derived), unless the search chose that origin as a
    connector, and any connector currently mid-plan. The last is the re-entry
    guard: planning a connector recurses to source its own inputs, whose
    bridge re-routes through the same connector; without the guard that
    re-injects forever."""
    return (
        origin.lineage is None
        or origin.address in planned
        or (
            (concept_covered or origin.address in scope.covered)
            and alias not in scope.forced
        )
        or origin.address in scope.request.history.connectors_in_progress
    )


def _connector_mandatory(
    scope: _ConnectorScope, alias: str, origin: BuildConcept
) -> tuple[set[str], UniqueList[BuildConcept]]:
    """The connector's grain keys and what it must emit.

    Carry the connector's grain keys (e.g. a recursion keyed by `id` must emit
    `id`, not group it away) so the merge can join the connector back to the
    consumer on that key. The key must be emitted even when another parent
    already covers it: it IS the join column, and dropping it leaves the merge
    with no shared key and a 1=1 cross join. An uncovered bridge concept
    FD-riding the connector's grain must ride the connector too: the
    datasource gap-fill stands down for non-BASIC merge bridges, so no raw
    scan will ever supply it (a window keyed by the connector's grain then
    computes inline on the scan carrying its argument). A connector whose
    grain offers no axis beyond the merged key emits its input keys instead
    (see `connector_join_keys`), the same contract `_connector_candidates`
    bound when the search picked it. Without them the subplan joins the
    consumer only on the key it exists to relate, which is no join at all."""
    env = scope.request.environment
    grain_components = set(origin.grain.components) | connector_join_keys(alias, origin)
    carried = [
        c
        for c in scope.plan.concepts
        if c.address not in scope.covered
        and c.address != origin.address
        and c.address not in grain_components
        and c.grain.components
        and set(c.grain.components) <= grain_components
    ]
    mandatory = unique(
        [origin]
        + [
            env.concepts[address]
            for address in sorted(grain_components)
            if address in env.concepts
        ]
        + carried,
        "address",
    )
    return grain_components, mandatory


def _searched_connector(
    request: SourceRequest, origin: BuildConcept, mandatory: list[BuildConcept]
) -> StrategyNode | None:
    history = request.history
    history.connectors_in_progress.add(origin.address)
    try:
        return _search_node(
            mandatory, request.environment, request.graph, request.depth + 1, history
        )
    finally:
        history.connectors_in_progress.discard(origin.address)


def _derived_connector_nodes(
    request: SourceRequest,
    plan: BridgePlan,
    datasource_parents: list[StrategyNode],
    sides: dict[int, str],
    unsearched: dict[str, frozenset[str]],
) -> list[StrategyNode]:
    """Materialize bridge concepts whose source is a *derived* connector.

    The bridge can route through a merged derivation (e.g. a recursive
    `recurse_edge` whose output is `merge`d into a dimension key) that is not a
    real datasource: its real lineage lives in `alias_origin_lookup`, keyed by
    the concept's address or any pseudonym, while `environment.concepts` holds a
    demoted lineage-less ROOT. Such a connector is dropped by the `ds~`-only
    loop above, leaving the concept it provides unsourced (INVALID_REFERENCE).
    Plan each needed connector's true origin and hand it back as a parent;
    `_merge_component_sources` joins it on the pseudonym equivalence.
    """
    covered = {
        c.address for parent in datasource_parents for c in parent.usable_outputs
    }
    forced = set(plan.connector_aliases)
    if not forced and {c.address for c in plan.concepts} <= covered:
        return []
    scope = _ConnectorScope(request, plan, covered, forced)
    planned: set[str] = set()
    connectors: list[StrategyNode] = []
    for concept in plan.concepts:
        concept_covered = concept.address in covered
        for alias in (concept.address, *concept.pseudonyms):
            origin = request.environment.alias_origin_lookup.get(alias)
            if origin is None or _skips_connector(
                scope, concept_covered, alias, origin, planned
            ):
                continue
            grain_components, mandatory = _connector_mandatory(scope, alias, origin)
            connector = _searched_connector(request, origin, mandatory)
            if connector is None:
                continue
            planned.add(origin.address)
            connectors.append(connector)
            sides[id(connector)] = CONNECTOR_NODE_PREFIX + alias
            if alias not in forced:
                # the merged key it supplies and the keys it carries to join
                unsearched[CONNECTOR_NODE_PREFIX + alias] = frozenset(
                    {concept.address, alias, origin.address} | grain_components
                )
    return connectors
