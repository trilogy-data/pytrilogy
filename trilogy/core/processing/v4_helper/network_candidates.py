"""A source network's candidates: scans, connectors, relevant nodes and the
dominated arms dropped."""

from __future__ import annotations

from dataclasses import replace

from trilogy.core.constants import parent_axis_keys
from trilogy.core.enums import Purpose
from trilogy.core.graph_models import (
    ReferenceGraph,
    datasource_has_filter_sensitive_aggregate,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_implication import condition_meets
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import origin_relation_stored
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
    member_binding_datasources,
    probe_member_address,
)
from trilogy.core.processing.scan_partials import scan_partial_addresses
from trilogy.core.processing.v4_helper.network_coalescing import pin_unoffered_probes
from trilogy.core.processing.v4_helper.network_inputs import _NetworkInputs
from trilogy.core.processing.v4_helper.network_model import (
    CONNECTOR_NODE_PREFIX,
    Binding,
    BindingStrength,
    ConditionFit,
    SourceCandidate,
    datasource_identifiers,
)
from trilogy.core.processing.v4_helper.network_nulls import null_sensitive
from trilogy.core.processing.v4_helper.projection import (
    defaults_a_member,
    inline_scalar,
    origin_inputs_sourceable,
)


def _condition_fit(
    datasource: BuildDatasource | BuildUnionDatasource,
    conditions: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> ConditionFit:
    if conditions is None:
        return ConditionFit.NEUTRAL
    non_partial_for = datasource.non_partial_for
    if non_partial_for is not None and condition_meets(
        conditions.conditional, non_partial_for.conditional
    ):
        return ConditionFit.IMPLIED_EXACT
    # A condition on a property of the grain's keys selects whole groups, so
    # the aggregate is kept (`Cover.joined_case_exact`); the map is only built
    # when the plain check would refuse.
    if (
        isinstance(datasource, BuildDatasource)
        and datasource_has_filter_sensitive_aggregate(datasource, conditions)
        and datasource_has_filter_sensitive_aggregate(
            datasource,
            conditions,
            canonical_to_concept={
                c.canonical_address: c for c in environment.concepts.values()
            },
        )
    ):
        return ConditionFit.SENSITIVE
    return ConditionFit.NEUTRAL


def _may_bind(
    datasource: BuildDatasource | BuildUnionDatasource,
    address: str,
    owners: dict[str, frozenset[str]],
) -> bool:
    pinned = owners.get(address)
    if pinned is None:
        return True
    if isinstance(datasource, BuildUnionDatasource):
        return any(child.identifier in pinned for child in datasource.children)
    return datasource.identifier in pinned


def _pads_unnamed_rows(
    datasource: BuildDatasource | BuildUnionDatasource,
    concept: BuildConcept,
    environment: BuildEnvironment,
) -> bool:
    """A row elsewhere may name no member of what `concept` is a value of, and
    this scan holds the members alone: joined to it, that row is padded."""
    keys = environment.unnamed_keys & set(concept.keys or ())
    arms = (
        datasource.children
        if isinstance(datasource, BuildUnionDatasource)
        else [datasource]
    )
    return defaults_a_member(concept, environment) and any(
        column.concept.address in keys and not column.optional
        for arm in arms
        for column in arm.columns
    )


def _candidate(
    node: str,
    datasource: BuildDatasource | BuildUnionDatasource,
    emitted: set[str],
    stored: set[str],
    conditions: BuildWhereClause | None,
    equivalence: dict[str, str],
    environment: BuildEnvironment,
    promoted: frozenset[str] = frozenset(),
) -> SourceCandidate:
    """Label one scan. The only thing a caller decides is which addresses the
    scan emits and which of those are STORED columns rather than inline
    derivations; everything else follows from the datasource. `promoted`: `~`
    keys whose members this request need not complete (a region domain does,
    above it), so the fact's own column binds them as fully as the request
    needs. What the scan binds partially is `scan_partial_addresses`, the
    rule the scan node stamps by too."""
    partial = scan_partial_addresses(
        datasource,
        [c for c in (_concept(a, environment) for a in emitted) if c is not None],
        stored,
        exempt=promoted,
    )
    # Padding a value the scan computes for its own rows reads NULL on the rows
    # it lacks; a null-sensitive one (`rqty is not null`) holds a value there,
    # so it is computed after the join, from the padded inputs.
    emitted = {
        address
        for address in emitted
        if (concept := _concept(address, environment)) is None
        or concept.spellings & stored
        or not null_sensitive(concept)
        or not (
            address in partial or _pads_unnamed_rows(datasource, concept, environment)
        )
    }
    return SourceCandidate(
        node=node,
        datasource=datasource,
        bindings=_bindings_for(emitted, partial, stored, equivalence),
        condition=_condition_fit(datasource, conditions, environment),
        is_union=isinstance(datasource, BuildUnionDatasource),
        grain=_grain_classes(datasource, equivalence),
    )


def _candidate_for(
    node: str,
    datasource: BuildDatasource | BuildUnionDatasource,
    node_emitted: set[str],
    conditions: BuildWhereClause | None,
    equivalence: dict[str, str],
    owners: dict[str, frozenset[str]],
    environment: BuildEnvironment,
    rolled: frozenset[str] = frozenset(),
    promoted: frozenset[str] = frozenset(),
) -> SourceCandidate | None:
    emitted = {
        address for address in node_emitted if _may_bind(datasource, address, owners)
    }
    if not emitted:
        return None
    # A rollup binding may share its address with a stored column (a named
    # metric's summary column), but at this request's grain it is a GROUP over
    # that column, not the column itself.
    return _candidate(
        node,
        datasource,
        emitted,
        stored={column.concept.address for column in datasource.columns} - rolled,
        conditions=conditions,
        equivalence=equivalence,
        environment=environment,
        promoted=promoted,
    )


def _grain_classes(
    datasource: BuildDatasource | BuildUnionDatasource, equivalence: dict[str, str]
) -> frozenset[str]:
    components = set(datasource.grain.components)
    if not components:
        # A datasource with no DECLARED grain still has a row identity when it
        # binds KEY concepts; infer it, so the directed lookup test
        # (`functional_into`) can judge chains INTO it instead of refusing.
        # Strictly more conservative than an empty grain, which the undirected
        # `joins_functionally` treats as trivially covered by ANY shared key.
        components = {
            column.concept.address
            for column in datasource.columns
            if column.concept.purpose == Purpose.KEY
        }
    return frozenset(equivalence.get(address, address) for address in components)


def _bindings_for(
    emitted: set[str],
    partial: set[str],
    stored: set[str],
    equivalence: dict[str, str],
) -> dict[str, Binding]:
    return {
        equivalence.get(address, address): Binding(
            address=address,
            strength=(
                BindingStrength.PARTIAL if address in partial else BindingStrength.FULL
            ),
            stored=address in stored,
        )
        for address in sorted(emitted)
    }


def _drop_dominated_arms(
    candidates: dict[str, SourceCandidate], requested: list[str]
) -> dict[str, SourceCandidate]:
    """Drop the partition arms (and the union assembled from them) that one
    COMPLETE scan makes redundant for this request.

    An arm is row-partial for its grain, so outside a WHERE that implies its
    predicate it can only ever serve as one piece of a whole-population read.
    A complete candidate (no partition predicate, no partial binding) at the
    SAME grain that binds every requested address the arm binds IS that
    whole-population read, and serves every obligation the arm or the union
    could. Deciding that here, once, is what keeps N partitions of a model
    from putting N^2 partner tests and 2^N cover states on a search whose
    answer is the complete scan. Only requested addresses are compared: an
    arm binds columns the rollup never carries, but a column nobody asked for
    cannot make the arm worth reading. IMPLIED_EXACT arms are untouched, as
    in `_subsumed_arms`: pre-filtered to the requested rows, they beat the
    whole read."""
    complete = [
        candidate
        for candidate in candidates.values()
        if isinstance(candidate.datasource, BuildDatasource)
        and candidate.datasource.non_partial_for is None
        and not any(binding.partial for binding in candidate.bindings.values())
    ]
    if not complete:
        return candidates
    asked = set(requested)
    out: dict[str, SourceCandidate] = {}
    for node, candidate in candidates.items():
        datasource = candidate.datasource
        is_arm = isinstance(datasource, BuildUnionDatasource) or (
            isinstance(datasource, BuildDatasource)
            and datasource.non_partial_for is not None
        )
        if not is_arm or candidate.condition is not ConditionFit.NEUTRAL:
            out[node] = candidate
            continue
        needed = asked & set(candidate.bindings)
        if any(
            other.grain == candidate.grain and needed <= set(other.bindings)
            for other in complete
        ):
            continue
        out[node] = candidate
    return out


def _concept(address: str, environment: BuildEnvironment) -> BuildConcept | None:
    return environment.concepts.get(address) or environment.canonical_concepts.get(
        address
    )


def connector_join_keys(alias: str, origin: BuildConcept) -> set[str]:
    """The join axis a derived connector must advertise on top of its grain.

    A connector exists to RELATE two sides, so it has to offer an address other
    than the merged key it provides. Nearly every non-BASIC derivation already
    does (an aggregate's grain is its `by`, a window's is its partition) and
    for those this is empty. The row-multiplying family is the exception: parse
    deliberately gives `unnest`/`date_spine` no grain at all (row identity is
    the input's grain times the element, which no Grain can spell), so the
    concept falls back to self-grain and the merge then rewrites that onto the
    merged class. Such a grain says only "I am the merged key": the two sides
    share no binding, the cover disconnects, and the plan degrades to a cross
    join.

    `keys` is where parse put the input axis, and it survives the canonical
    rewrite the grain did not. Empty for a keyless spine (`unnest([1,2,3])`),
    which has no axis to offer and needs none."""
    provided = {alias} | origin.all_spellings
    if set(origin.grain.components) - provided:
        return set()
    return parent_axis_keys(origin.keys or ()) - provided


def _connector_candidates(
    environment: BuildEnvironment, equivalence: dict[str, str], emitted: set[str]
) -> dict[str, SourceCandidate]:
    """A candidate per derived connector: a merge key whose real lineage is a
    non-BASIC (recursive / aggregate / window) origin in `alias_origin_lookup`,
    while `environment.concepts` holds a demoted lineage-less twin.

    No scan emits such a key (only BASIC lineage computes inline), so on
    datasource/concept bindings alone the two sides it relates share no
    binding and the cover disconnects. The connector's subplan is real, though:
    `_derived_connector_nodes` materializes the origin carrying the merged key
    AND its own grain keys, and joins on them. This candidate binds exactly
    that contract (the key's equivalence class plus the origin's grain keys),
    so the `connected` obligation can select the connector instead of giving
    up, and the emitter already knows how to render the choice."""
    out: dict[str, SourceCandidate] = {}
    for alias, origin in sorted(environment.alias_origin_lookup.items()):
        if origin.lineage is None or inline_scalar(origin):
            continue
        if not origin_inputs_sourceable(origin, emitted):
            continue
        # A merge origin whose relation a complete table already stores
        # (`merge (max(raw) by cluster_id) into species` beside a `(tree_id,
        # species)` table) relates nothing a scan cannot; as a candidate it
        # reads no relation of its own, so the search would re-derive the key
        # through it instead of reading the stored column.
        canonical = environment.concepts.get(alias)
        if (
            canonical is not None
            and canonical.address != alias
            and origin_relation_stored(origin, canonical, environment)
        ):
            continue
        provided = {alias} | origin.spellings
        input_keys = connector_join_keys(alias, origin)
        grain = frozenset(
            equivalence.get(component, component)
            for component in (*origin.grain.components, *input_keys)
        )
        bindings: dict[str, Binding] = {}
        for address in sorted(provided | set(origin.grain.components) | input_keys):
            bindings[equivalence.get(address, address)] = Binding(
                address=alias if address in provided else address,
                strength=BindingStrength.FULL,
                stored=False,
                injected=True,
            )
        if not bindings:
            continue
        node = f"{CONNECTOR_NODE_PREFIX}{alias}"
        out[node] = SourceCandidate(
            node=node,
            datasource=None,
            bindings=bindings,
            condition=ConditionFit.NEUTRAL,
            is_union=False,
            grain=grain,
        )
    return out


def _relevant_nodes(
    graph: ReferenceGraph,
    emitted_by_node: dict[str, set[str]],
    addresses: list[str],
    environment: BuildEnvironment,
    equivalence: dict[str, str],
    extra_sets: list[frozenset[str]],
) -> set[str]:
    """Datasource nodes some cover could contain: the join-components of the
    pool touching a requested address, over CANONICAL emitted addresses.
    Computed before labeling, because a candidate's binding keys are exactly
    its canonicalized emitted addresses (minus probe-ownership removals), so
    address-reachability over this bipartite graph over-approximates every
    join any cover could make. `extra_sets` carries the connector candidates'
    binding keys, since a derived connector can bridge scans that share no
    address. Presence-probe carriers are seeded by node: their binding
    is INJECTED by `pin_unoffered_probes`, never emitted by the graph."""
    canonical: dict[str, set[str]] = {
        node: {equivalence.get(a, a) for a in emitted}
        for node, emitted in emitted_by_node.items()
    }
    address_nodes: dict[str, set[str]] = {}
    for node, canon in canonical.items():
        for address in canon:
            address_nodes.setdefault(address, set()).add(node)
    carrier_ids: set[str] = set()
    for address in addresses:
        if not is_presence_probe(address):
            continue
        member = probe_member_address(address, environment)
        if member is None:
            continue
        carrier_ids.update(
            c.identifier
            for c in member_binding_datasources(member, graph.scope.datasources)
        )
    stack: list[str] = [
        node
        for node, datasource in graph.datasources.items()
        if node in canonical
        and carrier_ids.intersection(datasource_identifiers(datasource))
    ]
    # bridge sets are join EDGES, not selectable nodes: reaching any address of
    # one reaches them all
    bridges = [set(extra) for extra in extra_sets]
    seen_addresses: set[str] = set()
    frontier = {equivalence.get(a, a) for a in addresses}
    included: set[str] = set()
    while stack or frontier:
        while frontier:
            address = frontier.pop()
            if address in seen_addresses:
                continue
            seen_addresses.add(address)
            stack.extend(address_nodes.get(address, ()))
            for bridge in bridges:
                if address in bridge:
                    frontier |= bridge - seen_addresses
        while stack:
            node = stack.pop()
            if node in included:
                continue
            included.add(node)
            frontier |= canonical[node] - seen_addresses
            if frontier:
                break
    return included


def _with_owes(
    candidate: SourceCandidate,
    owed: dict[str, list[BuildConcept]],
    equivalence: dict[str, str],
) -> SourceCandidate:
    return replace(
        candidate,
        owes={
            equivalence.get(address, address): frozenset(
                equivalence.get(c.address, c.address) for c in columns
            )
            for address, columns in owed.items()
        },
    )


def _scan_candidates(
    inputs: _NetworkInputs,
    graph: ReferenceGraph,
    relevant: set[str],
    conditions: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> dict[str, SourceCandidate]:
    candidates: dict[str, SourceCandidate] = {}
    for node, datasource in sorted(graph.datasources.items()):
        if node not in relevant:
            continue
        candidate = _candidate_for(
            node,
            datasource,
            inputs.emitted_by_node[node],
            conditions,
            inputs.equivalence,
            inputs.owners,
            environment,
            frozenset(concept.address for concept in inputs.rollups.get(node, [])),
            # the spans this group does not extend: another group completes
            # them, or nothing demands their regions, so the fact's `~` column
            # is a full binding here
            promoted=environment.span_scope.declined,
        )
        if candidate is not None and node in inputs.owed_by_node:
            candidate = _with_owes(
                candidate, inputs.owed_by_node[node], inputs.equivalence
            )
        if candidate is not None and not candidate.condition.disqualifying:
            candidates[node] = candidate
    return candidates


def _network_candidates(
    inputs: _NetworkInputs,
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    requested: list[str],
) -> dict[str, SourceCandidate]:
    """Every relevant scan and derived connector, before the axis passes."""
    emitted = set().union(*inputs.emitted_by_node.values())
    connector_candidates = _connector_candidates(
        environment, inputs.equivalence, emitted
    )
    relevant = _relevant_nodes(
        graph,
        inputs.emitted_by_node,
        inputs.addresses + sorted(inputs.owed_addresses),
        environment,
        inputs.equivalence,
        [frozenset(candidate.bindings) for candidate in connector_candidates.values()],
    )
    candidates = _scan_candidates(inputs, graph, relevant, conditions, environment)
    for node, connector in connector_candidates.items():
        candidates.setdefault(node, connector)
    candidates = _drop_dominated_arms(candidates, requested)
    return pin_unoffered_probes(
        inputs.addresses,
        candidates,
        environment,
        graph.scope.datasources,
        inputs.equivalence,
    )
