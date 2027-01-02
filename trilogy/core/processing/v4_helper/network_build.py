"""Stage A: label the datasource/concept network once, from the environment and
the reference graph.

The ONLY module in the network search that reads build models. Everything above
it reasons over addresses, node names and set relations alone, which is what
makes "the search is pure: it selects sources and reports why, but builds no
StrategyNodes" a structural property rather than a promise.

No QUALITATIVE pruning here: a datasource the conditions disqualify is labeled
SENSITIVE, not removed, so the search can explain itself. Join-REACHABILITY is
the one exception (`_relevant_nodes`): a datasource no chain of shared bindings
connects to any requested address can appear in no cover, no obligation and no
explanation, and labeling a wide environment's every scan costs more than the
search it feeds.
"""

from __future__ import annotations

from dataclasses import replace

from trilogy.core.enums import Derivation, Granularity
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.discovery_utility import _alias_source
from trilogy.core.processing.join_key_groups import is_join_key_group
from trilogy.core.processing.node_generators.common import relevant_authored_join_pairs
from trilogy.core.processing.node_generators.presence_probe import is_presence_probe
from trilogy.core.processing.v4_helper.network_candidates import (
    _concept,
    _network_candidates,
)
from trilogy.core.processing.v4_helper.network_coalescing import (
    axis_families,
    downgrade_axis_bindings,
    drop_axis_scalar_bindings,
    requested_axis_groups,
)
from trilogy.core.processing.v4_helper.network_inputs import _network_inputs
from trilogy.core.processing.v4_helper.network_model import (
    BindingStrength,
    JoinRequirement,
    SourceCandidate,
    SourceNetwork,
)
from trilogy.core.processing.v4_helper.network_nulls import absorbs_null


def _subsumed_arms(candidates: dict[str, SourceCandidate]) -> dict[str, str]:
    """Arm node -> the union candidate whose children include it, for arms that
    are redundant wherever that union is also on offer.

    A union candidate is the same family of columns over the whole partition
    population; an arm is one partition and is row-partial for the family's
    grain. So anywhere an arm can serve (as a coverer, a labeling hop, a
    co-locator) the union serves at least as well, without carrying the arm's
    partiality into the cover.

    Excluded: an arm the request's WHERE implies exactly (`IMPLIED_EXACT`). The
    predicate has already narrowed the request to that arm's own rows, so the
    union is strictly worse there: it re-reads the partitions the filter
    removes. Matching on identifiers, not identity, because the union's children
    are the environment's datasources while the candidates are the graph's.

    An arm in two unions (its own family, and a cover mixing families on the
    discriminator) maps to the one sharing most of its columns: the prune
    fires only where that union is on offer, and the mixed cover never offers
    the family's own columns (TPC-DS q83's return date)."""
    by_identifier: dict[str, str] = {}
    for node, candidate in candidates.items():
        if isinstance(candidate.datasource, BuildDatasource):
            by_identifier[candidate.datasource.identifier] = node
    out: dict[str, str] = {}
    for node, candidate in candidates.items():
        datasource = candidate.datasource
        if not isinstance(datasource, BuildUnionDatasource):
            continue
        for child in datasource.children:
            arm = by_identifier.get(child.identifier)
            if arm is None or candidates[arm].condition.partial_is_full:
                continue
            prior = out.get(arm)
            if prior is None or _shared_bindings(
                candidates, arm, node
            ) > _shared_bindings(candidates, arm, prior):
                out[arm] = node
    return out


def _shared_bindings(
    candidates: dict[str, SourceCandidate], arm: str, union: str
) -> int:
    return len(candidates[arm].bindings.keys() & candidates[union].bindings.keys())


def _drop_scalar_bindings(
    candidates: dict[str, SourceCandidate],
    kept: set[str],
    environment: BuildEnvironment,
) -> dict[str, SourceCandidate]:
    """A single-row value is the same on every row, so two scans sharing it are
    paired by it on nothing: as a join key it only drops the rows of a scan
    that reaches its binder through a partial join (#1268). Unbound, it is
    never a join key; it is sourced apart and cross joined
    (`terminal_addresses`)."""
    out = dict(candidates)
    for node, candidate in candidates.items():
        dropped = {
            representative
            for representative, binding in candidate.bindings.items()
            if representative not in kept
            and (concept := _concept(binding.address, environment)) is not None
            and concept.granularity == Granularity.SINGLE_ROW
        }
        if dropped:
            bindings = {k: v for k, v in candidate.bindings.items() if k not in dropped}
            out[node] = replace(candidate, bindings=bindings)
    return out


def _decomposable(
    address: str,
    environment: BuildEnvironment,
    sourced: set[str],
    equivalence: dict[str, str],
    seen: frozenset[str] = frozenset(),
) -> bool:
    """No source emits this address, but if it is an expression over terminals
    the search is ALREADY sourcing, it is computed inline once they are joined,
    so it is not itself a sourcing requirement. The parents must be requested,
    not merely bindable: dropping a derived terminal whose parent nothing asks
    for would lose the requirement instead of relocating it. Only BASIC lineage
    qualifies; an aggregate, a window, a filter or a rowset output is its own
    opaque unit and anchors a join."""
    if address in sourced:
        return True
    if address in seen:
        return False
    if is_presence_probe(address):
        # A presence probe is a deliberately opaque single-arg COALESCE over a
        # coalescing key-group member, and build-time canonical substitution
        # rewrites that argument to the group canonical, which EVERY member's
        # datasource binds identically. So its lineage always looks decomposable
        # and inlining it computes "did this side match?" off whichever source
        # won, which is the exact collapse the probe exists to prevent. It is
        # pinned to its own side by `_datasource_renders_probe`.
        return False
    concept = _concept(address, environment)
    if concept is None or concept.derivation is not Derivation.BASIC:
        return False
    # a rename shares its class with what it names
    lineage = _alias_source(concept).lineage
    if lineage is None:
        return False
    arguments = [
        equivalence.get(c.address, c.address) for c in lineage.concept_arguments
    ]
    return bool(arguments) and all(
        _decomposable(argument, environment, sourced, equivalence, seen | {address})
        for argument in arguments
    )


def _join_requirements(
    terminals: list[BuildConcept],
    environment: BuildEnvironment,
    equivalence: dict[str, str],
) -> tuple[JoinRequirement, ...]:
    """The declared relations this request actually traverses, in the search's
    address space. Same source of truth as `inject_authored_join_key_terminals`,
    so the two agree on which relations need discovery help at all."""
    out: list[JoinRequirement] = []
    for pair in relevant_authored_join_pairs(terminals, environment):
        canonical = equivalence.get(pair.canonical.address, pair.canonical.address)
        keys = []
        for member in (pair.left, pair.right):
            resolved = set()
            for address in member.keys or ():
                key = environment.concepts.get(address)
                own = key.address if key is not None else address
                resolved.add(equivalence.get(own, own))
            keys.append(frozenset(resolved))
        out.append(
            JoinRequirement(canonical=canonical, left_keys=keys[0], right_keys=keys[1])
        )
    return tuple(out)


def _address_grains(
    environment: BuildEnvironment,
    addresses: set[str],
    equivalence: dict[str, str],
) -> dict[str, frozenset[str]]:
    out: dict[str, frozenset[str]] = {}
    for address in addresses:
        concept = environment.concepts.get(address)
        if concept is None:
            continue
        out[equivalence.get(address, address)] = frozenset(
            equivalence.get(component, component)
            for component in concept.grain.components
        )
    return out


def _searched_terminals(
    requested: list[str],
    candidates: dict[str, SourceCandidate],
    environment: BuildEnvironment,
    equivalence: dict[str, str],
) -> list[str]:
    bound = {address for c in candidates.values() for address in c.bindings}
    full = {
        address
        for c in candidates.values()
        for address, binding in c.bindings.items()
        if binding.strength is BindingStrength.FULL
    }
    sourced = {address for address in requested if address in bound}
    # a NULL-absorbing derivation a scan computes over only part of the rows
    # is wrong on the rest (`coalesce(ret, 0)` is NULL there, not 0): it is
    # computed over the joined rows instead, from its inputs
    return [
        address
        for address in requested
        if (
            address in sourced
            and (address in full or not absorbs_null(_concept(address, environment)))
        )
        or not _decomposable(address, environment, sourced - {address}, equivalence)
    ]


def _unbind_axis_scalars(
    candidates: dict[str, SourceCandidate],
    searched: list[str],
    requested: list[str],
    environment: BuildEnvironment,
    equivalence: dict[str, str],
) -> tuple[dict[str, SourceCandidate], list[str]]:
    unbound = drop_axis_scalar_bindings(
        set(requested_axis_groups(searched, environment, equivalence))
        | {
            equivalence.get(group, group)
            for group in environment.scoped_join_key_groups
            if is_join_key_group(group, environment)
        },
        candidates,
        environment,
        equivalence,
    )
    if unbound == candidates:
        return candidates, searched
    return unbound, _searched_terminals(requested, unbound, environment, equivalence)


def build_source_network(
    terminals: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None = None,
    deferred_conditions: BuildWhereClause | None = None,
    arm_local: bool = False,
) -> SourceNetwork:
    inputs = _network_inputs(
        terminals, environment, graph, conditions, deferred_conditions
    )
    equivalence = inputs.equivalence
    requested = [equivalence.get(a, a) for a in inputs.addresses]
    candidates = _network_candidates(inputs, environment, graph, conditions, requested)
    searched = _searched_terminals(requested, candidates, environment, equivalence)
    address_grain = _address_grains(environment, inputs.all_addresses, equivalence)
    families = axis_families(
        searched,
        candidates,
        environment,
        graph.scope.datasources,
        equivalence,
        address_grain,
        conditions,
        arm_local,
    )
    candidates, searched = _unbind_axis_scalars(
        candidates, searched, requested, environment, equivalence
    )
    candidates = downgrade_axis_bindings(families, candidates)
    candidates = _drop_scalar_bindings(
        candidates,
        set(searched) | {equivalence.get(a, a) for a in inputs.owed_addresses},
        environment,
    )
    return SourceNetwork(
        terminals=tuple(searched),
        candidates=candidates,
        equivalence=equivalence,
        address_grain=address_grain,
        join_requirements=_join_requirements(terminals, environment, equivalence),
        axis_families=families,
        subsumed_arms=_subsumed_arms(candidates),
    )
