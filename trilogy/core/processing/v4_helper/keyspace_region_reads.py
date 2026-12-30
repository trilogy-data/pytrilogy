"""The reads of a keyspace's regions: axis arms, connected spans and
witnesses."""

from __future__ import annotations

from dataclasses import dataclass

from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_null_proofs import (
    gather_non_null_proofs,
    gather_or_groups,
)
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import is_grain_pinned
from trilogy.core.processing.join_key_groups import axis_member_keys

from .group_rule_base import overlap_components
from .keyspace_entities import _Declared
from .keyspace_facts import ModelFacts, _SourceFacts
from .models import ConceptAttrs


def _witnesses(
    entities: frozenset[str], facts: ModelFacts
) -> dict[frozenset[str], list[_SourceFacts]]:
    """present -> the sources whose rows carry exactly those entities."""
    out: dict[frozenset[str], list[_SourceFacts]] = {}
    for source in facts.sources:
        present = frozenset(source.carried.keys() & entities)
        if present:
            out.setdefault(present, []).append(source)
    return out


def _connected(
    entities: frozenset[str], facts: ModelFacts
) -> dict[str, frozenset[str]]:
    """entity -> the entities of its model component: sources sharing a column
    can be joined, so their entities meet on some row."""
    columns = [source.carried.keys() for source in facts.sources]
    out = {e: frozenset({e}) for e in entities}
    for component in overlap_components(columns):
        found = entities & frozenset().union(*(columns[i] for i in component))
        for entity in found:
            out[entity] = found
    return out


def null_rejected(conditions: list[BuildWhereClause]) -> set[str]:
    """What the statement's WHERE forces non-null, BETWEEN included: an absent
    concept is NULL however it renders, so every atom that rejects NULL empties
    the region it is absent on."""
    out: set[str] = set()
    for clause in conditions:
        out |= gather_non_null_proofs(clause.conditional)
    return out


def rejected_by_sides(conditions: list[BuildWhereClause]) -> list[list[set[str]]]:
    """Per `or` of the WHERE no side of which keeps a NULL, what each forces
    non-null: a row with one absent on every side is dropped."""
    return [
        sides for clause in conditions for sides in gather_or_groups(clause.conditional)
    ]


def _unpinned(addresses: set[str], environment: BuildEnvironment) -> set[str]:
    return {a for a in addresses if not is_grain_pinned(environment.concepts.get(a))}


def _axis_arms(
    declared: dict[str, _Declared],
    canonical: dict[str, str],
    environment: BuildEnvironment,
) -> tuple[frozenset[str], ...]:
    return tuple(
        arms
        for address in sorted(declared)
        if len(
            arms := frozenset(
                canonical.get(k, k) for k in axis_member_keys(address, environment)
            )
        )
        > 1
    )


@dataclass(frozen=True)
class _RegionReads:
    """What every region of a licensed keyspace is read against."""

    facts: ModelFacts
    environment: BuildEnvironment
    conditions: list[BuildWhereClause]
    declared: dict[str, _Declared]
    keys_by_address: dict[str, frozenset[str]]
    entities: frozenset[str]
    requested_roots: frozenset[str]
    witnesses: dict[frozenset[str], list[_SourceFacts]]
    connected: dict[str, frozenset[str]]
    # WHERE null-rejections, less pinned values (`grain_pin`): a pinned value
    # is evaluated on every select row, padded or not, so no region lacks it
    rejected: set[str]
    rejected_roots: frozenset[str]
    # `rejected_by_sides`, less pinned values
    sides_rejected: list[list[set[str]]]
    axis_arms: tuple[frozenset[str], ...]
    base_sources: list[_SourceFacts]
    peer_bound: frozenset[str]
    # the row keys the statement's sides pair on
    paired: frozenset[str]
    # a coalescing relation's member is valued on every row, from whichever
    # side the row has
    coalesced: set[str]


def _region_reads(
    concept_attrs: dict[str, ConceptAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    facts: ModelFacts,
    declared: dict[str, _Declared],
    keys_by_address: dict[str, frozenset[str]],
    entities: frozenset[str],
) -> _RegionReads:
    canonical = facts.canonical
    requested_roots = frozenset(
        canonical.get(a.address, a.address)
        for a in concept_attrs.values()
        if a.derivation == Derivation.ROOT
    )
    witnesses = _witnesses(entities, facts)
    connected = _connected(entities, facts)
    rejected = _unpinned(null_rejected(conditions), environment)
    sides_rejected = [
        [_unpinned(side, environment) for side in sides]
        for sides in rejected_by_sides(conditions)
    ]
    rejected_roots = frozenset(canonical.get(a, a) for a in rejected)
    axis_arms = _axis_arms(declared, canonical, environment)
    base_sources = witnesses.get(entities, [])
    peer_bound = facts.peer_bound
    paired = frozenset(
        c.address
        for c in mandatory_list
        if c.address in declared and declared[c.address][1] != Derivation.AGGREGATE
    )
    return _RegionReads(
        facts,
        environment,
        conditions,
        declared,
        keys_by_address,
        entities,
        requested_roots,
        witnesses,
        connected,
        rejected,
        rejected_roots,
        sides_rejected,
        axis_arms,
        base_sources,
        peer_bound,
        paired,
        environment.domain_graph.coalescing_relation_members(),
    )
