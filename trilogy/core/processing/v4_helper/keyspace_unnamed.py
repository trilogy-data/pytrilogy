"""The rows naming no member of a key: a line whose `?supplier_id` is NULL. As
on a region's padding, what the key's member fixes is absent there."""

import dataclasses
from collections.abc import Iterable, Sequence

from trilogy.core.enums import ZERO_ON_EMPTY_AGGREGATES
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    is_grain_pinned,
)
from trilogy.core.models.keyspace import Keyspace, Region

from .extent_ownership import null_on_padding
from .keyspace_facts import ModelFacts, _SourceFacts
from .keyspace_region_reads import null_rejected, rejected_by_sides
from .member_rows import aggregate_arguments, fixed_by_member, unfiltered


def _names_every_row(
    source: _SourceFacts, key: str, nullable: frozenset[str], entities: frozenset[str]
) -> bool:
    """`source` holds the plan's rows, each naming a member of `key`."""
    return (
        entities <= source.carried.keys()
        and key in source.bound
        and key not in nullable
        and not source.carried[key]
    )


def _absent_with(
    key: str, facts: ModelFacts, entities: frozenset[str]
) -> frozenset[str]:
    """`key` and the entities a row reaches through it alone."""
    beside: frozenset[str] = frozenset().union(
        *(
            s.bound.keys()
            for s in facts.sources
            if key in s.bound and key not in s.grain
        )
    )
    return frozenset({key}) | (facts.reach_of(frozenset({key})) & entities) - beside


def _aggregates_members(
    concept: BuildConcept, key: str, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    """A `sum(v) by supplier_id`, NULL for the group naming no supplier though
    `v` has a default."""
    lineage = concept.lineage
    return (
        isinstance(lineage, BuildAggregateWrapper)
        and lineage.function.operator not in ZERO_ON_EMPTY_AGGREGATES
        and keyspace.entities_of(concept.grain.components) == {key}
        and all(
            fixed_by_member(unfiltered(arg), key, keyspace, environment)
            for arg in aggregate_arguments(concept)
        )
    )


def _absent_on(
    addresses: Iterable[str],
    key: str,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The `addresses` NULL on every row of `region`."""
    return frozenset(
        a
        for a in addresses
        if (concept := environment.concepts.get(a)) is not None
        and not is_grain_pinned(concept)
        and not keyspace.defined_on(a, region)
        and (
            null_on_padding(concept, region, keyspace, environment)
            or _aggregates_members(concept, key, keyspace, environment)
        )
    )


def _emptied_by(
    key: str,
    region: Region,
    keyspace: Keyspace,
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """What the WHERE rejects every row of `region` by."""
    emptied = _absent_on(null_rejected(conditions), key, region, keyspace, environment)
    for sides in rejected_by_sides(conditions):
        found = [_absent_on(side, key, region, keyspace, environment) for side in sides]
        if all(found):
            emptied = emptied.union(*found)
    return emptied


def with_unnamed_regions(
    keyspace: Keyspace,
    facts: ModelFacts,
    datasources: Sequence[BuildDatasource],
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
) -> Keyspace:
    entities = keyspace.regions[0].present
    canonical = facts.canonical
    nullable = {
        ds.identifier: frozenset(canonical.get(k, k) for k in ds.unnamed_keys)
        for ds in datasources
    }
    bound = frozenset().union(*nullable.values()) & entities
    keys = {k for base in bound for k in _absent_with(base, facts, entities)}
    regions = {
        key: Region(
            present=entities - _absent_with(key, facts, entities),
            witnesses=frozenset(
                s.identifier
                for s in facts.sources
                if _names_every_row(
                    s, key, nullable.get(s.identifier, frozenset()), entities
                )
            ),
        )
        for key in sorted(keys)
    }
    return dataclasses.replace(
        keyspace,
        unnamed_regions={
            key: dataclasses.replace(
                region,
                emptied_by=_emptied_by(key, region, keyspace, conditions, environment),
            )
            for key, region in regions.items()
            if not region.witnesses
        },
    )
