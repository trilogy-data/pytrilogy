"""An aggregate's groups over an extension region's rows.

A grain is minimized by the keys that imply the rest of it (`city` of a
flight's `id`). Where those keys are absent they imply nothing: every row of
the region falls into their one NULL group, whatever it shows. So an aggregate
counting such rows states what it groups by there, and which of its members
read many rows in a group that is one row wherever the keys are present."""

from collections.abc import Iterable

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.keyspace import Keyspace, Region

from .constants import REPEAT_BLIND_AGGREGATES
from .models import ConceptAttrs, GroupBucket
from .region_domain_streams import apart_by, nullable_bindings
from .region_reads import aggregates_over_region


def group_by_shown_values(
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    shown: frozenset[str],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> None:
    """Group each of the select's aggregates by the values it shows of the
    regions it counts, and of any region whose rows would otherwise pair with
    the group of those (`_reads_as`). They split no group where the grouping
    keys are present."""
    holds = {
        region: shown.intersection(domain.primary_members) - region.spans
        for domain in buckets.values()
        if domain.extent_spans
        for region in keyspace.regions_of(domain.extent_spans)
    }
    # a region no domain was split for: its rows stand in the row stream
    holds |= {
        region: frozenset(s for s in shown if keyspace.carried_on(s, region))
        - (region.spans - region.present)
        for region in keyspace.live_regions
        if region.has_own_rows and region not in holds
    }
    nullable = nullable_bindings(environment)
    for bucket in buckets.values():
        grain = bucket.grain_components - {ALL_ROWS_ADDRESS}
        if (
            bucket.derivation != Derivation.AGGREGATE
            or bucket.label
            or not grain
            or not grain <= shown
        ):
            continue
        values = _lost_values(bucket, grain, holds, nullable, keyspace, environment)
        bucket.grain_components |= values
        if bucket.aggregate_input_grain:
            bucket.aggregate_input_grain |= values
        _state_folded_members(bucket, concept_attrs, keyspace, environment)


def _lost_values(
    bucket: GroupBucket,
    grain: frozenset[str],
    holds: dict[Region, frozenset[str]],
    nullable: set[str],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> frozenset[str]:
    implied = strict_fd_closure(environment, grain)
    lost = {
        region: (values & implied) - apart_by(grain, region, keyspace, environment)
        for region, values in holds.items()
    }
    counted = [
        region
        for region in holds
        if any(
            aggregates_over_region((m,), region, keyspace, environment)
            # `count(tail)` is 0 on a model of no aircraft, as FINAL pads it
            and any(keyspace.defined_on(a, region) for a in _arguments(m, environment))
            for m in bucket.primary_members
        )
    ]
    own = frozenset().union(*(lost[region] for region in counted))
    return own.union(
        *(
            values
            for region, values in lost.items()
            if any(
                _reads_as(region, other, grain | own, keyspace, nullable)
                for other in counted
            )
        )
    )


def _reads_as(
    region: Region,
    other: Region,
    grain: frozenset[str],
    keyspace: Keyspace,
    nullable: set[str],
) -> bool:
    """A row of `region` may show what one of `other` does under `grain`: every
    key one of them lacks can be NULL on the other."""
    return all(
        key in nullable or keyspace.held_on(key, region) == keyspace.held_on(key, other)
        for key in grain
    )


def _state_folded_members(
    bucket: GroupBucket,
    concept_attrs: dict[str, ConceptAttrs],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> None:
    """The members reading a key the grouping keys fix, except on a region they
    are absent from (`count(model) by id`, of the models no flight has): one
    group there holds many. A count of the key is DISTINCT; one a repeat
    changes reads its rows at the key."""
    grain = _naming_keys(bucket.grain_components - {ALL_ROWS_ADDRESS}, environment)
    implied = strict_fd_closure(environment, grain)
    fixed = [
        (region, apart_by(grain, region, keyspace, environment))
        for region in keyspace.live_regions
        if region.has_own_rows
    ]
    for member, node in zip(bucket.primary_members, bucket.primary_node_ids):
        attrs = concept_attrs[node]
        counts_values = (
            attrs.counted_key is not None
            or attrs.aggregate_operator in REPEAT_BLIND_AGGREGATES
        )
        folded = frozenset(
            key
            for region, apart in fixed
            for argument in _arguments(member, environment)
            if keyspace.defined_on(argument, region)
            # one value, whatever number of rows hold it
            if not (counts_values and argument in apart)
            for key in (keyspace.keys_of(argument) & region.present & implied) - apart
        )
        if not folded:
            continue
        bucket.folded_on[member] = folded
        if attrs.counted_key is not None:
            bucket.aggregate_distinct_addrs.add(member)
        elif not counts_values:
            bucket.aggregate_input_grain |= folded


def _naming_keys(
    grain: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """The grouping keys, and the key each `unique property` among them names."""
    return grain.union(
        *(
            concept.keys or ()
            for g in grain
            if (concept := environment.concepts.get(g)) is not None
            and concept.purpose == Purpose.UNIQUE_PROPERTY
        )
    )


def _arguments(member: str, environment: BuildEnvironment) -> list[str]:
    concept = environment.concepts.get(member)
    if concept is None or not isinstance(concept.lineage, BuildAggregateWrapper):
        return []
    return [a.address for a in concept.lineage.function.concept_arguments]


def unshown_region_keys(
    outputs: frozenset[str],
    split: Iterable[frozenset[str]],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The keys the `split` regions' rows hold and the outputs present there do
    not tell apart: `mname, tail` shows two models of no aircraft as one row,
    though `tail` implies the model everywhere else."""
    spans = set(split) - {frozenset()}
    return frozenset().union(
        *(
            region.present - apart_by(outputs, region, keyspace, environment)
            for region in keyspace.live_regions
            if region.spans in spans
        )
    )
