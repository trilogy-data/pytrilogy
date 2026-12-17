"""A region domain's record, and the region reads its steps share: whether a
region is demanded, padded, mixed or split."""

from dataclasses import dataclass

from trilogy.core.enums import Derivation
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace, Region

from .models import ConceptAttrs, DomainKind, GroupBucket, RootReason
from .region_reads import aggregates_over_region


def _splits_for_region(bucket: GroupBucket) -> bool:
    """A plain keyed ROOT bucket, or a cluster the dim peel took out of one,
    or a rowset boundary (a row source whose body padded the region)."""
    return bucket.derivation == Derivation.ROWSET or bucket.reason in (
        RootReason.ROW_STREAM,
        RootReason.ENTITY,
    )


def _region_is_demanded(
    region: Region,
    keyspace: Keyspace,
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    label: str | None = None,
) -> bool:
    if region.spans & keyspace.output_demanded_spans and keyspace.carries_output(
        region
    ):
        return True
    return _counted(region, keyspace, concept_attrs, environment, label)


def _counted(
    region: Region,
    keyspace: Keyspace,
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    label: str | None,
) -> bool:
    # a WHERE filters the statement's rows and never adds one: an aggregate
    # of its own counting the region (`where count(customer_id) by
    # customer_id > 0`) asks for no row of it
    return any(
        label in (None, a.label)
        and a.derivation == Derivation.AGGREGATE
        and not a.existence_only
        and not a.is_condition
        and aggregates_over_region((a.address,), region, keyspace, environment)
        for a in concept_attrs.values()
    )


def _mixes_region(bucket: GroupBucket, region: Region, keyspace: Keyspace) -> bool:
    held = [
        keyspace.carried_on(m, region)
        for m in bucket.primary_members
        if not keyspace.foreign_to(m, region)
    ]
    return any(held) and not all(held)


def _holds_a_materialized_aggregate(
    bucket: GroupBucket,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """A summary table rolled up to the statement's grain, held as a ROOT: a
    rollup over the region's rows the keyspace does not model. One keyed by
    the region's span (`total_amount` by customer) is an attribute of the
    region's entity like any other, and the domain carries it."""
    return any(
        (c := environment.concepts.get(m)) is not None
        and c.is_aggregate
        and not keyspace.carried_on(m, region)
        for m in bucket.primary_members
    )


def _pads_region(
    bucket: GroupBucket,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """Something the region carries sourced beside something absent on it: the
    bucket's rows are the solid stream beside the region's domain. A bucket
    reading a MATERIALIZED aggregate is not modelled yet and keeps the padded
    plan."""
    return _mixes_region(
        bucket, region, keyspace
    ) and not _holds_a_materialized_aggregate(bucket, region, keyspace, environment)


@dataclass
class RegionDomain:
    """A live extension region the statement asks rows of, what the scope's
    root demand holds that the region carries, and where those rows come
    from. Only an OWN domain has a bucket."""

    region: Region
    kind: DomainKind
    label: str
    carried: frozenset[str]
    bucket: GroupBucket | None = None
    note: str = ""
