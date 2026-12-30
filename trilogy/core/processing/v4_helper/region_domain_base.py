"""A region domain's record, the scope it is decided in, and the region reads
its steps share: whether a region is demanded, padded, mixed or split, and the
NULL members of its spans."""

from dataclasses import dataclass

from trilogy.core.enums import Derivation, Granularity
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace, Region

from .extent_ownership import takes_a_value_on_padding
from .models import ConceptAttrs, DomainKind, GroupBucket, RootReason
from .region_reads import arguments_within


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
    totals: bool = False,
) -> bool:
    """Whether the region's rows are rows of the statement, or with `totals`
    of a total beside them (`count(city) by *`), which reads rows the
    statement shows none of."""
    if region.spans & keyspace.output_demanded_spans and keyspace.carries_output(
        region
    ):
        return True
    return _counted(region, keyspace, concept_attrs, environment, label, totals)


def _counted(
    region: Region,
    keyspace: Keyspace,
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    label: str | None,
    totals: bool = False,
) -> bool:
    # a WHERE filters the statement's rows and never adds one: an aggregate
    # of its own counting the region (`where count(customer_id) by
    # customer_id > 0`) asks for no row of it
    return any(
        label in (None, a.label)
        and (totals or not _total_beside_rows(a, region, keyspace, environment))
        and a.derivation == Derivation.AGGREGATE
        and not a.existence_only
        and not a.is_condition
        and (
            # its rows are the total's, never shown: no domain of their own
            label is None
            and _totals_one_row(a.address, environment)
            # a model of no aircraft has no `tail` to count, though it reaches one
            or arguments_within(
                environment.concepts.get(a.address),
                keyspace.keys_of,
                region.reach & region.present,
            )
        )
        for a in concept_attrs.values()
    )


def _total_beside_rows(
    attrs: ConceptAttrs,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """A total the select's rows stand beside. A rowset's body is planned once
    for both, so a region of its rows stays the rows' too."""
    return (
        _is_one_row(attrs.address, environment)
        and not all(_is_one_row(o, environment) for o in keyspace.outputs)
        and not any(
            environment.concepts[span].derivation == Derivation.ROWSET
            for span in region.spans
        )
    )


def _is_one_row(address: str, environment: BuildEnvironment) -> bool:
    concept = environment.concepts.get(address)
    return concept is not None and concept.granularity == Granularity.SINGLE_ROW


def _totals_one_row(address: str, environment: BuildEnvironment) -> bool:
    """A total of one-row values (`count(1)`) reads its row where the WHERE
    keeps any, an entity's row with no fact included."""
    concept = environment.concepts.get(address)
    return (
        concept is not None
        and _is_one_row(address, environment)
        and concept.lineage is not None
        and all(
            c.granularity == Granularity.SINGLE_ROW
            for c in concept.lineage.concept_arguments
        )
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


@dataclass(frozen=True)
class RegionScope:
    """One region of one label: the buckets that split for it and what of the
    scope's root demand it carries."""

    region: Region
    label: str
    buckets: dict[str, GroupBucket]
    keyspace: Keyspace
    environment: BuildEnvironment
    eligible: list[GroupBucket]
    carried: frozenset[str]

    def domain(
        self,
        kind: DomainKind,
        note: str = "",
    ) -> RegionDomain:
        return RegionDomain(self.region, kind, self.label, self.carried, note=note)


def region_scope(
    region: Region,
    label: str,
    buckets: dict[str, GroupBucket],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> RegionScope:
    eligible = [
        b for b in buckets.values() if b.label == label and _splits_for_region(b)
    ]
    carried = frozenset(
        m for b in eligible for m in b.primary_members if keyspace.carried_on(m, region)
    )
    return RegionScope(region, label, buckets, keyspace, environment, eligible, carried)


def _takes_a_value_on_a_null_member(
    buckets: dict[str, GroupBucket],
    label: str,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """A row-level derivation of what the region carries that is not NULL on a
    fact row keyed on the span's NULL member, where every entity but the
    span's is present. An aggregate, and what is derived from one, groups that
    member on the fact's rows."""
    if not region.spans & keyspace.value_null_spans:
        return False
    row = keyspace.row_absent(region.spans)
    return any(
        b.derivation == Derivation.BASIC
        and keyspace.carried_on(m, region)
        and _null_propagating(environment.concepts.get(m))
        and takes_a_value_on_padding(m, row, keyspace, environment)
        for b in buckets.values()
        if b.label == label
        for m in b.primary_members
    )


def _null_propagating(concept: BuildConcept | None) -> bool:
    """Every lineage step is a per-row scalar of its arguments, so NULL inputs
    give NULL. Stricter than `reads_rows_only` on purpose: a window or filter
    over the NULL member's rows can still take a value (`row_number()` is 1
    there), while for `reads_rows_only` it is enough that no aggregate is
    crossed, since `where order_seq is null` must keep the orderless customer
    (`test_derived_key_domain`)."""
    if concept is None or concept.lineage is None:
        return concept is not None
    return concept.derivation == Derivation.BASIC and all(
        _null_propagating(arg) for arg in concept.lineage.concept_arguments
    )


def _null_members(scope: RegionScope) -> frozenset[str]:
    # a fact binding the span `?` holds a NULL member no dimension row does:
    # `coalesce(name, 'unknown')` is 'unknown' on its rows, which a domain of
    # the dimension's rows alone would pad instead. Such a domain holds the
    # NULL member too (`group_build._with_null_members`), and its rows
    # join back null-safely; where nothing takes a value on it the fact's
    # rows pass through the join back unmatched, which is the same answer.
    region, keyspace = scope.region, scope.keyspace
    if _takes_a_value_on_a_null_member(
        scope.buckets, scope.label, region, keyspace, scope.environment
    ):
        return region.spans & keyspace.value_null_spans
    return frozenset()
