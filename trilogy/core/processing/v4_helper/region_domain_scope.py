"""A region's domain: its scope, members, undelivered filters, null members
and padding values."""

from collections.abc import Collection, Iterator
from dataclasses import dataclass

from trilogy.constants import logger
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import is_grain_pinned
from trilogy.core.models.keyspace import Keyspace, Region

from .constants import GROUPING_DERIVATIONS, ROW_STREAM_DERIVATIONS, DepthLabel
from .extent_ownership import takes_a_value_on_padding
from .group_graph_base import _grain_determines
from .labels import label_scope
from .models import ConceptAttrs, DomainKind, GroupBucket, RootReason
from .projection import reads_a_rollup, reads_rows_only
from .region_domain_base import (
    RegionDomain,
    _counted,
    _mixes_region,
    _pads_region,
    _region_is_demanded,
    _splits_for_region,
)
from .region_reads import (
    fed_gate,
    inline_arguments_taking_a_value,
    keyless,
    nameable,
    reads_fed_gate,
    restated_over_region,
)


def _filters_region_domain(
    address: str,
    region: Region,
    keyspace: Keyspace,
    carried: set[str],
    environment: BuildEnvironment,
    outputs: list[BuildConcept],
) -> bool:
    """Whether a WHERE reading `address` still filters a region domain's rows.

    The domain reaches FINAL beside the filtered row stream, not through it, so
    an atom hosted anywhere else is lost on the rows the domain adds back. A
    column the domain carries is filtered on the domain itself. Anything else
    is restated where the domain's rows join back (`restated_over_region`, the
    rule condition placement applies), riding there as a hidden column when
    the statement does not project it: a value carried on the region (a
    scalar over an aggregate by the span, read off the domain), or an absent
    value read from rows alone or off a rowset boundary, NULL on the extension
    row, or a pinned value (`grain_pin`), whose fallback fires there. So is an
    aggregate the region's rows do not feed (`sum(amount) by
    status`): it pairs on solid keys and is absent on the extension row."""
    if address in carried:
        return True
    if not restated_over_region(
        address, region, carried, keyspace, outputs, environment
    ):
        return False
    if keyspace.carried_on(address, region) or keyless(address, keyspace):
        return True
    concept = environment.concepts.get(address)
    if concept is None:
        return False
    # a pinned value is evaluated on every select row, the join-back's
    # included; past a span with a NULL member of its own the join back would
    # pair the padding with that member's values
    if is_grain_pinned(concept) and not region.spans & keyspace.value_null_spans:
        return True
    if concept.derivation == Derivation.AGGREGATE:
        return True
    return concept.derivation in (
        Derivation.ROOT,
        Derivation.ROWSET,
    ) or _reads_absent_rows(concept, region, keyspace)


def _reads_absent_rows(
    concept: BuildConcept, region: Region, keyspace: Keyspace
) -> bool:
    """A row-stream derivation over a row value `region` lacks (`case when
    amount = min(amount) by user_id ...`) has a row only where that value's
    row exists: the solid rows compute it (`solid_groups`), and it is NULL on
    the extension row whatever else it reads. A pinned value's anchors are
    not its reads (`grain_pin`)."""
    if (
        concept.derivation not in ROW_STREAM_DERIVATIONS
        or concept.lineage is None
        or is_grain_pinned(concept)
    ):
        return False
    return any(
        (
            arg.derivation in (Derivation.ROOT, Derivation.ROWSET)
            and not keyspace.defined_on(arg.address, region)
        )
        or _reads_absent_rows(arg, region, keyspace)
        for arg in concept.lineage.concept_arguments
    )


def _scope_members(
    buckets: dict[str, GroupBucket],
    label: str,
    derivations: Collection[Derivation],
    exact: bool,
) -> Iterator[str]:
    """Primary members of `derivations` buckets in `label` (`exact`) or in any
    phase of its scope."""
    scope = label_scope(label)
    for bucket in buckets.values():
        in_scope = bucket.label == label if exact else bucket.scope == scope
        if in_scope and bucket.derivation in derivations:
            yield from bucket.primary_members


def _needs_solid_rows(
    buckets: dict[str, GroupBucket],
    label: str,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """Whether something in `label` must be evaluated on rows the region is
    absent from: a row-stream derivation that takes a value on the padding
    (`count(grain(s.o, s.sk))`: the hash coalesces NULLs), or an aggregate
    whose inline argument does."""
    return any(
        takes_a_value_on_padding(m, region, keyspace, environment)
        for m in _scope_members(buckets, label, ROW_STREAM_DERIVATIONS, exact=True)
    ) or any(
        inline_arguments_taking_a_value(
            environment.concepts.get(m), region, keyspace, environment
        )
        for m in _scope_members(buckets, label, (Derivation.AGGREGATE,), exact=True)
    )


def _named_value_on_padding(
    buckets: dict[str, GroupBucket],
    label: str,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """A named row-stream derivation of the scope, its WHERE included, takes a
    value on a padded row of `region`. One reading a ROLLUP pass is computed
    on the pass's subtotal rows, where no region is absent."""
    return any(
        takes_a_value_on_padding(m, region, keyspace, environment)
        and not reads_a_rollup(m, environment)
        for m in _scope_members(buckets, label, ROW_STREAM_DERIVATIONS, exact=False)
    )


def _inline_values_on_padding(
    buckets: dict[str, GroupBucket],
    label: str,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> list[BuildConceptArgs]:
    """The inline arguments of the scope's aggregates doing the same."""
    return [
        argument
        for m in _scope_members(buckets, label, (Derivation.AGGREGATE,), exact=False)
        for argument in inline_arguments_taking_a_value(
            environment.concepts.get(m), region, keyspace, environment
        )
    ]


def _own_bucket(
    region: Region,
    label: str,
    eligible: list[GroupBucket],
    rowset: list[GroupBucket],
    members: dict[str, str],
    null_members: frozenset[str],
) -> GroupBucket:
    extent = f"extent:{'|'.join(sorted(region.spans))}"
    domain = GroupBucket(
        depth_label=rowset[0].depth_label if rowset else DepthLabel.ROOT,
        derivation=Derivation.ROWSET if rowset else Derivation.ROOT,
        grain_components=frozenset(),
        label=label,
        discriminator=f"{rowset[0].discriminator}:{extent}" if rowset else extent,
        boundary=rowset[0].boundary if rowset else None,
        extent_spans=region.spans,
        null_member_spans=null_members,
        reason=RootReason.REGION,
    )
    depths = {a: d for b in eligible for a, d in b.member_depths.items()}
    for address, node_id in members.items():
        domain.add_member(address, node_id, depths.get(address, DepthLabel.ROOT))
    return domain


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


def _tests_absence(
    addresses: Collection[str], region: Region, keyspace: Keyspace
) -> bool:
    return any(not keyspace.defined_on(a, region) for a in addresses)


@dataclass(frozen=True)
class _RegionScope:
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


def _region_scope(
    region: Region,
    label: str,
    buckets: dict[str, GroupBucket],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> _RegionScope:
    eligible = [
        b for b in buckets.values() if b.label == label and _splits_for_region(b)
    ]
    carried = frozenset(
        m for b in eligible for m in b.primary_members if keyspace.carried_on(m, region)
    )
    return _RegionScope(
        region, label, buckets, keyspace, environment, eligible, carried
    )


def _shared_rows_domain(
    scope: _RegionScope,
    named: bool,
    inline: list[BuildConceptArgs],
    relation_spans: set[str],
    rollup_padded: frozenset[str],
) -> RegionDomain | None:
    """A domain whose rows the scope's existing row stream supplies, or None
    when the region needs rows of its own."""
    if scope.carried & rollup_padded and (
        not (named or inline) or not all(nameable(argument) for argument in inline)
    ):
        # a rollup's subtotal rows NULL the key a domain would join back on,
        # so the region's rows enter below the pass or not at all. The padded
        # plan does that, and is right while nothing below the pass takes a
        # value on a padded row. A derivation that does is computed on the
        # solid rows and the domain pads it under the pass
        # (`evaluated_over_region`): a named one as its own node, an inline
        # function argument once the strategy builder stands a concept in
        # for it. Any other inline argument has no node to compute on first,
        # and keeps the padded plan.
        return scope.domain(DomainKind.PADDED, note="rollup key")
    if scope.region.spans & relation_spans and not named:
        return scope.domain(DomainKind.RELATION)
    if not any(_mixes_region(b, scope.region, scope.keyspace) for b in scope.eligible):
        return scope.domain(DomainKind.ROW_STREAM)
    return None


def _rows_enter_below(
    scope: _RegionScope,
    concept_attrs: dict[str, ConceptAttrs],
    mandatory_list: list[BuildConcept],
) -> bool:
    """Whether the row stream joins a region's own source below an aggregate
    already: one is keyed on what only that source holds (`by pop`), so its
    unmatched rows enter with that join, and every aggregate above reads one
    stream. Where all are keyed on the spans (`by city`), the solid rows group
    without the source, and the domain joins once above them; an ungated
    aggregate alone joins it once either way. One stream has
    one answer: every region of the scope must be able to enter there."""
    scopes = [
        _region_scope(r, scope.label, scope.buckets, scope.keyspace, scope.environment)
        for r in scope.keyspace.live_regions
        if r.has_own_rows
        and _region_is_demanded(
            r, scope.keyspace, concept_attrs, scope.environment, scope.label
        )
    ]
    groupings = [
        b for b in scope.buckets.values() if b.derivation in GROUPING_DERIVATIONS
    ]
    grains = [b.grain_components for b in groupings if b.label == scope.label]
    return (
        len(groupings) > 1
        and any(_keyed_past_the_spans(s, grains) for s in scopes)
        and not _reads_a_stored_aggregate(scope)
        and not _pairs_absent_keys(scope, [s.region for s in scopes])
        and not any(
            _null_members(s)
            or _shows_region_rows(s, grains, mandatory_list)
            or _aggregates_on_padding(s)
            for s in scopes
        )
    )


def _keyed_past_the_spans(scope: _RegionScope, grains: list[frozenset[str]]) -> bool:
    return any(
        key not in scope.region.spans and scope.keyspace.carried_on(key, scope.region)
        for grain in grains
        for key in grain
    )


def _reads_a_stored_aggregate(scope: _RegionScope) -> bool:
    """The row stream holds an aggregate off its summary, one row per group:
    joined below another aggregate it repeats."""
    return any(
        (concept := scope.environment.concepts.get(member)) is not None
        and concept.derivation == Derivation.AGGREGATE
        for bucket in scope.eligible
        for member in bucket.primary_members
    )


def _shows_region_rows(
    scope: _RegionScope,
    grains: list[frozenset[str]],
    mandatory_list: list[BuildConcept],
) -> bool:
    """FINAL shows the region's rows themselves, no aggregate's groups: they
    are read beside the aggregates whatever those are keyed on."""
    shown = frozenset(
        c.address
        for c in mandatory_list
        if c.derivation == Derivation.ROOT or reads_rows_only(c)
    )
    return (
        bool(shown)
        and all(scope.keyspace.carried_on(a, scope.region) for a in shown)
        and not any(
            _grain_determines(scope.environment, grain, shown) for grain in grains
        )
    )


def _aggregates_on_padding(scope: _RegionScope) -> bool:
    """An aggregate keyed on what the region lacks reads what it carries
    (`group(seats) by flight_id`, of a model no flight has): the padded rows
    are a NULL group of it, holding a value."""
    region, keyspace = scope.region, scope.keyspace
    return any(
        keyspace.carried_on(arg.address, region)
        for b in scope.buckets.values()
        if b.derivation in GROUPING_DERIVATIONS
        and not all(
            keyspace.defined_on(key, region)
            for key in b.grain_components - {ALL_ROWS_ADDRESS}
        )
        for member in b.primary_members
        if (concept := scope.environment.concepts.get(member)) and concept.lineage
        for arg in concept.lineage.concept_arguments
    )


def _pairs_absent_keys(scope: _RegionScope, regions: list[Region]) -> bool:
    """An aggregate is keyed on what one of `regions` lacks and a fact row's
    NULL span leaves NULL too: a region of no city is not the trees of no
    city, and one stream would group the two."""
    keyspace = scope.keyspace
    nullable = {
        key
        for b in scope.buckets.values()
        if b.derivation in GROUPING_DERIVATIONS
        for key in b.grain_components
        for r in keyspace.live_regions
        if r.has_own_rows
        and r.spans <= keyspace.value_null_spans
        and keyspace.carried_on(key, r)
    }
    return any(not keyspace.defined_on(key, r) for r in regions for key in nullable)


def _domain_members(
    scope: _RegionScope, sources: list[GroupBucket], rowset: list[GroupBucket]
) -> dict[str, str]:
    # beside a rowset the domain is the boundary again; otherwise it takes
    # every member of the region the scope's row stream holds
    holders = rowset or [b for b in scope.eligible if b.derivation == Derivation.ROOT]
    return {
        address: node_id
        for b in (*sources, *holders)
        for address, node_id in zip(b.primary_members, b.primary_node_ids)
        if scope.keyspace.carried_on(address, scope.region)
    }


def _undelivered_filters(
    scope: _RegionScope,
    padding_values: bool,
    members: dict[str, str],
    condition_arg_addresses: frozenset[str],
    mandatory_list: list[BuildConcept],
) -> list[str]:
    """The WHERE arguments no host filters the domain's rows by."""
    region, keyspace, environment = scope.region, scope.keyspace, scope.environment
    # a statement-wide value the region's rows feed (`avg(bal) by *` in the
    # WHERE, `count(customer_id)` selected) is evaluated over the domain too.
    # Beside an atom testing a value absent on the region (`order_id is
    # null`), which the domain restates at its join back, after a selected
    # one, the padded plan is the one that applies it first, and the smaller
    # beside a gate. It is right while nothing takes a value on a padded row
    gated = (
        not padding_values
        and _tests_absence(condition_arg_addresses, region, keyspace)
        and (
            any(
                fed_gate(address, region, keyspace, environment)
                for address in condition_arg_addresses
            )
            or any(
                reads_fed_gate(output, region, keyspace, environment)
                for output in mandatory_list
            )
        )
    )
    return sorted(
        address
        for address in condition_arg_addresses
        if gated
        or not _filters_region_domain(
            address, region, keyspace, set(members), environment, mandatory_list
        )
    )


def _null_members(scope: _RegionScope) -> frozenset[str]:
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


def _region_domain(
    region: Region,
    label: str,
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    keyspace: Keyspace,
    condition_arg_addresses: frozenset[str],
    mandatory_list: list[BuildConcept],
    relation_spans: set[str],
    rollup_padded: frozenset[str],
) -> RegionDomain | None:
    scope = _region_scope(region, label, buckets, keyspace, environment)
    if not scope.carried or not _region_is_demanded(
        region, keyspace, concept_attrs, environment, label
    ):
        return None
    if not keyspace.arm_blind_output_within(region.own_reach) and not _counted(
        region, keyspace, concept_attrs, environment, label
    ):
        # demanded only through an arm of a merged attribute: a domain of one
        # arm's rows would join the other arm's facts on it and drop those
        # keyed on neither, which the padded plan keeps
        return scope.domain(DomainKind.PADDED, note="merged attribute arm")
    args = (buckets, label, region, keyspace, environment)
    named, inline = _named_value_on_padding(*args), _inline_values_on_padding(*args)
    shared = _shared_rows_domain(scope, named, inline, relation_spans, rollup_padded)
    if shared is not None:
        return shared
    if not (named or inline) and _rows_enter_below(
        scope, concept_attrs, mandatory_list
    ):
        return scope.domain(DomainKind.PADDED, note="joined below an aggregate")
    sources = [
        b for b in scope.eligible if _pads_region(b, region, keyspace, environment)
    ]
    if not sources:
        # a rollup over the region's rows the keyspace does not model
        return scope.domain(DomainKind.PADDED, note="materialized aggregate")
    rowset = [b for b in sources if b.derivation == Derivation.ROWSET]
    if rowset and not _needs_solid_rows(*args):
        return scope.domain(DomainKind.BOUNDARY)
    members = _domain_members(scope, sources, rowset)
    undelivered = _undelivered_filters(
        scope, bool(named or inline), members, condition_arg_addresses, mandatory_list
    )
    if undelivered:
        note = f"no host filters its rows by {undelivered}"
        logger.info(f"region {region.describe()} keeps its padded plan: {note}")
        return scope.domain(DomainKind.PADDED, note=note)
    own = _own_bucket(
        region, label, scope.eligible, rowset, members, _null_members(scope)
    )
    return RegionDomain(region, DomainKind.OWN, label, frozenset(members), own)
