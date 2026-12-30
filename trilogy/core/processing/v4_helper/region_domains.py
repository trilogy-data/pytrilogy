"""Region domains: a live `~` extension region's own rows, carried by a ROOT
group of their own so a derivation absent there never reads padded rows.
Created during grouping, fed to the scalars that evaluate on the region, and
restated at FINAL for the WHERE atoms over it.

A region gets a domain only when demanded (an output is a function of what
its spans reach, or an aggregate counts its rows); otherwise FINAL would add
all-NULL rows past the WHERE. The padded plan is right exactly while nothing
takes a value on a padded row. It is the smaller plan where the row stream
joins the region's source below an aggregate anyway (`rows_enter_below`):
the rows enter there, and a gate joins the one stream once. Where a WHERE is
beside several aggregates, one group unites the domains with the solid rows
for all of them (`region_rows`). The spans ride hidden on the domain and every
bucket split from it and are the join axis everywhere; only a bucket that
MIXES kinds of row pads. An aggregate over the region computes its named BASIC
arguments on the solid rows first, then the domain merges in, so `count(x)`
never counts a padded row; a COUNT the domain pads is 0, stamped by the merge
that pads it (`CTE.zero_fills_count`).
"""

from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace, Region
from trilogy.core.processing.condition_absence import args_holding_on_absent

from .extent_ownership import aggregates_nothing_on
from .models import ConceptAttrs, GroupBucket
from .region_domain_base import RegionDomain, _region_is_demanded
from .region_domain_scope import _region_domain


def undemanded_spans(
    keyspace: Keyspace,
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The spans of live regions with rows of their own that nothing in the
    statement asks for: no output is a function of what they reach and no
    aggregate counts them. Such a region is not a row of the statement, so no
    group may extend its spans (`select order_id, label` is the orders; the
    customer with none is not a row of it, and `label` is not evaluated on a
    padding of her). A region under an authored coalescing relation is that
    relation's, and the union machinery decides."""
    coalescing = environment.domain_graph.coalescing_relation_members()
    # a rowset body's region this plan reads nothing of is padded below the
    # boundary; the boundary plans its body without it (`rowset.owned_spans`)
    demanded: set[str] = set()
    held: set[str] = set()
    lacked: set[str] = set()
    for region in keyspace.live_regions:
        if not region.has_own_rows or region.spans & coalescing:
            continue
        if _region_is_demanded(
            region, keyspace, concept_attrs, environment, totals=True
        ):
            demanded |= region.spans
        else:
            held |= region.spans & region.present
            lacked |= region.spans - region.present
    # extending `region` brings in the regions of no city; `city`, which they
    # lack, may be the span of the cities of no tree the statement asks for
    return keyspace.unread_spans | held | (lacked - demanded)


def _gated_out(
    region: Region,
    conditions: list[BuildWhereClause],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """Whether the WHERE tests an aggregate no row of `region` passes:
    `sum(x) by city > 4` drops the city with no trees, `count(tree) by city
    < 2` keeps it."""
    return any(
        arg.address not in args_holding_on_absent(atom)
        and region.spans <= arg.grain.components
        and aggregates_nothing_on(arg, region, keyspace, environment)
        for clause in conditions
        for atom in decompose_condition(clause.conditional)
        for arg in atom.row_arguments
    )


def totalled_spans(
    keyspace: Keyspace,
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The spans only a total asks rows of: `select tree, count(city) by *`
    counts the city with no trees and shows no row for it."""
    shown: set[str] = set()
    totalled: set[str] = set()
    for region in keyspace.live_regions:
        if not region.has_own_rows:
            continue
        asked = (region, keyspace, concept_attrs, environment)
        if _region_is_demanded(*asked):
            shown |= region.spans
        elif _region_is_demanded(*asked, totals=True):
            totalled |= region.spans
    coalescing = environment.domain_graph.coalescing_relation_members()
    return frozenset(totalled - shown - coalescing)


def gated_out_spans(
    spans: frozenset[str],
    conditions: list[BuildWhereClause],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Those of `spans` whose every region the WHERE's aggregates empty."""
    regions = [r for r in keyspace.live_regions if r.has_own_rows and r.spans & spans]
    kept = [
        r.spans for r in regions if not _gated_out(r, conditions, keyspace, environment)
    ]
    return spans.difference(*kept)


def decide_region_domains(
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    keyspace: Keyspace,
    condition_arg_addresses: frozenset[str],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    rollup_padded: frozenset[str],
) -> list[RegionDomain]:
    """Say where the rows of each live extension region the statement asks
    rows of come from (`DomainKind`), giving the region a ROOT bucket of its
    own when the statement derives something absent on it.

    A derived concept is NULL where a key's entity is absent, so it must not
    evaluate over padded rows. The domain bucket carries the region's own rows
    and owns their extent (`elect_extent_owners`); everything feeding the
    derivation pairs on solid keys, and the region's rows join back above it
    (`feed_region_domains_to_present_scalars`). Regions are disjoint, so one
    domain per region.

    Only a region with rows of its own that the statement asks rows of (an
    output within its spans' reach, or an aggregate counting it). A ROWSET
    boundary already holds the region's rows and is split only when something
    must be evaluated on the solid rows (`_needs_solid_rows`). Decided on the
    scope's whole root demand, before any entity peel."""
    relation_spans = environment.domain_graph.coalescing_relation_members()
    # a key carried only to pair with a rowset handle: the boundary's body
    # pads its region, and a domain beside it would hold the rows twice
    pairing_only = {a.address for a in concept_attrs.values() if a.relation_only}
    labels = sorted({b.label for b in buckets.values()})
    domains: list[RegionDomain] = []
    for region in keyspace.live_regions:
        if not region.has_own_rows or region.spans <= pairing_only:
            continue
        assert all(span in environment.concepts for span in region.spans), region
        for label in labels:
            domain = _region_domain(
                region,
                label,
                buckets,
                concept_attrs,
                environment,
                keyspace,
                condition_arg_addresses,
                conditions,
                mandatory_list,
                relation_spans,
                rollup_padded,
            )
            if domain is not None:
                domains.append(domain)
    owned = [d.region for d in domains if d.bucket is not None]
    assert len(owned) == len(set(owned)), "two OWN domains for one region"
    return domains
