"""Where a region's rows enter the plan: in the row stream itself, below the
aggregates, or from a domain of their own beside it."""

from itertools import combinations

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.keyspace import Region

from .constants import GROUPING_DERIVATIONS
from .group_graph_base import _grain_determines
from .models import ConceptAttrs
from .projection import reads_rows_only
from .region_domain_base import (
    RegionScope,
    _null_members,
    _region_is_demanded,
    region_scope,
)


def rows_filtered_together(
    scope: RegionScope,
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
) -> bool:
    """One atom reads what two regions hold apart (`origin = 'Xray' or model =
    'm3'`): only the stream the aggregates read, padded with both, holds every
    value it tests. Not where that stream would lose a region's rows, or group
    them with a fact's NULL."""
    scopes = [
        region_scope(r, scope.label, scope.buckets, scope.keyspace, scope.environment)
        for r in scope.keyspace.live_regions
        if r.has_own_rows
    ]
    return (
        any(b.derivation in GROUPING_DERIVATIONS for b in scope.buckets.values())
        and any(
            _reads_apart(atom, scopes)
            for clause in conditions
            for atom in decompose_condition(clause.conditional)
        )
        and not _pairs_absent_keys(scope, [s.region for s in scopes])
        and not any(
            grouped_away(s) or _looked_up_beside_the_stream(s, mandatory_list)
            for s in scopes
        )
    )


def _looked_up_beside_the_stream(
    scope: RegionScope, mandatory_list: list[BuildConcept]
) -> bool:
    """A shown value of the region is joined back to an aggregate keyed on what
    its rows lack (`model_name` beside `count(1) by model, city`): a second read
    of the filtered stream, for a value the region's own domain carries."""
    region = scope.region
    shown = frozenset(c.address for c in mandatory_list)
    return any(
        any(not scope.keyspace.defined_on(k, region) for k in b.grain_components)
        and _carries_any(scope, shown.difference(b.grain_components, b.primary_members))
        for b in scope.buckets.values()
        if b.derivation == Derivation.AGGREGATE
    )


def _reads_apart(atom: BoolExpr, scopes: list[RegionScope]) -> bool:
    held = [
        {
            a.address
            for a in atom.row_arguments
            if s.keyspace.carried_on(a.address, s.region)
        }
        for s in scopes
    ]
    return any(a - b and b - a for a, b in combinations(held, 2))


def rows_enter_below(
    scope: RegionScope,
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
        region_scope(r, scope.label, scope.buckets, scope.keyspace, scope.environment)
        for r in scope.keyspace.live_regions
        if r.has_own_rows
        and _region_is_demanded(
            r, scope.keyspace, concept_attrs, scope.environment, scope.label
        )
    ]
    groupings = [
        b for b in scope.buckets.values() if b.derivation in GROUPING_DERIVATIONS
    ]
    # a shown total is in the grain beside it, and no table's column
    totals = {m for b in groupings for m in b.primary_members}
    keyed = [(b.label == scope.label, b.grain_components - totals) for b in groupings]
    grains = [grain for shown, grain in keyed if shown]
    gates = [grain for shown, grain in keyed if not shown]
    return (
        len(groupings) > 1
        and any(_keyed_past_the_spans(s, grains) for s in scopes)
        and not any(_stream_forks(s, grains, gates) for s in scopes)
        and not _reads_a_stored_aggregate(scope)
        and not _pairs_absent_keys(scope, [s.region for s in scopes])
        and not any(
            grouped_away(s)
            or _null_members(s)
            or _shows_region_rows(s, grains, mandatory_list)
            or _aggregates_on_padding(s)
            for s in scopes
        )
    )


def _keyed_past_the_spans(scope: RegionScope, grains: list[frozenset[str]]) -> bool:
    return any(_carries_any(scope, grain - scope.region.spans) for grain in grains)


def _stream_forks(
    scope: RegionScope, grains: list[frozenset[str]], gates: list[frozenset[str]]
) -> bool:
    """Some of the select's groupings, and no gate, are keyed on what a lookup
    past the region's source reaches (`by climate`, of a city's region): they
    read the stream with that table joined, the others without, and the
    region's rows and the gates join each. A gate keyed so joins it for all."""
    own = _own_columns(scope)
    shown = [_carries_any(scope, grain - own) for grain in grains]
    gated = [_carries_any(scope, grain - own) for grain in gates]
    return bool(gated) and not any(gated) and any(shown) and not all(shown)


def _carries_any(scope: RegionScope, keys: frozenset[str]) -> bool:
    return any(scope.keyspace.carried_on(key, scope.region) for key in keys)


def _own_columns(scope: RegionScope) -> frozenset[str]:
    """What the region's own source holds."""
    datasources = scope.environment.datasources
    return scope.region.spans.union(
        *(
            (c.address for c in datasources[name].output_concepts)
            for name in scope.region.witnesses
            if name in datasources
        )
    )


def _reads_a_stored_aggregate(scope: RegionScope) -> bool:
    """The row stream holds an aggregate off its summary, one row per group:
    joined below another aggregate it repeats."""
    return any(
        (concept := scope.environment.concepts.get(member)) is not None
        and concept.derivation == Derivation.AGGREGATE
        for bucket in scope.eligible
        for member in bucket.primary_members
    )


def _shows_region_rows(
    scope: RegionScope,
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


def _aggregates_on_padding(scope: RegionScope) -> bool:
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


def grouped_away(scope: RegionScope) -> bool:
    """A grouping no value of which exists on the region reads the solid rows
    alone (`group(seats) by flight_id`, of an airport no flight names), so the
    region's rows do not reach the aggregate over it."""
    return any(
        b.derivation == Derivation.GROUP_TO
        and not any(
            scope.keyspace.defined_on(m, scope.region) for m in b.primary_members
        )
        for b in scope.buckets.values()
    )


def _pairs_absent_keys(scope: RegionScope, regions: list[Region]) -> bool:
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
