"""A filter answered from a finer rollup, and a complete-where source."""

from __future__ import annotations

from dataclasses import dataclass

from trilogy.core.enums import Purpose
from trilogy.core.graph_models import datasource_to_node
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.condition_utility import is_scalar_condition
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    _is_rollable_aggregate,
    at_own_grain,
    filter_finer_row_args,
    holds_every_kept_row,
    joinable_property,
    joined_condition_columns,
    source_rollup_concepts,
)
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.source_dominance import dominators
from trilogy.core.processing.v4_helper.source_request import (
    SourceRequest,
    _arms,
    _condition_canonicals,
    _scan,
)


def _grain_canonicals(grain: BuildGrain, environment: BuildEnvironment) -> set[str]:
    return {
        environment.concepts[c].canonical_address
        for c in grain.components
        if c in environment.concepts
    }


_FinerMatch = tuple[str, BuildDatasource | BuildUnionDatasource, bool]


@dataclass(frozen=True)
class _FinerRollup:
    """A WHERE finer than the requested grain, and what a summary must bind
    and roll up to serve the request under it."""

    conditions: BuildWhereClause
    aggregates: list[BuildConcept]
    target_grain: BuildGrain
    target_canonicals: set[str]
    condition_canonicals: set[str]


def _finer_rollup(request: SourceRequest) -> _FinerRollup | None:
    conditions = request.conditions
    if conditions is None:
        return None
    outputs = request.outputs
    aggregates = [c for c in outputs if c.is_aggregate and _is_rollable_aggregate(c)]
    if not aggregates:
        return None
    environment = request.environment
    target_grain = BuildGrain.from_concepts(outputs, environment=environment)
    target_components = set(target_grain.components)
    # Every output must be a rolled aggregate, a target-grain key, or a
    # dimension's column keyed on one (`tree_form` beside `species`), which is
    # constant within each group; another shape would not survive the roll up.
    if any(
        not c.is_aggregate
        and c.address not in target_components
        and not _keyed_on(c, target_components)
        for c in outputs
    ):
        return None
    if not filter_finer_row_args(conditions, target_grain, environment.concepts):
        return None
    condition_canonicals = _condition_canonicals(conditions)
    target_canonicals = {
        environment.concepts[c].canonical_address if c in environment.concepts else c
        for c in target_components
    } | {c.canonical_address for c in outputs if not c.is_aggregate}
    return _FinerRollup(
        conditions, aggregates, target_grain, target_canonicals, condition_canonicals
    )


def _finer_rollup_candidates(
    request: SourceRequest,
) -> list[tuple[str, BuildDatasource | BuildUnionDatasource]]:
    return [(datasource_to_node(ds), ds) for ds in request.graph.scope.datasources] + [
        (node, ds)
        for node, ds in request.graph.datasources.items()
        if isinstance(ds, BuildUnionDatasource)
    ]


def _binds_rollup_targets(
    request: SourceRequest,
    rollup: _FinerRollup,
    arms: list[BuildDatasource],
    canonicals: frozenset[str],
) -> bool:
    """A target the summary does not bind is a dimension's column keyed on
    its grain, joined on like a filter, when every aggregate groups by it:
    one beside it at a coarser grain is not regrouped by it."""
    concepts = request.environment.concepts
    return all(
        c in canonicals
        or (
            len(arms) == 1
            and joinable_property(concepts.get(c), arms[0])
            and all(
                at_own_grain(a, rollup.target_grain, concepts)
                for a in rollup.aggregates
            )
        )
        for c in rollup.target_canonicals
    )


def _rollup_reads_joined(
    rollup: _FinerRollup,
    ds: BuildDatasource | BuildUnionDatasource,
    canonicals: frozenset[str],
) -> bool:
    return (
        not rollup.target_canonicals <= canonicals
        or not rollup.condition_canonicals <= canonicals
        or not is_scalar_condition(rollup.conditions.conditional)
        or (
            isinstance(ds, BuildDatasource)
            and any(joined_condition_columns(ds, c) for c in rollup.aggregates)
        )
    )


def _finer_rollup_match(
    request: SourceRequest,
    rollup: _FinerRollup,
    node: str,
    ds: BuildDatasource | BuildUnionDatasource,
) -> _FinerMatch | None:
    if not holds_every_kept_row(ds, rollup.conditions):
        return None
    arms = _arms(ds)
    canonicals = frozenset.intersection(
        *(frozenset(c.canonical_address for c in arm.output_concepts) for arm in arms)
    )
    if not _binds_rollup_targets(
        request, rollup, arms, canonicals
    ) or not _rolls_every_aggregate(
        ds, request, rollup.target_grain, rollup.aggregates
    ):
        return None
    joined = _rollup_reads_joined(rollup, ds, canonicals)
    # an arm-by-arm rollup has no joined-dimension plan
    if joined and isinstance(ds, BuildUnionDatasource):
        return None
    return (node, ds, joined)


def _preferred_finer_match(matches: list[_FinerMatch]) -> _FinerMatch:
    """A scan that applies the WHERE alone, then one no other match holds
    fewer rows than, then the finest match closest to the requested grain
    (fewest dropped grain components)."""
    pool = [ds for _, ds, _ in matches]
    matches.sort(
        key=lambda m: (
            m[2],
            dominators(m[1], pool),
            len(m[1].grain.components),
            m[0],
        )
    )
    return matches[0]


def _finer_filter_rollup_source(
    request: SourceRequest,
) -> _FinerMatch | None:
    """A single datasource that can serve an rollup aggregate under a
    filter on a column *finer* than the requested grain.

    The filter splits the requested groups (e.g. `WHERE order_date` below a
    `customer_id` grain), so the only correct plan is to scan a summary table
    that carries both the aggregate and the finer column, push the filter into
    that scan, then roll up to the requested grain. A coarser exact table
    (`agg_by_customer`) can't express the filter: joining its unfiltered count
    to a separately-filtered key list double-counts. We require ONE datasource
    that binds every requested aggregate, holds the requested grain keys, and
    supports the finer filter; otherwise there is no safe pinned source. A
    stacked family qualifies when every arm does: each arm filters and rolls
    its own disjoint rows (`Stack.stacked_summary_sum_exact`).

    The flag is True when the scan cannot apply the WHERE alone: it reads a
    dimension joined onto the summary's grain, or a stored aggregate, which
    a scan never filters on (`datasource_conditions`)."""
    rollup = _finer_rollup(request)
    if rollup is None:
        return None
    matches = [
        match
        for node, ds in _finer_rollup_candidates(request)
        if (match := _finer_rollup_match(request, rollup, node, ds)) is not None
    ]
    if not matches:
        return None
    return _preferred_finer_match(matches)


def _keyed_on(concept: BuildConcept, components: set[str]) -> bool:
    return (
        concept.lineage is None
        and concept.purpose == Purpose.PROPERTY
        and bool(concept.keys)
        and set(concept.keys or ()) <= components
    )


def _rolls_every_aggregate(
    datasource: BuildDatasource | BuildUnionDatasource,
    request: SourceRequest,
    target_grain: BuildGrain,
    aggregates: list[BuildConcept],
) -> bool:
    rolled = source_rollup_concepts(
        datasource=datasource,
        requested_concepts=list(request.outputs),
        concepts_by_address=request.environment.concepts,
        datasources=request.graph.scope.datasources,
        target_grain=target_grain,
        conditions=request.conditions,
        # an `agg(x ? c)` reading a joined column: the joined plan serves it
        joined=True,
    )
    rolled_addresses = {c.address for c in rolled}
    return all(agg.address in rolled_addresses for agg in aggregates)


def _plan_complete_where_source(request: SourceRequest) -> StrategyNode | None:
    """Scan a `partial ... complete where <c>` datasource when the query's WHERE
    implies `<c>`.

    A partial datasource pre-filtered to `complete where customer_revenue > 100`
    is *complete* for any query whose conditions imply that predicate: every row
    it would otherwise be missing is excluded by the filter anyway. Pinning it
    lets `create_datasource_node` clear the partial flag (`partial_is_full`) and
    treat the predicate as already applied, instead of the planner picking a
    generic summary and then trying to render a HAVING it can't (the requested
    aggregate and the filter's aggregate are canonically equal but differently
    named, so the filter column isn't projected: INVALID_REFERENCE).

    Requires ONE partial datasource whose `non_partial_for` is implied by the
    conditions, that binds every requested output at the requested grain, and
    that carries each filter column (so any extra predicate beyond
    `non_partial_for` is still applied on the scan)."""
    conditions = request.conditions
    if conditions is None:
        return None
    outputs = request.outputs
    environment = request.environment
    target_canonicals = _grain_canonicals(
        BuildGrain.from_concepts(outputs, environment=environment), environment
    )
    output_canonicals = {c.canonical_address for c in outputs}
    condition_canonicals = _condition_canonicals(conditions)
    matches: list[BuildDatasource] = []
    for ds in request.graph.scope.datasources:
        if ds.non_partial_for is None:
            continue
        # Only datasources exposed as a standalone scan in this graph are
        # addressable here. A union *member* lives in the environment but the
        # graph only carries the union node, so scanning it directly would
        # KeyError; leave it to the union planner.
        if datasource_to_node(ds) not in request.graph.datasources:
            continue
        if not condition_implies(
            conditions.conditional, ds.non_partial_for.conditional
        ):
            continue
        ds_canonicals = {c.canonical_address for c in ds.output_concepts}
        if not output_canonicals.issubset(ds_canonicals):
            continue
        # The scan must still apply any residual predicate beyond
        # `non_partial_for`, so its columns must be present, UNLESS
        # `non_partial_for` also implies the query condition (the two are
        # equivalent). Then the datasource is pre-filtered to exactly the
        # requested rows, there is no residual WHERE, and the filter columns
        # need not be bound.
        residual_free = condition_implies(
            ds.non_partial_for.conditional, conditions.conditional
        )
        if not residual_free and not condition_canonicals.issubset(ds_canonicals):
            continue
        if _grain_canonicals(ds.grain, environment) != target_canonicals:
            continue
        matches.append(ds)
    if not matches:
        return None
    matches.sort(key=lambda ds: (dominators(ds, matches), ds.name))
    return _scan(request, datasource_to_node(matches[0]), outputs, conditions)
