from dataclasses import dataclass

from trilogy.core.enums import Granularity
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_utility import combine_condition_atoms
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines,
)
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.processing.grain_utility import rows_unique_at_outputs
from trilogy.core.processing.nodes import FilterNode, StrategyNode
from trilogy.core.processing.v4_helper.keyspace_entities import entity_keys
from trilogy.core.processing.v4_helper.projection import filter_row_predicate

from .common import parent_outputs_needed


def _rows_unique_at_set(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> bool:
    """Whether the parents' rows are already one per set value. A filter
    emits its content column, so uniqueness is judged on that."""
    joined = BuildGrain(
        components=set().union(
            *(parent.resolve().grain.components for parent in parents)
        )
    )
    nullable = [c for parent in parents for c in parent.nullable_concepts]
    emitted = [
        (
            o.lineage.content
            if isinstance(o.lineage, BuildFilterItem)
            and isinstance(o.lineage.content, BuildConcept)
            else o
        )
        for o in outputs
    ]
    return rows_unique_at_outputs(joined, emitted, nullable, environment)


def _reads_one_row(lineages: list[BuildFilterItem]) -> bool:
    """Every value the filters read is one row already: a total gated by a
    total is a scalar of that row, with no rows to collapse
    (`Filters.total_gated_by_total_is_scalar`)."""
    return all(
        arg.granularity == Granularity.SINGLE_ROW
        for lineage in lineages
        for arg in (*lineage.where.row_arguments, *lineage.content_concept_arguments)
    )


def _pass_through(
    outputs: list[BuildConcept], parents: list[StrategyNode], existence_source: bool
) -> list[BuildConcept]:
    """Parent outputs carried past the filter so a consumer can reach back."""
    if existence_source:
        return []
    pass_through: list[BuildConcept] = []
    seen = {c.address for c in outputs}
    for parent in parents:
        for output in parent.output_concepts:
            if output.address not in seen:
                pass_through.append(output)
                seen.add(output.address)
    return pass_through


@dataclass(frozen=True)
class _Collapse:
    """The grain a filter groups to and what it emits there."""

    grain: BuildGrain
    outputs: list[BuildConcept]


def _scalar_collapse(
    outputs: list[BuildConcept], pass_through: list[BuildConcept]
) -> _Collapse:
    # one value gated on whether any in-scope row passes: a one-row group
    return _Collapse(
        BuildGrain(),
        list(outputs)
        + [o for o in pass_through if o.granularity == Granularity.SINGLE_ROW],
    )


def _entity_grain(
    outputs: list[BuildConcept], environment: BuildEnvironment, g: ReferenceGraph
) -> set[str]:
    # projected or not, a property stands for its keys: `select name,
    # late_name` is at customer grain
    return set().union(
        *(entity_keys(o.address, environment, g.scope) or {o.address} for o in outputs)
    )


def _reads_finer(
    filter_lineages: list[BuildFilterItem],
    entity_grain: set[str],
    environment: BuildEnvironment,
) -> bool:
    return any(
        not build_fd_determines(environment, entity_grain, r.address)
        for lineage in filter_lineages
        for r in lineage.where.row_arguments
        # a total is one value on every row: any key decides it
        if r.granularity != Granularity.SINGLE_ROW
    )


def _entity_collapse(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    pass_through: list[BuildConcept],
    filter_lineages: list[BuildFilterItem],
    environment: BuildEnvironment,
    grain_keys: frozenset[str],
    g: ReferenceGraph,
) -> _Collapse | None:
    entity_grain = _entity_grain(outputs, environment, g)
    collapsible = all(
        bool(o.keys) and set(o.keys or ()) <= entity_grain
        for o in outputs
        if isinstance(o.lineage, BuildFilterItem)
    )
    if not (collapsible and _reads_finer(filter_lineages, entity_grain, environment)):
        return None
    # the rows keep the group's other keys their parents hold: paired
    # on one, a row collapsed past it meets every value of it
    # (`Filters.collapse_drops_paired_key`)
    entity_grain |= grain_keys & {c.address for p in parents for c in p.output_concepts}
    return _Collapse(
        BuildGrain(components=entity_grain),
        list(outputs)
        + [
            o
            for o in pass_through
            if o.address in entity_grain
            or (o.grain is not None and set(o.grain.components) <= entity_grain)
        ],
    )


def _collapse(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    pass_through: list[BuildConcept],
    filter_lineages: list[BuildFilterItem],
    environment: BuildEnvironment,
    grain_keys: frozenset[str],
    g: ReferenceGraph,
) -> _Collapse | None:
    """The group a keyed filter with no row predicate collapses to, if any."""
    if all(
        o.granularity == Granularity.SINGLE_ROW for o in outputs
    ) and not _reads_one_row(filter_lineages):
        return _scalar_collapse(outputs, pass_through)
    return _entity_collapse(
        outputs, parents, pass_through, filter_lineages, environment, grain_keys, g
    )


def _set_grain(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> BuildGrain | None:
    # a semijoin RHS is a set: emit it at the set's own grain, not the
    # scan's (`week_seq ? date in (...)` reads a date-grain scan)
    if _rows_unique_at_set(outputs, parents, environment):
        return None
    return BuildGrain(components={o.address for o in outputs})


def gen_filter(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    conditions: BuildWhereClause | None = None,
    preexisting_conditions: BuildWhereClause | None = None,
    intrinsic_filter_pushdown: bool = True,
    existence_source: bool = False,
    collapse_to_grain: bool = True,
    set_filter_pushdown: bool = False,
    grain_keys: frozenset[str] = frozenset(),
    *,
    g: ReferenceGraph,
) -> StrategyNode | None:
    """Project filter concepts over already-built parents.

    A filter concept (`X ? COND`) is a VALUE: `X` where COND holds, NULL
    elsewhere, rendered as a per-row CASE that narrows no sibling's rows. The
    predicate moves into this node's WHERE only when the caller says the rows
    may narrow (`intrinsic_filter_pushdown`: the statement shows nothing but
    this predicate's filter values) or for a semijoin RHS (`existence_source`,
    where a CASE's NULL member would make `not in` match nothing). A predicate
    reading a set moves only for the statement's own values
    (`set_filter_pushdown`).

    Parent outputs pass through so a consumer can reach back through the
    filter. A keyed filter whose predicate reads finer than its outputs'
    entity grain groups to that grain (the group MAX-collapses it,
    `CTE.filter_collapses_to_grain`), else the
    CASE fans a property into {content, NULL} per input row; not under an
    aggregate consumer (`collapse_to_grain`), which counts the per-row CASE.
    The group's own keys its parents hold (`grain_keys`) survive the collapse.
    """
    pass_through = _pass_through(outputs, parents, existence_source)
    full_outputs = list(outputs) + pass_through
    filter_lineages = [
        o.lineage for o in outputs if isinstance(o.lineage, BuildFilterItem)
    ]
    intrinsic = filter_row_predicate(
        outputs,
        {c.address for p in parents for c in p.output_concepts},
        intrinsic_filter_pushdown or existence_source,
        sets=set_filter_pushdown,
    )
    collapse = (
        _collapse(
            outputs, parents, pass_through, filter_lineages, environment, grain_keys, g
        )
        if filter_lineages and intrinsic is None and collapse_to_grain
        else None
    )
    grain = collapse.grain if collapse else None
    if collapse:
        full_outputs = collapse.outputs
    elif existence_source:
        grain = _set_grain(outputs, parents, environment)

    combined = combine_condition_atoms(
        [c for c in (conditions.conditional if conditions else None, intrinsic) if c]
    )
    combined_clause = BuildWhereClause(conditional=combined) if combined else None
    return FilterNode(
        input_concepts=parent_outputs_needed(full_outputs, parents, combined_clause),
        output_concepts=full_outputs,
        environment=environment,
        parents=parents,
        conditions=combined,
        force_group=grain is not None,
        grain=grain,
        preexisting_conditions=(
            preexisting_conditions.conditional if preexisting_conditions else None
        ),
    )
