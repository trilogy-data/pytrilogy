"""Materialized roots a stored rollup answers: the coarse, total, nested and
finer-filter rollups."""

from collections.abc import Collection, Sequence
from collections.abc import Set as AbstractSet

from trilogy.core.enums import Derivation, Granularity, Purpose
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    get_concept_row_arguments,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_utility import is_scalar_condition
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    strict_fd_closure,
    strict_fd_determines_all,
)
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFilterItem
from trilogy.core.processing.aggregate_rollup import (
    _concepts_reachable,
    _datasource_has_matching_rollup_aggregate,
    _is_rollable_aggregate,
    at_own_grain,
    coarse_gate,
    filter_finer_row_args,
    filtered_at_own_grain,
    holds_every_kept_row,
    joinable_property,
    keyed_aggregate,
    source_rollup_concepts,
    sourced_arguments,
    total_gate_beside_rows,
)
from trilogy.core.processing.relation_rollup import (
    relation_rollup_concepts,
    relation_targets,
)
from trilogy.core.processing.utility import walk_lineage
from trilogy.core.processing.v4_helper.materialized_scan import (
    _exactly_materialized,
    _keyed_grain,
    _RootDemand,
)


def _with_rollups(
    demand: _RootDemand,
    out: set[str],
    rolled_roots: set[str],
    rollup_sources: list[BuildDatasource],
    condition_args: list[BuildConcept],
) -> frozenset[str]:
    """The roots with the rolled ones, the unnests that ride their rows and
    the expressions their summary tables bind."""
    mandatory_list, environment = demand.mandatory_list, demand.environment
    return frozenset(
        out
        | rolled_roots
        | _related_unnest_roots(
            mandatory_list,
            rolled_roots,
            demand.target_grain,
            demand.where,
            environment,
            demand.datasources,
        )
        | _summary_bound_expressions(
            mandatory_list
            + condition_args
            + _rolled_grain_columns(rolled_roots, environment),
            rollup_sources,
        )
    )


def _total_rolls_up(
    concept: BuildConcept,
    condition_only: bool,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    unions: Sequence[BuildUnionDatasource],
) -> bool:
    """A total (`min(x) by *`) over every row is rolled up from a summary
    whatever the rest of the select reads: its one row is its own group,
    joined on nothing. A WHERE's total is over every row when each atom
    reading it reads only one-row values (FINAL cross-joins those atoms)."""
    if concept.granularity != Granularity.SINGLE_ROW:
        return False
    if condition_only:
        assert where is not None
        if not all(
            arg.granularity == Granularity.SINGLE_ROW
            for atom in decompose_condition(where.conditional)
            if concept.address in {c.address for c in get_concept_row_arguments(atom)}
            for arg in get_concept_row_arguments(atom)
        ):
            return False
    elif where is not None:
        return False
    return _is_rollable_aggregate(concept) and bool(
        _rollup_sources(
            concept, [concept], concept.grain, None, environment, datasources, unions
        )
    )


def _coarse_rolls_up(
    concept: BuildConcept,
    condition_only: bool,
    mandatory_list: list[BuildConcept],
    target_grain: BuildGrain,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    unions: Sequence[BuildUnionDatasource],
) -> bool:
    """An aggregate `by` keys strictly coarser than the select's rows is
    re-aggregated from a summary at its own grain and joined back on it
    (`Rollup.coarse_resum_joined_on_its_grain`), not computed off the rows. Not
    under a WHERE, which filters the rows it reads, nor beside a select value
    that reads it or an aggregate at the select's rows, which groups by it, so
    it must ride the rows. A WHERE of columns the aggregate's own keys
    determine keeps or drops whole groups, so the unfiltered re-sum is the
    filtered one (`Rollup.group_filter_commutes_with_resum`)."""
    if condition_only or not _is_rollable_aggregate(concept):
        return False
    if where is not None and not _filters_whole_groups(where, concept, environment):
        return False
    if not isinstance(concept.lineage, BuildAggregateWrapper) or not concept.lineage.by:
        return False
    target = set(target_grain.components)
    if not coarser_than_rows(concept, target, environment):
        return False
    if any(
        _reads_beside(other, concept, target, environment) for other in mandatory_list
    ):
        return False
    keys = [environment.concepts.get(c.address) or c for c in concept.lineage.by]
    return bool(
        _rollup_sources(
            concept,
            [concept, *keys],
            concept.grain,
            where,
            environment,
            datasources,
            unions,
        )
    )


def _filters_whole_groups(
    where: BuildWhereClause, concept: BuildConcept, environment: BuildEnvironment
) -> bool:
    """Every value the WHERE reads is a column, or a scalar of columns, that
    `concept`'s grain determines."""
    grain = concept.grain.components if concept.grain else set()
    lineage = walk_lineage(get_concept_row_arguments(where.conditional))
    return (
        bool(grain)
        and all(
            c.derivation in (Derivation.ROOT, Derivation.BASIC, Derivation.CONSTANT)
            for c in lineage
        )
        and strict_fd_determines_all(
            environment,
            grain,
            [c.address for c in lineage if c.derivation == Derivation.ROOT],
        )
    )


def coarser_than_rows(
    concept: BuildConcept, target: set[str], environment: BuildEnvironment
) -> bool:
    """An aggregate grouped by a strict subset of the select's row keys, or by
    properties keyed on exactly the rows' own keys (`by tree_form` beside
    `species`), that does not determine the rows. Beside `city, species` the
    property pairs the rows on `species` alone, and a sibling grouped by it
    leaves the summary's pairs keyless. A grain further off the rows' keys (`by
    tree_form` beside `tree_id`, `species` included) has no row to join back
    on, and one mixing a row key in (`by city, tree_form` beside `city,
    species`) pairs the rows on the property alone where no other side holds
    them."""
    grain = set(concept.grain.components) if concept.grain else set()
    if (
        concept.derivation != Derivation.AGGREGATE
        or not grain
        or target <= set(strict_fd_closure(environment, grain))
    ):
        return False
    if grain < target:
        return True
    own = {
        key
        for key in target
        if key not in strict_fd_closure(environment, target - {key})
    }
    return all(_property_of(address, own, environment) for address in grain)


def _property_of(address: str, keys: set[str], environment: BuildEnvironment) -> bool:
    concept = environment.concepts.get(address)
    return (
        concept is not None
        and concept.purpose == Purpose.PROPERTY
        and concept.derivation == Derivation.ROOT
        and bool(concept.keys)
        and set(concept.keys or ()) == keys
    )


def _reads_beside(
    other: BuildConcept,
    concept: BuildConcept,
    target: set[str],
    environment: BuildEnvironment,
) -> bool:
    """`other` reads `concept`, or is an aggregate at the select's rows, which
    a plan groups by every value the select holds, `concept` included."""
    if other.address == concept.address or other.lineage is None:
        return False
    if other.derivation == Derivation.AGGREGATE and not coarser_than_rows(
        other, target, environment
    ):
        return True
    return any(
        c.address == concept.address
        for c in walk_lineage([other], descend=lambda c: c.address != concept.address)
    )


def _stored_coarser_roots(
    candidates: list[BuildConcept],
    target_grain: BuildGrain,
    roots: set[str],
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> set[str]:
    """Values a table stores at their own grain, which the query's rows
    determine (`slope` by `g` beside `id`, or inside `count(id ? resid < 1)`):
    joined from that table on its grain, not recomputed from the finer rows
    and joined back on the same keys."""
    reachable = strict_fd_closure(environment, target_grain.components)
    found: set[str] = set()
    seen: set[str] = set()
    stack = list(candidates)
    while stack:
        popped = stack.pop()
        concept = environment.concepts.get(popped.address) or popped
        if concept.address in seen or concept.address in roots:
            continue
        seen.add(concept.address)
        if _stored_at_own_grain(concept, reachable, where, environment, datasources):
            found.add(concept.address)
        elif concept.lineage is not None:
            stack.extend(concept.lineage.concept_arguments)
    return found


def _stored_at_own_grain(
    concept: BuildConcept,
    reachable: Collection[str],
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> bool:
    grain = concept.grain.components if concept.grain else set()
    return (
        concept.derivation in (Derivation.AGGREGATE, Derivation.BASIC)
        and bool(grain)
        and _recomputes_aggregate(concept, environment)
        and all(key in reachable for key in grain)
        and _exactly_materialized(
            concept, concept.grain, where, environment, datasources, ()
        )
    )


def _recomputes_aggregate(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """Re-deriving `concept` aggregates rows no table stores the result of;
    a row expression over stored inputs is re-derived from them instead."""
    stored = environment.materialized_canonical_concepts
    return concept.derivation == Derivation.AGGREGATE or any(
        c.derivation == Derivation.AGGREGATE and c.canonical_address not in stored
        for c in walk_lineage(
            [concept],
            descend=lambda c: c is concept or c.canonical_address not in stored,
            resolve=lambda c: environment.concepts.get(c.address) or c,
        )
    )


def _related_unnest_roots(
    mandatory_list: list[BuildConcept],
    rolled_roots: set[str],
    target_grain: BuildGrain,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> set[str]:
    """An unnested element the summary's key relates to, when every demanded
    aggregate rolls through that relation: read beside the rolled aggregates
    (`relation_rollup_concepts`), not expanded over their rows."""
    aggregates = {c.address for c in mandatory_list if c.is_aggregate}
    if not aggregates or not aggregates <= rolled_roots:
        return set()
    for ds in datasources:
        rolled = relation_rollup_concepts(
            ds, mandatory_list, environment, datasources, target_grain, where
        )
        if aggregates <= {c.address for c in rolled}:
            return {
                address
                for address in relation_targets(ds, target_grain, environment)
                if environment.concepts[address].derivation == Derivation.UNNEST
            }
    return set()


def _rolled_grain_columns(
    rolled_roots: set[str], environment: BuildEnvironment
) -> list[BuildConcept]:
    """The columns a rolled aggregate groups by (`plant_year` of `count(x) by
    species, plant_year`): read from its summary, not rebuilt from the facts
    and joined back onto it."""
    return [
        environment.concepts.get(c.address) or c
        for address in sorted(rolled_roots)
        if isinstance(
            (lineage := environment.concepts[address].lineage), BuildAggregateWrapper
        )
        for c in lineage.by
    ]


def _summary_bound_expressions(
    mandatory_list: list[BuildConcept],
    rollup_sources: list[BuildDatasource],
) -> set[str]:
    """Scalar demands a rollup's summary stores (`year(plant_date)` in its
    grain) are read from it beside the rolled aggregate; rebuilt from the fact
    rows they would join those rows back onto the summary and fan it out. A
    stored column answers its value under any spelling (`plant_date.year`,
    `year(plant_date) as y`), and a scalar over one (`plant_year::int`, a
    rename) reads it from the summary. So does a WHERE over one: a function of
    the summary's grain filters its rows before the re-sum."""
    bound = {c.canonical_address for ds in rollup_sources for c in ds.output_concepts}
    return {
        concept.address
        for concept in walk_lineage(
            mandatory_list,
            descend=lambda c: c.derivation == Derivation.BASIC
            and c.canonical_address not in bound,
        )
        if concept.derivation == Derivation.BASIC and concept.canonical_address in bound
    }


def _rollup_sources(
    concept: BuildConcept,
    requested: list[BuildConcept],
    target_grain: BuildGrain,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    unions: Sequence[BuildUnionDatasource] = (),
) -> list[BuildDatasource]:
    """The finer summaries `concept` re-aggregates from at `target_grain`. A
    stacked family serves it when every arm rolls it up: the arms hold
    disjoint rows (`Stack.stacked_summary_sum_exact`), so its arms are the
    summaries read."""
    out: list[BuildDatasource] = []
    sources: list[BuildDatasource | BuildUnionDatasource] = [*datasources, *unions]
    gated = _coarse_gate_beside_row_columns(where, target_grain)
    total = total_gate_beside_rows(where)
    for source in sources:
        # shapes the joined plan declines: the search that takes over reads a
        # keyed gate, or a total under an OR, off the summary at the target's
        # grain
        if isinstance(source, BuildDatasource) and (
            total
            or (gated and _coarse_gate(where, source, environment))
            or _unsourced_beside_dimension_gate(where, source, environment)
            or _dimension_gate_beside_another_grain(
                where, source, requested, environment
            )
            or _unsourced_beside_rolled_gate(
                where, source, concept, target_grain, environment
            )
        ):
            continue
        if not holds_every_kept_row(source, where):
            continue
        if isinstance(source, BuildDatasource) and not (
            _datasource_has_matching_rollup_aggregate(
                source, concept, environment.concepts
            )
        ):
            continue
        rolled = source_rollup_concepts(
            datasource=source,
            requested_concepts=requested,
            concepts_by_address=environment.concepts,
            datasources=datasources,
            target_grain=target_grain,
            conditions=where,
            joined=True,
        )
        if isinstance(source, BuildDatasource):
            rolled = rolled + relation_rollup_concepts(
                source, requested, environment, datasources, target_grain, where
            )
        if any(r.address == concept.address for r in rolled):
            out.extend(
                source.children
                if isinstance(source, BuildUnionDatasource)
                else [source]
            )
    return out


def _coarse_gate(
    where: BuildWhereClause | None,
    source: BuildDatasource,
    environment: BuildEnvironment,
) -> bool:
    """The WHERE reads an aggregate coarser than `source`'s grain (`sum(x) by
    city` beside `(city, species)`): its value is a re-sum the joined plan
    computes in its own group."""
    return where is not None and any(
        coarse_gate(c, source, environment.concepts) for c in where.row_arguments
    )


def _unsourced_beside_dimension_gate(
    where: BuildWhereClause | None,
    source: BuildDatasource,
    environment: BuildEnvironment,
) -> bool:
    """A gate grouped by a dimension's column (`sum(x) by city, tree_form`)
    beside one at the summary's grain it does not store (`avg(x) by city,
    species`): the joined plan cannot source the latter, and the search that
    takes over joins the former onto the latter's keys alone
    (`Rollup.gate_joined_on_part_of_its_grain_misfilters`)."""
    if where is None:
        return False
    gates = [c for c in where.row_arguments if c.is_aggregate]
    grain = set(source.grain.components)
    dimension = {
        c.address
        for c in gates
        if keyed_aggregate(c, source, environment.concepts)
        and not set(c.grain.components) <= grain
    }
    return bool(dimension) and any(
        not (
            _is_rollable_aggregate(c)
            and _datasource_has_matching_rollup_aggregate(
                source, c, environment.concepts
            )
        )
        and set(c.grain.components) == grain
        for c in gates
    )


def _dimension_gate_beside_another_grain(
    where: BuildWhereClause | None,
    source: BuildDatasource,
    requested: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """A gate grouped by a dimension's column, at a grain the select does not
    hold (`sum(x) by city, tree_form` beside `species`), a gate within the
    summary's grain (`count(id) by city`) and a row column
    (`species = 'Acer'`): the WHERE is read at FINAL over the summary's rows,
    which carry no `tree_form` to join the first gate on
    (`Rollup.gate_joined_on_part_of_its_grain_misfilters`)."""
    if where is None or not any(
        not c.is_aggregate and c.granularity != Granularity.SINGLE_ROW
        for c in where.row_arguments
    ):
        return False
    gates = [c for c in where.row_arguments if c.is_aggregate]
    grain = set(source.grain.components)
    dimension = [
        c
        for c in gates
        if keyed_aggregate(c, source, environment.concepts)
        and not set(c.grain.components) <= grain
        and not set(c.grain.components) <= {r.address for r in requested}
    ]
    return bool(dimension) and any(
        set(other.grain.components) <= grain for other in gates
    )


def _unsourced_beside_rolled_gate(
    where: BuildWhereClause | None,
    source: BuildDatasource,
    concept: BuildConcept,
    target_grain: BuildGrain,
    environment: BuildEnvironment,
) -> bool:
    """A gate the summary does not store (`count_distinct(tag) by city`)
    beside a spelling of the target itself as a gate (`min(height) by species`
    beside `species, min(height)`, off `(city, species)`): the joined plan
    cannot source the former, and the search that takes over reads the latter
    off the summary's rows as the target's own column."""
    if where is None:
        return False
    gates = [c for c in where.row_arguments if c.is_aggregate]
    if all(
        _is_rollable_aggregate(c)
        and _datasource_has_matching_rollup_aggregate(source, c, environment.concepts)
        for c in gates
    ):
        return False
    return any(
        c.rollup_signature is not None
        and c.rollup_signature == concept.rollup_signature
        and set(c.grain.components) == set(target_grain.components)
        and set(c.grain.components) < set(source.grain.components)
        for c in gates
    )


def _coarse_gate_beside_row_columns(
    where: BuildWhereClause | None, target_grain: BuildGrain
) -> bool:
    """A row column beside the gate that the target does not group by
    (`species != 'Tilia'` at `tree_form`) widens the pinned request past the
    target, and the search that takes over re-aggregates the gate at it."""
    return where is not None and any(
        not c.is_aggregate
        and c.granularity != Granularity.SINGLE_ROW
        and c.address not in target_grain.components
        for c in where.row_arguments
    )


def _nested_rollup_roots(
    mandatory_list: list[BuildConcept],
    roots: set[str],
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    unions: Sequence[BuildUnionDatasource] = (),
) -> tuple[set[str], dict[str, list[BuildDatasource]], set[str]]:
    """rollable aggregates inside a demand (`count(x) by k` under a window,
    `sum(x) * 2`) that a summary stores at their own grain, under the same
    WHERE, and those a finer summary rolls up to it (with its sources). Last,
    those read beside columns their grain determines, not on their own rows."""
    mandatory = {c.address for c in mandatory_list}
    exact: set[str] = set()
    out: dict[str, list[BuildDatasource]] = {}
    beside: set[str] = set()
    # read only for an aggregate some summary stores: a walk of the whole
    # demand, with a grain per set of columns a concept is read beside
    rows: dict[str, list[BuildGrain]] | None = None
    finer = _filtered_at_finer_rows(mandatory_list, environment)
    for concept in walk_lineage(
        mandatory_list,
        descend=lambda c: c.address not in roots,
        resolve=lambda c: environment.concepts.get(c.address) or c,
        partials=environment.partial_sources,
    ):
        if (
            concept.address in mandatory
            or concept.address in finer
            or concept.derivation != Derivation.AGGREGATE
            or not _is_rollable_aggregate(concept)
        ):
            continue
        stored = _exactly_materialized(
            concept, concept.grain, where, environment, datasources, unions
        )
        sources = (
            []
            if stored
            else _rollup_sources(
                concept,
                [concept],
                concept.grain,
                where,
                environment,
                datasources,
                unions,
            )
        )
        if not stored and not sources:
            continue
        if rows is None:
            rows = _nested_row_grains(mandatory_list, roots, environment)
        if not all(
            _one_row_per_group(concept, grain, environment)
            for grain in rows[concept.address]
        ):
            continue
        if not all(
            at_own_grain(concept, grain, environment.concepts)
            for grain in rows[concept.address]
        ):
            beside.add(concept.address)
        if stored:
            exact.add(concept.address)
        else:
            out[concept.address] = sources
    return exact, out, beside


def own_grain_filtered(
    concepts: list[BuildConcept], sources: Sequence[BuildDatasource]
) -> list[BuildConcept]:
    """The `agg(x ? c)` among `concepts` at the grain of a summary in `sources`."""
    return [
        c for c in concepts if any(filtered_at_own_grain(ds, [c]) for ds in sources)
    ]


def summaries_of(
    concepts: list[BuildConcept], datasources: Sequence[BuildDatasource]
) -> list[BuildDatasource]:
    """The tables storing one of `concepts` or a partial of it."""
    return [
        ds
        for ds in datasources
        if any(
            ds.aggregate_column_for(c) is not None
            or ds.filtered_column_for(c) is not None
            for c in concepts
        )
    ]


def rest_rides_summary(
    demands: list[BuildConcept],
    gates: list[BuildConcept],
    roots: AbstractSet[str],
    sources: Sequence[BuildDatasource],
    environment: BuildEnvironment,
) -> bool:
    """Every demand reads only roots and columns of a summary's scan, and
    every WHERE gate is one of those or re-aggregates a summary's partials: a
    summary read elected beside a demand that still scans the finer rows is
    one more join onto them, not one scan fewer."""
    rolled = {
        c.address
        for c in gates
        if _is_rollable_aggregate(c)
        and any(_datasource_has_matching_rollup_aggregate(ds, c) for ds in sources)
    }
    held = roots | rolled

    def rides(c: BuildConcept) -> bool:
        return c.address in held or any(_rides_summary_scan([c], ds) for ds in sources)

    reached = walk_lineage(
        demands + gates,
        descend=lambda c: not rides(c),
        resolve=lambda c: environment.concepts.get(c.address) or c,
        partials=environment.partial_sources,
    )
    return all(rides(c) for c in reached if c.lineage is None)


def _one_row_per_group(
    concept: BuildConcept, rows: BuildGrain, environment: BuildEnvironment
) -> bool:
    """Rows at `rows` hold each group of `concept` once: its own grain, or its
    grain beside columns that grain determines (`sum(x) by species` beside
    `tree_form`)."""
    if at_own_grain(concept, rows, environment.concepts):
        return True
    grain = set(concept.grain.components)
    return bool(grain) and grain <= set(rows.components) <= set(
        strict_fd_closure(environment, grain)
    )


def _filtered_at_finer_rows(
    mandatory_list: list[BuildConcept], environment: BuildEnvironment
) -> set[str]:
    """Aggregates a filter's condition reads at keys its content does not hold
    (`city ? count(x) by city, species > 1`): each row of the condition is a
    `(city, species)` group, and a scan of the content's keys beside the
    stored value would re-sum it to the city."""
    out: set[str] = set()
    for concept in walk_lineage(
        mandatory_list,
        resolve=lambda c: environment.concepts.get(c.address) or c,
        partials=environment.partial_sources,
    ):
        lineage = concept.lineage
        if not isinstance(lineage, BuildFilterItem):
            continue
        held = strict_fd_closure(
            environment, {c.address for c in lineage.content_concept_arguments}
        )
        out |= {
            arg.address
            for arg in lineage.where.row_arguments
            if arg.derivation == Derivation.AGGREGATE
            and not set(arg.grain.components) <= held
        }
    return out


def _nested_row_grains(
    mandatory_list: list[BuildConcept],
    roots: set[str],
    environment: BuildEnvironment,
) -> dict[str, list[BuildGrain]]:
    """Each concept under the demand -> the grains of the rows it is read
    beside. An aggregate's arguments are read on their own rows; any other
    derivation (a window, an expression) reads its arguments on the rows it is
    evaluated at, so a coarser aggregate under it shares a finer scan."""
    out: dict[str, list[BuildGrain]] = {}
    seen: set[tuple[str, frozenset[str]]] = set()
    visited: set[tuple[str, frozenset[str]]] = set()
    grains: dict[frozenset[str], BuildGrain] = {}
    top = {c.address: c for c in mandatory_list}
    stack = [(concept, top) for concept in mandatory_list]
    while stack:
        concept, beside = stack.pop()
        beside_key = frozenset(beside)
        if (concept.address, beside_key) in visited:
            continue
        visited.add((concept.address, beside_key))
        grain = grains.get(beside_key)
        if grain is None:
            grain = _keyed_grain(
                BuildGrain.from_concepts(beside.values()), environment, windows=True
            )
            grains[beside_key] = grain
        key = (concept.address, frozenset(grain.components))
        if key in seen:
            continue
        seen.add(key)
        out.setdefault(concept.address, []).append(grain)
        if concept.lineage is None or concept.address in roots:
            continue
        # read as `_nested_rollup_roots` walks: what the plan reads
        args = {
            c.address: environment.concepts.get(c.address) or c
            for c in sourced_arguments(concept, environment.partial_sources)
        }
        below = args if concept.derivation == Derivation.AGGREGATE else beside | args
        stack.extend((arg, below) for arg in args.values())
    return out


def _finer_filter_reaches_rollup(
    mandatory_list: list[BuildConcept],
    rolled_roots: set[str],
    rollup_sources: list[BuildDatasource],
    target_grain: BuildGrain,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> bool:
    """A filter finer than the target grain is only applied to a rolled-up root
    when the root shares one scan with the filter columns
    (`_plan_finer_filter_rollup`). The other demands ride that scan, so each
    must be a function of the summary's rows: an aggregate the summary does not
    carry, or a column below its grain, needs the fact rows instead."""
    if not filter_finer_row_args(where, target_grain, environment.concepts):
        return True
    demands = [c for c in mandatory_list if c.address not in rolled_roots]
    assert where is not None
    # an atom over a stored aggregate filters only the pinned scan's own rows,
    # so every other demand must be a column of that scan, or a dimension's
    # column keyed on its grain (`_plan_joined_filter_rollup` joins it on)
    if not is_scalar_condition(where.conditional):
        return any(_rides_summary_scan(demands, ds) for ds in rollup_sources)
    reached = walk_lineage(
        [c for c in mandatory_list if c.address not in rolled_roots],
        descend=lambda c: c.address not in rolled_roots,
        resolve=lambda c: environment.concepts.get(c.address) or c,
        partials=environment.partial_sources,
    )
    leaves = [c for c in reached if c.lineage is None]
    if BuildGrain.from_concepts([*mandatory_list, *leaves]) in (
        target_grain,
        _keyed_grain(target_grain, environment, windows=True),
    ):
        return True
    if any(
        c.derivation == Derivation.AGGREGATE
        and c.address not in rolled_roots
        and not _aggregates_rolled_groups(c, rolled_roots, rollup_sources, environment)
        for c in reached
    ):
        return False
    return any(
        _concepts_reachable(
            ds,
            _summary_leaves(demands, rolled_roots, ds, environment),
            environment.concepts,
        )
        for ds in rollup_sources
    )


def _rides_summary_scan(demands: list[BuildConcept], ds: BuildDatasource) -> bool:
    bound = {c.canonical_address for c in ds.output_concepts}
    return all(
        c.canonical_address in bound or joinable_property(c, ds) for c in demands
    )


def _aggregates_rolled_groups(
    concept: BuildConcept,
    rolled_roots: set[str],
    rollup_sources: list[BuildDatasource],
    environment: BuildEnvironment,
) -> bool:
    """An aggregate over the rolled groups (`count(species ? count(tree_id)
    by species > 0)`) reads one row per group, so it rides the pinned scan,
    as does a re-aggregate of a rolled partial (`count(tree_id) by *` beside
    the per-species count). One over the summary's raw rows would count each
    group once per row it rolls up, and one the summary stores a partial of
    must be rolled itself."""
    if concept.address not in environment.partial_sources and any(
        _datasource_has_matching_rollup_aggregate(ds, concept) for ds in rollup_sources
    ):
        return False
    return any(
        c.address in rolled_roots
        for c in walk_lineage(
            [concept],
            resolve=lambda c: environment.concepts.get(c.address) or c,
            partials=environment.partial_sources,
        )
    )


def _summary_leaves(
    demands: list[BuildConcept],
    rolled_roots: set[str],
    datasource: BuildDatasource,
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The columns `datasource` must supply for `demands`: a derived concept the
    summary binds (`year(plant_date)` stored at its grain) is read, not rebuilt
    from its finer inputs."""
    bound = {c.canonical_address for c in datasource.output_concepts}
    reached = walk_lineage(
        demands,
        descend=lambda c: c.address not in rolled_roots
        and c.canonical_address not in bound,
        resolve=lambda c: environment.concepts.get(c.address) or c,
        partials=environment.partial_sources,
    )
    return [c for c in reached if c.lineage is None or c.canonical_address in bound]
