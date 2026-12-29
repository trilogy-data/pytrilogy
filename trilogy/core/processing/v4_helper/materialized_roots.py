"""The materialized-root pre-pass: the roots a query reads from stored columns
instead of planning their lineage."""

from collections.abc import Iterable, Sequence

from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    get_concept_row_arguments,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_utility import combine_where_clauses, where_of
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import build_fd_closure
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.processing.aggregate_rollup import (
    _is_rollable_aggregate,
    at_own_grain,
)
from trilogy.core.processing.v4_helper.concept_graph_grains import derived_key
from trilogy.core.processing.v4_helper.concept_graph_walk import upstream_concepts
from trilogy.core.processing.v4_helper.materialized_rollups import (
    _coarse_rolls_up,
    _finer_filter_reaches_rollup,
    _nested_rollup_roots,
    _rollup_sources,
    _stored_coarser_roots,
    _total_rolls_up,
    _with_rollups,
    own_grain_filtered,
    rest_rides_summary,
    summaries_of,
)
from trilogy.core.processing.v4_helper.materialized_scan import (
    _conditions_cannot_move,
    _datasource_materializes,
    _exactly_materialized,
    _keyed_grain,
    _lineage_closure,
    _lineage_derivations,
    _RootDemand,
    only_stored,
)
from trilogy.core.processing.v4_helper.projection import lineage_existence_parts

# Derivations a stored column reproduces row for row. The rest (FILTER/UNNEST/
# ROWSET/RECURSIVE/...) generate or drop rows and stay with their own gates.
_COLUMN_READABLE = frozenset(
    {
        Derivation.ROOT,
        Derivation.CONSTANT,
        Derivation.BASIC,
        Derivation.AGGREGATE,
        Derivation.WINDOW,
    }
)


def _reads(
    concepts: Iterable[BuildConcept],
    concept: BuildConcept,
    environment: BuildEnvironment,
) -> bool:
    return any(
        concept.address in {c.address for c in _lineage_closure(c, environment)}
        for c in concepts
    )


def _moving_conditions(
    concept: BuildConcept,
    shown: list[BuildConcept],
    where: BuildWhereClause,
    environment: BuildEnvironment,
) -> BuildWhereClause | None:
    """The conditions a column that is `concept`'s only source has to survive.
    The WHERE tests the value over every row, the one stored: none, where only
    the WHERE reads it, and where the select shows it too, those that do not
    test it."""
    atoms = decompose_condition(where.conditional)
    moving = [
        atom
        for atom in atoms
        if not _reads(get_concept_row_arguments(atom), concept, environment)
    ]
    tested = len(moving) < len(atoms)
    if tested and not _reads(shown, concept, environment):
        return None
    return where_of(moving)


def _column_reproduces(
    concept: BuildConcept,
    shown: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    where: BuildWhereClause | None,
) -> bool:
    derivations = _lineage_derivations(concept, environment)
    if not derivations <= _COLUMN_READABLE:
        return False
    if not where or not derivations & {Derivation.AGGREGATE, Derivation.WINDOW}:
        return True
    moving = _moving_conditions(concept, shown, where, environment)
    return any(
        _conditions_cannot_move(concept, derivations, ds, moving, environment)
        and _datasource_materializes(
            concept, ds, where if ds.non_partial_for else moving, environment
        )
        for ds in datasources
    )


def _binding_only_roots(
    candidates: list[BuildConcept],
    shown: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    where: BuildWhereClause | None,
) -> set[str]:
    """Bound derived concepts, anywhere in the candidates' lineage, that cannot
    be re-derived: `short_e_name <- coalesce(_short_e_name, short_name)` bound
    as a column beside a `_short_e_name` no table binds. The column is the
    concept's only source, so it reads like any bound property: at every
    grain, and as an input to other derivations.

    No grain gate is needed. A canonical address pins an aggregate's grain, so
    a column match already means the stored value is this query's value; the
    scan's multiplicity is then source planning's concern, as for any root.
    What a column cannot absorb is a condition that moves the value
    (`_moving_conditions`, `_conditions_cannot_move`)."""
    out: set[str] = set()
    seen: set[str] = set()
    stack = list(candidates)
    while stack:
        concept = stack.pop()
        if concept.address in seen or concept.lineage is None:
            continue
        seen.add(concept.address)
        if only_stored(concept, environment) and _column_reproduces(
            concept, shown, environment, datasources, where
        ):
            out.add(concept.address)
            continue
        # A rowset's content is planned by its own search. Elsewhere the walk
        # follows the graph's own edges, so a grain key a consumer reads a
        # stored aggregate on (`sum(n)` over `n <- count(id) by cls`) is
        # judged like a lineage argument.
        if concept.derivation != Derivation.ROWSET:
            stack.extend(
                environment.concepts.get(c.address) or c
                for c in upstream_concepts(concept, environment)
            )
        # a membership's set (`x ? y in big`) is off the row lineage
        stack.extend(
            environment.concepts[address]
            for address in lineage_existence_parts(concept)[0]
            if address in environment.concepts
        )
    return out


def _condition_row_args(
    conditions: list[BuildWhereClause], mandatory_addresses: set[str]
) -> dict[str, BuildConcept]:
    condition_args_by_address: dict[str, BuildConcept] = {}
    for clause in conditions:
        for arg in clause.row_arguments:
            if arg.address not in mandatory_addresses:
                condition_args_by_address.setdefault(arg.address, arg)
    return condition_args_by_address


def _pseudonym_origin_args(
    candidates: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> list[BuildConcept]:
    """An unbound bare KEY whose pseudonym origin recomposes it (`merge
    composite_id_alt into composite_id`, alt <- concat(first, second)) is
    sourced by substituting the origin during the graph walk, so the
    origin's own args are lineage intermediates the walk must be able to
    stop at. Without the mark, an arg that is bound-but-derived (`first <-
    split(composite_id)`, also a physical column) walks its authored lineage
    back into the unbound key and the cluster dead-ends. Direct args only;
    each still passes the materializes + grain gates."""
    ds_bound_addresses = {c.address for ds in datasources for c in ds.output_concepts}
    found: list[BuildConcept] = []
    for concept in candidates:
        if concept.lineage is not None or concept.address in ds_bound_addresses:
            continue
        for pseudonym in (concept.address, *sorted(concept.pseudonyms)):
            origin = environment.alias_origin_lookup.get(pseudonym)
            if origin is None or not isinstance(origin.lineage, BuildFunction):
                continue
            for arg in origin.lineage.concept_arguments:
                if isinstance(arg, BuildConcept):
                    found.append(environment.concepts.get(arg.address) or arg)
    return found


def _existence_args(
    conditions: list[BuildWhereClause], environment: BuildEnvironment
) -> list[BuildConcept]:
    """An existence source (`y in big`) is read as a set, so only a column that
    is its sole source matters; the grain gates are about row counts."""
    return [
        environment.concepts.get(arg.address) or arg
        for clause in conditions
        for group in clause.existence_arguments
        for arg in group
    ]


def _unnest_root(
    demand: _RootDemand, concept: BuildConcept, condition_only: bool
) -> bool:
    # No grain-equality gate: a `persist ... from select key, unnest_val`
    # table declares the coarser key grain but physically holds one row
    # per unnest value, so the scan reproduces them. The merge-onto-key
    # shape is excluded by the partial-column check in the predicate.
    return not condition_only and any(
        _datasource_materializes(concept, ds, demand.where, demand.environment)
        for ds in demand.datasources
    )


def _reads_as_is(
    demand: _RootDemand, concept: BuildConcept, condition_only: bool
) -> bool:
    where, environment = demand.where, demand.environment
    datasources, unions = demand.datasources, demand.unions
    # EXACT: a datasource at the target grain materializes the concept.
    if _exactly_materialized(
        concept, demand.target_grain, where, environment, datasources, unions
    ):
        return True
    # a WHERE's total reads every row, as does any total of an unfiltered
    # select (`Rollup.total_gate_from_summary`)
    return _total_rolls_up(
        concept, condition_only, where, environment, datasources, unions
    ) or _coarse_rolls_up(
        concept,
        condition_only,
        demand.mandatory_list,
        demand.target_grain,
        where,
        environment,
        datasources,
        unions,
    )


def _finer_rollup_sources(
    demand: _RootDemand,
    concept: BuildConcept,
    row_grain: BuildGrain,
    condition_only: bool,
) -> list[BuildDatasource]:
    # A rolled root joins the target-grain scan, so an aggregate at another
    # grain (`count(x) by *` beside per-city rows) plans as its own group.
    if (
        condition_only
        or not (
            concept.derivation == Derivation.AGGREGATE
            and _is_rollable_aggregate(concept)
        )
        or not at_own_grain(concept, row_grain, demand.environment.concepts)
    ):
        return []
    # ROLLUP: a finer-grain table binds the same aggregate expression and it
    # can be rolled up to the target grain. Neither address nor canonical
    # address can gate this: the finer instance is grain-pinned to a
    # different canonical, and an agent-authored alias (`sum(ss.price) as
    # total`) never shares an address with the table's bound column. The gate
    # is therefore the *lineage signature* (operator, sorted canonical arg
    # addresses), which is exactly what the rollup matcher below re-checks.
    #
    # Marking the concept a root lets source-planning pick a table binding
    # it. `get_rollup_concepts` below is passed the filter and only
    # matches a datasource whose grain can express it (`_conditions_supported`):
    # a group-level filter (constant within a target-grain group) matches any
    # coarser/exact table, while a finer filter (`order_date` below a
    # `customer_id` grain) only matches a finer summary that carries the
    # column; `plan_source._plan_finer_filter_rollup` then pins that table,
    # pushes the filter pre-aggregation, and rolls up. A coarser table is
    # never matched under a finer filter, so post-rollup decoupling can't
    # double-count.
    return _rollup_sources(
        concept,
        demand.mandatory_list,
        demand.target_grain,
        demand.where,
        demand.environment,
        demand.datasources,
        demand.unions,
    )


def _candidate_root(
    demand: _RootDemand, concept: BuildConcept, row_grain: BuildGrain
) -> tuple[bool, list[BuildDatasource]]:
    """Whether a table binds `concept` as a root as-is, else the finer tables
    it rolls up from."""
    condition_only = concept.address not in demand.mandatory_addresses
    # Short-circuit only derivations a datasource row fully reproduces: a
    # precomputed AGGREGATE/scalar BASIC, or an UNNEST a table persists
    # directly. The other row-shaping derivations (ROWSET/RECURSIVE/FILTER/
    # WINDOW/...) generate or drop rows a scan wouldn't reproduce; enabling
    # them would each need its own population-vs-conditions validation.
    if concept.derivation == Derivation.UNNEST:
        return _unnest_root(demand, concept, condition_only), []
    if concept.derivation not in (Derivation.AGGREGATE, Derivation.BASIC):
        return False, []
    if _reads_as_is(demand, concept, condition_only):
        return True, []
    return False, _finer_rollup_sources(demand, concept, row_grain, condition_only)


def _candidate_roots(
    demand: _RootDemand, candidates: list[BuildConcept], row_grain: BuildGrain
) -> tuple[list[str], set[str], list[BuildDatasource]]:
    """The candidates read as roots as-is, in order; those rolled up from a
    finer table, and those tables."""
    direct: list[str] = []
    rolled_roots: set[str] = set()
    rollup_sources: list[BuildDatasource] = []
    seen_candidates: set[str] = set()
    for concept in candidates:
        if concept.address in seen_candidates:
            continue
        seen_candidates.add(concept.address)
        root, sources = _candidate_root(demand, concept, row_grain)
        if root:
            direct.append(concept.address)
        if sources:
            rolled_roots.add(concept.address)
            rollup_sources.extend(sources)
    return direct, rolled_roots, rollup_sources


def _derived_key_roots(demand: _RootDemand) -> set[str]:
    return {
        key.address
        for key in _aggregated_derived_keys(demand.mandatory_list, demand.environment)
        if demand.target_grain.components <= key.grain.components
        and _exactly_materialized(
            key,
            key.grain,
            demand.where,
            demand.environment,
            demand.datasources,
            demand.unions,
        )
    }


def materialized_root_addresses(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    datasources: Sequence[BuildDatasource],
    unions: Sequence[BuildUnionDatasource] = (),
) -> frozenset[str]:
    """Demanded derived concepts that a datasource materializes directly: a
    precomputed / pre-aggregated summary table or a persisted derived column.
    Stage 1 treats these as ROOT scans so v4 reads the table instead of
    re-deriving from base.

    Eligibility is one rule (`_datasource_materializes`): a datasource binds the
    concept's canonical expression as a COMPLETE column (or a partial one the
    query's conditions complete) and can express the conditions. EXACT-grain
    AGGREGATE/BASIC additionally require one scan row per target-grain tuple
    (`_scan_rows_at_grain`) so the scan's row multiplicity matches; an UNNEST is
    exempt (a persisted unnest table's declared grain is the coarser key,
    understating its per-value rows).

    Binding-only: a bound derived concept with no sourceable lineage has no
    derive-from-base plan to prefer, so it is a root wherever the lineage walk
    meets it (`_binding_only_roots`).

    Rollup: a rollable AGGREGATE (`ROLLUP_REAGGREGATES`) that no datasource has
    at the exact grain, but a *finer*-grain table binds, is also treated as a
    root scanned from that finer table; `_group_to_grain_if_required` then
    re-aggregates it to the target grain (`sum(finer.col)`, `max(finer.col)`).

    Condition row-args are candidates too (EXACT branch only): a WHERE over a
    materialized aggregate (`where customer_revenue > 100` beside its summary
    table) reads the table and filters it, instead of re-deriving from base,
    and without the mark the atom's arg is invisible to the root cluster's
    satisfiability check, silently dropping the WHERE. The rollup branch is
    mandatory-only: filtering a finer scan by a rolled-up value pre-aggregation
    would filter the wrong rows."""
    if not mandatory_list:
        return frozenset()
    mandatory_addresses = {c.address for c in mandatory_list}
    condition_args_by_address = _condition_row_args(conditions, mandatory_addresses)
    candidates = mandatory_list + list(condition_args_by_address.values())
    candidates.extend(_pseudonym_origin_args(candidates, environment, datasources))
    demand = _RootDemand(
        mandatory_list,
        mandatory_addresses,
        BuildGrain.from_concepts(mandatory_list),
        combine_where_clauses(conditions),
        environment,
        datasources,
        unions,
    )
    out, rolled_roots, rollup_sources = _direct_roots(demand, candidates, conditions)
    return _rolled_up_roots(
        demand,
        out,
        rolled_roots,
        rollup_sources,
        list(condition_args_by_address.values()),
    )


def _direct_roots(
    demand: _RootDemand,
    candidates: list[BuildConcept],
    conditions: list[BuildWhereClause],
) -> tuple[set[str], set[str], list[BuildDatasource]]:
    """The roots read before nested rollups; the rolled ones, and their tables."""
    environment, datasources = demand.environment, demand.datasources
    out = _binding_only_roots(
        candidates + _existence_args(conditions, environment),
        demand.mandatory_list,
        environment,
        datasources,
        demand.where,
    )
    row_grain = _expression_reduced_grain(
        _keyed_grain(demand.target_grain, environment), environment
    )
    direct, rolled_roots, rollup_sources = _candidate_roots(
        demand, candidates, row_grain
    )
    out.update(direct)
    out |= _derived_key_roots(demand)
    out |= _stored_coarser_roots(
        candidates,
        demand.target_grain,
        out | rolled_roots,
        demand.where,
        environment,
        datasources,
    )
    return out, rolled_roots, rollup_sources


def _rolled_up_roots(
    demand: _RootDemand,
    out: set[str],
    rolled_roots: set[str],
    rollup_sources: list[BuildDatasource],
    condition_args: list[BuildConcept],
) -> frozenset[str]:
    """The roots with the nested rollups folded in, then the rolled ones
    unless a finer filter cannot reach them."""
    mandatory_list, where = demand.mandatory_list, demand.where
    nested_exact, nested, beside = _nested_rollup_roots(
        mandatory_list,
        out | rolled_roots,
        where,
        demand.environment,
        demand.datasources,
        demand.unions,
    )
    environment = demand.environment
    guarded = [
        environment.concepts[address]
        for address in sorted(beside)
        if address in environment.concepts
    ] + own_grain_filtered(
        [c for c in mandatory_list if c.address in rolled_roots], rollup_sources
    )
    summaries = summaries_of(guarded, demand.datasources)
    # a set the WHERE reads is fed beside the rows it filters
    read = mandatory_list + (
        _existence_args([where], environment) if where is not None else []
    )
    dropped = {c.address for c in guarded}
    if guarded and not rest_rides_summary(
        read,
        condition_args,
        out | nested_exact | rolled_roots | nested.keys(),
        summaries,
        environment,
    ):
        nested_exact -= dropped
        nested = {k: v for k, v in nested.items() if k not in dropped}
        rolled_roots -= dropped
        if not rolled_roots:
            rollup_sources = []
    out |= nested_exact
    rolled_roots |= nested.keys()
    rollup_sources.extend(ds for sources in nested.values() for ds in sources)
    if rolled_roots and not _finer_filter_reaches_rollup(
        mandatory_list,
        rolled_roots,
        rollup_sources,
        demand.target_grain,
        where,
        demand.environment,
    ):
        # the rolled roots are not read: a guarded root left beside them
        # must still ride a summary's scan without them
        if dropped & out and not rest_rides_summary(
            read, condition_args, out, summaries, environment
        ):
            out -= dropped
        return frozenset(out)
    return _with_rollups(demand, out, rolled_roots, rollup_sources, condition_args)


def _aggregated_derived_keys(
    mandatory_list: list[BuildConcept], environment: BuildEnvironment
) -> list[BuildConcept]:
    """Derived keys a demanded aggregate reads as its own input rows
    (`count(cls)` over `key cls <- ...`): their values, not their inputs' rows,
    so a table at the key's grain answers them without a re-derivation."""
    return [
        key
        for concept in mandatory_list
        if concept.derivation == Derivation.AGGREGATE and concept.lineage
        for arg in concept.lineage.concept_arguments
        if derived_key(key := environment.concepts.get(arg.address) or arg)
    ]


def _expression_reduced_grain(
    grain: BuildGrain, environment: BuildEnvironment
) -> BuildGrain:
    """`grain` without components that are scalar expressions of the others
    (`case bucket when ... end` beside `bucket`): constant within each group of
    the rest, they add no rows an aggregate at the rest's grain would split."""
    components = set(grain.components)
    for address in sorted(grain.components):
        rest = components - {address}
        if rest and _scalar_of(
            address, build_fd_closure(environment, rest), environment
        ):
            components = rest
    return BuildGrain(components=components)


def _scalar_of(
    address: str, closure: frozenset[str], environment: BuildEnvironment
) -> bool:
    """A BASIC expression whose arguments sit in `closure`, directly or through
    other BASIC expressions (`case b2 ...` over `b2 <- concat(bucket, '!')`)."""
    concept = environment.concepts.get(address)
    if concept is None or concept.derivation != Derivation.BASIC:
        return False
    return all(
        arg.address in closure or _scalar_of(arg.address, closure, environment)
        for arg in concept.concept_arguments
    )
