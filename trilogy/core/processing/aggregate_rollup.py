from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from trilogy.core.enums import Derivation, FunctionType, Granularity, Purpose
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    get_concept_row_arguments,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_implication import condition_implies
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.build.rollups import aggregate_filter, rollup_operator


def _aggregate_inputs(concept: BuildConcept) -> list[BuildConcept]:
    """The aggregated row's columns: `x ? c` reads the rows of `x`."""
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return []
    function = concept.lineage.function
    if len(function.arguments) == 1 and (
        filtered := aggregate_filter(function.arguments[0])
    ):
        return [filtered[0]]
    return list(function.concept_arguments)


def _is_rollable_aggregate(concept: BuildConcept) -> bool:
    return (
        isinstance(concept.lineage, BuildAggregateWrapper)
        and rollup_operator(concept.lineage.function) is not None
    )


def _datasource_has_matching_rollup_aggregate(
    datasource: BuildDatasource,
    concept: BuildConcept,
    joined: Mapping[str, BuildConcept] | None = None,
) -> bool:
    """`datasource` stores a partial of `concept`: the same aggregate, or for
    `agg(x ? c)` the unfiltered `agg(x)` beside every column `c` reads, so the
    re-aggregating scan decides `c` per partial. A column only a join reaches
    (a property of the grain) is not in that scan; with `joined` (the
    concepts), such a column matches too, for a plan that joins it onto the
    summary's rows before their first re-aggregation
    (`Cover.joined_case_exact`)."""
    signature = concept.rollup_signature
    if signature is None:
        return False
    # a stored copy of the value itself is read as the value, never re-summed
    if any(
        output.canonical_address == concept.canonical_address
        and not datasource.holds_partial(output)
        for output in datasource.output_concepts
    ):
        return False
    if any(
        output.rollup_signature == signature and datasource.holds_partial(output)
        for output in datasource.output_concepts
    ):
        return True
    filtered = concept.filtered_rollup
    return (
        filtered is not None
        and datasource.filtered_column_for(concept) is not None
        and _conditions_supported(datasource, filtered[1], joined)
        and bool(filtered[1].row_arguments)
        and not any(c.is_aggregate for c in filtered[1].row_arguments)
        # a set the condition reads is no column of the partials: its
        # feeder is planned beside the rows it filters, not beside a re-sum
        and not any(filtered[1].existence_arguments)
    )


def joined_condition_columns(
    datasource: BuildDatasource, concept: BuildConcept
) -> list[BuildConcept]:
    """The columns `agg(x ? c)`'s condition reads that `datasource` does not
    bind: a join onto its rows must supply them before the CASE."""
    filtered = concept.filtered_rollup
    if filtered is None or datasource.aggregate_column_for(concept) is not None:
        return []
    bound = {c.canonical_address for c in datasource.output_concepts}
    return [
        c
        for c in filtered[1].row_arguments
        if c.granularity != Granularity.SINGLE_ROW and c.canonical_address not in bound
    ]


def _base_keys(inputs: Iterable[BuildConcept]) -> set[str]:
    keys: set[str] = set()
    for concept in inputs:
        if concept.purpose == Purpose.KEY:
            keys.add(concept.address)
        if concept.keys:
            keys.update(concept.keys)
        keys.update(concept.grain.components)
    return keys


def _datasource_proves_functional_dependency(
    dropped: BuildConcept,
    base_keys: set[str],
    datasources: Iterable[BuildDatasource],
) -> bool:
    if not base_keys:
        return False
    for datasource in datasources:
        output_addresses = {c.address for c in datasource.output_concepts}
        if dropped.address not in output_addresses:
            continue
        if not base_keys.issubset(output_addresses):
            continue
        if datasource.grain.components.issubset(base_keys):
            return True
    return False


def _safe_dropped_grain(
    dropped: BuildConcept,
    base_keys: set[str],
    datasources: Iterable[BuildDatasource],
    concepts_by_address: Mapping[str, BuildConcept],
    seen: frozenset[str] = frozenset(),
) -> bool:
    """`dropped` is a function of the aggregated row, so each row sits in one
    group of it: a row key, a property of row keys, a property of such
    properties (`tree_form` of `species` of `tree_id`), or a scalar of such
    functions (`split(species, ' ')[1]`)."""
    if dropped.granularity == Granularity.SINGLE_ROW:
        return True
    if dropped.address in base_keys:
        return True
    if dropped.keys and dropped.keys.issubset(base_keys):
        return True
    if _datasource_proves_functional_dependency(dropped, base_keys, datasources):
        return True
    if dropped.derivation == Derivation.BASIC and dropped.lineage is not None:
        seen = seen | {dropped.address}
        arguments = dropped.lineage.concept_arguments
        return bool(arguments) and all(
            argument.address not in seen
            and _safe_dropped_grain(
                concepts_by_address.get(argument.address, argument),
                base_keys,
                datasources,
                concepts_by_address,
                seen,
            )
            for argument in arguments
        )
    if dropped.purpose != Purpose.PROPERTY or not dropped.keys:
        return False
    seen = seen | {dropped.address}
    return all(
        key not in seen
        and key in concepts_by_address
        and _safe_dropped_grain(
            concepts_by_address[key], base_keys, datasources, concepts_by_address, seen
        )
        for key in dropped.keys
    )


def _concepts_reachable(
    datasource: BuildDatasource,
    concepts: Iterable[BuildConcept],
    concepts_by_address: Mapping[str, BuildConcept] | None,
) -> bool:
    """Every concept is a function of the datasource's rows: bound by it, a
    property whose keys sit inside its grain (the planner joins the owning
    dim), or a scalar derivation of such columns."""
    bound = {c.canonical_address for c in datasource.output_concepts}
    grain = set(datasource.grain.components)
    return all(
        _reachable(concept, bound, grain, concepts_by_address) for concept in concepts
    )


def _reachable(
    concept: BuildConcept,
    bound: set[str],
    grain: set[str],
    concepts_by_address: Mapping[str, BuildConcept] | None,
) -> bool:
    if concept.canonical_address in bound:
        return True
    if concepts_by_address is None:
        return False
    if concept.derivation == Derivation.CONSTANT:
        return True
    if concept.derivation == Derivation.BASIC and concept.lineage is not None:
        return all(
            _reachable(
                concepts_by_address.get(arg.address, arg),
                bound,
                grain,
                concepts_by_address,
            )
            for arg in concept.lineage.concept_arguments
        )
    return (
        concept.purpose == Purpose.PROPERTY
        and concept.keys is not None
        and bool(concept.keys)
        and concept.keys.issubset(grain)
    )


def _conditions_supported(
    datasource: BuildDatasource,
    conditions: BuildWhereClause | None,
    concepts_by_address: Mapping[str, BuildConcept] | None = None,
    joined: bool = False,
) -> bool:
    """With `joined`, an aggregate at a grain inside the summary's
    (`sum(x) by city` beside `(city, species)`) is a function of its key, which
    the joined plan computes in its own group and joins back
    (`Rollup.coarse_group_value_filter_exact`). A scan of the summary alone
    would read the stored partial as that value."""
    if not conditions:
        return True
    return _concepts_reachable(
        datasource,
        [
            c
            for c in conditions.row_arguments
            if c.granularity != Granularity.SINGLE_ROW
            and not (joined and keyed_aggregate(c, datasource, concepts_by_address))
        ],
        concepts_by_address,
    )


def keyed_aggregate(
    concept: BuildConcept,
    datasource: BuildDatasource,
    concepts_by_address: Mapping[str, BuildConcept] | None,
) -> bool:
    """An aggregate grouped by the summary's keys or by dimension columns keyed
    on them (`sum(x) by tree_form` beside `(city, species)`): a function of
    each summary row, which the joined plan computes in its own group and
    joins back on that grain (`Rollup.coarse_group_value_filter_exact`)."""
    if concept.derivation != Derivation.AGGREGATE or not concept.grain.components:
        return False
    grain = set(datasource.grain.components)
    lookup = concepts_by_address or {}
    return all(
        c in grain or joinable_property(lookup.get(c), datasource)
        for c in concept.grain.components
    )


def coarse_gate(
    concept: BuildConcept,
    datasource: BuildDatasource,
    concepts_by_address: Mapping[str, BuildConcept] | None,
) -> bool:
    """A keyed aggregate not at the summary's own grain: its value is a
    re-sum over several summary rows, never the partial one row stores."""
    return keyed_aggregate(concept, datasource, concepts_by_address) and set(
        concept.grain.components
    ) != set(datasource.grain.components)


def _coarse_gated(
    datasource: BuildDatasource,
    conditions: BuildWhereClause | None,
    concepts_by_address: Mapping[str, BuildConcept] | None,
) -> bool:
    """The WHERE gates on an aggregate coarser than the summary's grain: even
    at the summary's own grain, its rows are joined to the gate's value before
    their (identity) re-sum (`Rollup.coarse_group_value_filter_exact`)."""
    return conditions is not None and any(
        coarse_gate(c, datasource, concepts_by_address)
        for c in conditions.row_arguments
    )


def filtered_at_own_grain(
    datasource: BuildDatasource, requested: Iterable[BuildConcept]
) -> list[BuildConcept]:
    """`agg(x ? c)` asked at the summary's own grain is no stored column: it
    is the CASE over each one-partial group (`Cover.filtered_own_grain_exact`)."""
    return [
        c
        for c in requested
        if c.filtered_rollup is not None
        and datasource.aggregate_column_for(c) is None
        and at_own_grain(c, datasource.grain)
    ]


def total_gate_beside_rows(conditions: BuildWhereClause | None) -> bool:
    """A conjunct reading a total (`max(x) by *`) beside a row column or a
    keyed gate (`... or count(x) by city > 6`): the caller cannot split the
    total off, and a plan reading the summary takes the stored column as the
    total of each target group, or never joins it on."""
    if conditions is None:
        return False
    for chunk in decompose_condition(conditions.conditional):
        args = get_concept_row_arguments(chunk)
        if any(
            c.granularity == Granularity.SINGLE_ROW
            and c.derivation != Derivation.CONSTANT
            for c in args
        ) and any(c.granularity != Granularity.SINGLE_ROW for c in args):
            return True
    return False


def filter_finer_row_args(
    conditions: BuildWhereClause | None,
    target_grain: BuildGrain,
    concepts_by_address: Mapping[str, BuildConcept],
) -> list[BuildConcept]:
    """Row-arg filter concepts finer than the target grain: not single-row, not a
    grain component, and not a property whose keys sit inside the grain. Such a
    filter splits groups, so it must be applied before aggregation on a finer
    summary rather than after rolling up a coarser one."""
    if conditions is None:
        return []
    return [
        concept
        for concept in conditions.row_arguments
        if finer_than_grain(concept, target_grain, concepts_by_address)
    ]


def joinable_property(
    concept: BuildConcept | None, datasource: BuildDatasource
) -> bool:
    """A dimension's column keyed on `datasource`'s grain: a join onto its rows
    supplies it at that grain."""
    return (
        concept is not None
        and concept.lineage is None
        and concept.purpose == Purpose.PROPERTY
        and bool(concept.keys)
        and set(concept.keys or ()) <= set(datasource.grain.components)
    )


def finer_than_grain(
    concept: BuildConcept,
    grain: BuildGrain,
    concepts_by_address: Mapping[str, BuildConcept],
) -> bool:
    """A filter column that splits `grain`'s groups: not single-row, not a
    grain component, and not a property keyed inside the grain."""
    if concept.granularity == Granularity.SINGLE_ROW:
        return False
    components = set(grain.components)
    if concept.address in components or concept.canonical_address in {
        concepts_by_address[source].canonical_address
        for c in components
        if (source := renamed_source(c, concepts_by_address)) in concepts_by_address
    }:
        return False
    return not (
        concept.purpose == Purpose.PROPERTY
        and bool(concept.keys)
        and set(concept.keys or ()).issubset(components)
    )


def at_own_grain(
    concept: BuildConcept,
    grain: BuildGrain,
    concepts_by_address: Mapping[str, BuildConcept] | None = None,
) -> bool:
    """An aggregate a request at `grain` asks for at that grain. One at
    another grain (`count(x) by *` beside per-city rows) is a separate value
    the request joins, never one it groups. A rename is the value it names
    (`species as s` groups as `species`)."""
    if concepts_by_address is None:
        renames = _renamed_bys(concept)
        return _renamed(concept.grain, renames) == _renamed(grain, renames)
    return _grain_identity(concept.grain, concepts_by_address) == _grain_identity(
        grain, concepts_by_address
    )


def _rename_end(concept: BuildConcept) -> str:
    seen = {concept.address}
    while (
        isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.ALIAS
        and len(concept.lineage.concept_arguments) == 1
        and concept.lineage.concept_arguments[0].address not in seen
    ):
        concept = concept.lineage.concept_arguments[0]
        seen.add(concept.address)
    return concept.address


def _renamed_bys(concept: BuildConcept) -> dict[str, str]:
    """The renames an aggregate is grouped by, each to the address it names:
    `sum(x) by k` under `city as k` is final on rows at `city`
    (`Rollup.renamed_grain_is_final`)."""
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return {}
    return {by.address: _rename_end(by) for by in concept.lineage.by}


def _renamed(grain: BuildGrain, renames: Mapping[str, str]) -> frozenset[str]:
    if grain.abstract:
        return frozenset()
    return frozenset(renames.get(c, c) for c in grain.components)


def renamed_source(
    address: str, concepts_by_address: Mapping[str, BuildConcept]
) -> str:
    """The address a chain of pure renames ends at."""
    seen = {address}
    concept = concepts_by_address.get(address)
    while (
        concept is not None
        and isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.ALIAS
        and len(concept.lineage.concept_arguments) == 1
        and concept.lineage.concept_arguments[0].address not in seen
    ):
        address = concept.lineage.concept_arguments[0].address
        seen.add(address)
        concept = concepts_by_address.get(address)
    return address


def _grain_identity(
    grain: BuildGrain, concepts_by_address: Mapping[str, BuildConcept] | None = None
) -> frozenset[str]:
    if grain.abstract:
        return frozenset()
    if concepts_by_address is None:
        return frozenset(grain.components)
    return frozenset(renamed_source(c, concepts_by_address) for c in grain.components)


def pending_rollups(
    rollups: Iterable[BuildConcept], grain: BuildGrain
) -> list[BuildConcept]:
    """The rollups a source at `grain` still holds as partials. One already
    re-aggregated to its own grain is final: a consumer that inherited it
    would re-aggregate a total once per row it joins."""
    return [c for c in rollups if not at_own_grain(c, grain)]


def reads_partial_coarser(
    outputs: list[BuildConcept], rollups: list[BuildConcept], grain: BuildGrain
) -> bool:
    """A value over a partial the parent still holds per finer key (`min(x)`
    kept per species for a nested aggregate beside it) is computed once the
    partial is re-aggregated to the value's own grain."""
    pending = {c.address for c in pending_rollups(rollups, grain)}
    return any(
        not set(o.grain.components) >= set(grain.components)
        and pending & {a.address for a in o.concept_arguments}
        for o in outputs
        if o.grain is not None
    )


def holds_every_kept_row(
    datasource: BuildDatasource | BuildUnionDatasource,
    conditions: BuildWhereClause | None,
) -> bool:
    """A `complete where` summary rolls up only under a WHERE that implies its
    arm (`Cost.partial_summary_sum_exact`). Read as complete, it drops every
    group outside the arm (`Cost.unimplied_partial_summary_loses_rows`). A
    `partial datasource` with no arm holds a subset no WHERE completes; a `~`
    column is padding, not missing rows."""
    arm = datasource.non_partial_for
    if arm is None:
        return all(
            c.address in datasource.column_level_partial_addresses
            for c in datasource.partial_concepts
        )
    return conditions is not None and condition_implies(
        conditions.conditional, arm.conditional
    )


def get_rollup_concepts(
    datasource: BuildDatasource,
    requested_concepts: list[BuildConcept],
    concepts_by_address: Mapping[str, BuildConcept],
    datasources: Iterable[BuildDatasource],
    target_grain: BuildGrain,
    conditions: BuildWhereClause | None = None,
    joined: bool = False,
) -> list[BuildConcept]:
    """The requested aggregates `datasource` rolls up to `target_grain`. With
    `joined`, `agg(x ? c)` may read `c` from a join onto the summary's rows
    (`_datasource_has_matching_rollup_aggregate`)."""
    if not _conditions_supported(datasource, conditions, concepts_by_address, joined):
        return []
    reach = concepts_by_address if joined else None

    datasource_grain = datasource.grain
    # Grand total target: any finer-grain rollable aggregate rolls up to one row.
    # A grand-total datasource is an exact match, handled outside the rollup branch.
    if not target_grain.components:
        if not datasource_grain.components:
            return []
        return [
            concept
            for concept in requested_concepts
            if concept.is_aggregate
            and _is_rollable_aggregate(concept)
            and _datasource_has_matching_rollup_aggregate(datasource, concept, reach)
        ]
    target_concepts = [
        concepts_by_address[component]
        for component in target_grain.components
        if component in concepts_by_address
    ]
    if datasource_grain.issubset(target_grain) and not (
        joined
        and datasource_grain == target_grain
        and _coarse_gated(datasource, conditions, concepts_by_address)
    ):
        if datasource_grain != target_grain:
            return []
        return [
            c
            for c in filtered_at_own_grain(datasource, requested_concepts)
            if _datasource_has_matching_rollup_aggregate(datasource, c, reach)
        ]
    # The table must be able to GROUP BY the target grain: every component bound
    # here or a function of its rows.
    if not _concepts_reachable(datasource, target_concepts, concepts_by_address):
        return []

    dropped = datasource_grain - target_grain
    dropped_concepts = [
        concepts_by_address.get(address) for address in dropped.components
    ]
    if any(concept is None for concept in dropped_concepts):
        return []

    rollups: list[BuildConcept] = []
    datasource_list = list(datasources)
    for concept in requested_concepts:
        if not concept.is_aggregate:
            continue
        if not _is_rollable_aggregate(concept):
            continue
        if not _datasource_has_matching_rollup_aggregate(datasource, concept, reach):
            continue
        # Guards against a base row landing in two summary groups, which only
        # an additive re-sum (`ADDITIVE_ROLLUP_FUNCTIONS`) double counts.
        # Idempotent aggregates are held to it too until relaxing it for them
        # has law coverage.
        base_keys = _base_keys(_aggregate_inputs(concept))
        if all(
            _safe_dropped_grain(
                dropped_concept, base_keys, datasource_list, concepts_by_address
            )
            for dropped_concept in dropped_concepts
            if dropped_concept is not None
        ):
            rollups.append(concept)
    return rollups


def source_rollup_concepts(
    datasource: BuildDatasource | BuildUnionDatasource,
    requested_concepts: list[BuildConcept],
    concepts_by_address: Mapping[str, BuildConcept],
    datasources: Iterable[BuildDatasource],
    target_grain: BuildGrain,
    conditions: BuildWhereClause | None = None,
    joined: bool = False,
) -> list[BuildConcept]:
    """`get_rollup_concepts` for a scan or a stacked family. The arms partition
    the base rows on their bound discriminators, so summing the arms drops a
    discriminator exactly (`Stack.stacked_summary_sum_exact`); each arm still
    rolls to the target grain plus those discriminators under the usual
    guard."""
    if isinstance(datasource, BuildDatasource):
        # an arm binding its discriminator outside its grain is a stack of one
        if datasource.bound_discriminators - datasource.grain.components:
            return source_rollup_concepts(
                BuildUnionDatasource(children=[datasource]),
                requested_concepts,
                concepts_by_address,
                datasources,
                target_grain,
                conditions,
            )
        return get_rollup_concepts(
            datasource,
            requested_concepts,
            concepts_by_address,
            datasources,
            target_grain,
            conditions,
            joined,
        )
    # Arms that bind their discriminator outside their grain store partials
    # even when the stack's rows sit at the target grain.
    if datasource.grain.issubset(target_grain) and all(
        arm.grain == datasource.grain for arm in datasource.children
    ):
        return []
    # A grand total sums every arm's partials once, discriminator or not.
    arm_grain = (
        BuildGrain(components=target_grain.components | datasource.bound_discriminators)
        if target_grain.components
        else target_grain
    )
    datasource_list = list(datasources)
    common: dict[str, BuildConcept] | None = None
    for arm in datasource.children:
        rolled = arm_rollup_concepts(
            arm,
            requested_concepts,
            concepts_by_address,
            datasource_list,
            arm_grain,
            conditions,
        )
        found = {c.address: c for c in rolled}
        common = (
            found if common is None else {a: common[a] for a in common if a in found}
        )
        if not common:
            return []
    return list((common or {}).values())


def arm_rollup_concepts(
    arm: BuildDatasource,
    requested_concepts: list[BuildConcept],
    concepts_by_address: Mapping[str, BuildConcept],
    datasources: list[BuildDatasource],
    arm_grain: BuildGrain,
    conditions: BuildWhereClause | None,
) -> list[BuildConcept]:
    """A stacked arm's partials at `arm_grain`: stored when the arm is already
    at it, rolled up when it is finer."""
    if not arm.grain.issubset(arm_grain):
        return get_rollup_concepts(
            arm,
            requested_concepts,
            concepts_by_address,
            datasources,
            arm_grain,
            conditions,
        )
    if not _conditions_supported(arm, conditions, concepts_by_address):
        return []
    targets = [concepts_by_address.get(a) for a in arm_grain.components]
    if any(t is None for t in targets) or not _concepts_reachable(
        arm, [t for t in targets if t is not None], concepts_by_address
    ):
        return []
    return [
        concept
        for concept in requested_concepts
        if concept.is_aggregate
        and _is_rollable_aggregate(concept)
        and _datasource_has_matching_rollup_aggregate(arm, concept)
    ]


def fans_out_rollup(
    parents: list[tuple[BuildGrain | None, frozenset[str]]],
    rollable: list[BuildConcept],
    concepts_by_address: Mapping[str, BuildConcept],
) -> bool:
    """A parent the summary's rows join to more than one row of: its grain is
    not determined by the summary's (the tree rows beside a year summary they
    supply `planted_year` to), so each summary row repeats per tree and a
    re-sum counts it that many times."""
    rolled = {c.address for c in rollable}
    summary_keys: set[str] = set()
    for grain, outputs in parents:
        if outputs & rolled and grain:
            summary_keys |= set(grain.components)
    if not summary_keys:
        return False
    for grain, outputs in parents:
        if outputs & rolled or not grain:
            continue
        for address in set(grain.components) - summary_keys:
            concept = concepts_by_address.get(address)
            if (
                concept is None
                or concept.purpose != Purpose.PROPERTY
                or not concept.keys
                or not concept.keys.issubset(summary_keys)
            ):
                return True
    return False


def merge_rollup_concepts(
    parents: Iterable[tuple[BuildGrain | None, frozenset[str]]],
    all_concepts: list[BuildConcept],
    concepts_by_address: Mapping[str, BuildConcept],
) -> list[BuildConcept]:
    """The rollable aggregates a merge of `parent_grains` must roll up to
    reach `all_concepts`' grain: the joined rows sit at the parents' finer
    grain and every target component the join does not reach is a property
    keyed within it (a per-customer count joined to a customer's region rolls
    to region). Empty when no rollup applies, including when any requested
    aggregate is not rollable: a merge cannot regroup a distinct count."""
    rollable = [c for c in all_concepts if c.is_aggregate and _is_rollable_aggregate(c)]
    if not rollable or len(rollable) != sum(1 for c in all_concepts if c.is_aggregate):
        return []
    parents = list(parents)
    merge_components: set[str] = set()
    for grain, _ in parents:
        if grain and grain.components:
            merge_components.update(grain.components)
    if fans_out_rollup(parents, rollable, concepts_by_address):
        return []
    target_components = {c.address for c in all_concepts if not c.is_aggregate}
    # Grouped at the target, an aggregate the target does not determine (a
    # sum by `(city, species)` beside `tree_form`) is no partial of itself.
    if not all(
        _grain_reaches(
            _grain_identity(c.grain, concepts_by_address),
            target_components,
            concepts_by_address,
        )
        for c in rollable
    ):
        return []
    # A grain component must actually be summed AWAY. When every one of them
    # survives into the output the merge already sits at the target's row
    # identity, and the outputs beyond it are attributes the join carried in at
    # that same grain: grouping there re-sums one row per group, buying an
    # identical answer and a GROUP BY (thelook q17's pair rollup read beside
    # both its keys' dimension attributes).
    if not merge_components - target_components:
        return []
    unreached = target_components - merge_components
    if not (merge_components and unreached):
        return []
    # Every unreached target must be a property of the merge's keys, so the
    # join adds no rows: the fan-out guard an additive re-sum needs, applied
    # to idempotent aggregates too for now.
    for address in unreached:
        concept = concepts_by_address.get(address)
        if (
            concept is None
            or concept.purpose != Purpose.PROPERTY
            or not concept.keys
            or not concept.keys.issubset(merge_components)
        ):
            return []
    return rollable


def _demanded_aggregates(
    concepts: Iterable[BuildConcept], concepts_by_address: Mapping[str, BuildConcept]
) -> list[BuildConcept]:
    found: dict[str, BuildConcept] = {}
    stack = list(concepts)
    seen: set[str] = set()
    while stack:
        concept = concepts_by_address.get(stack.pop().address)
        if concept is None or concept.address in seen:
            continue
        seen.add(concept.address)
        if concept.is_aggregate and _is_rollable_aggregate(concept):
            found[concept.address] = concept
        if concept.lineage is not None:
            stack.extend(concept.lineage.concept_arguments)
    return list(found.values())


def _standard_rollable(concept: BuildConcept) -> bool:
    return (
        isinstance(concept.lineage, BuildAggregateWrapper)
        and concept.rollup_signature is not None
    )


def _grain_reaches(
    targets: Iterable[str],
    grain: set[str],
    concepts_by_address: Mapping[str, BuildConcept],
) -> bool:
    bound = {
        concepts_by_address[c].canonical_address
        for c in grain
        if c in concepts_by_address
    }
    for address in targets:
        concept = concepts_by_address.get(address)
        if concept is None or not _reachable(
            concept, bound, grain, concepts_by_address
        ):
            return False
    return True


def _reads(concept: BuildConcept, target: str, seen: set[str]) -> bool:
    """`concept` is computed from `target`: grouped by such a key, a partial
    cannot feed `target` (`select species, tree_id ? min(x) by form < 10 as f,
    min(x)`: the groups of `min(x)` are decided by the value they would
    re-aggregate into, `Filters.partial_grouped_by_its_reader`)."""
    if concept.address in seen or concept.lineage is None:
        return False
    seen.add(concept.address)
    return any(
        arg.address == target or _reads(arg, target, seen)
        for arg in concept.lineage.concept_arguments
    )


def _rolls_up_from(
    coarse: BuildConcept,
    fine: BuildConcept,
    concepts_by_address: Mapping[str, BuildConcept],
    datasources: list[BuildDatasource],
) -> bool:
    """`fine` is a strictly finer partial of the same aggregate: `coarse`'s
    grain is a function of `fine`'s, not the reverse, and every grain key it
    drops passes the guard a summary's dropped grain does."""
    if fine.rollup_signature != coarse.rollup_signature:
        return False
    # through renames: `by species, v0` with `city as v0` is `by city, species`
    fine_grain = set(_grain_identity(fine.grain, concepts_by_address))
    coarse_grain = set(_grain_identity(coarse.grain, concepts_by_address))
    if not fine_grain or fine_grain == coarse_grain:
        return False
    if not _grain_reaches(coarse_grain, fine_grain, concepts_by_address):
        return False
    if _grain_reaches(fine_grain, coarse_grain, concepts_by_address):
        return False
    if any(
        _reads(concepts_by_address[address], coarse.address, set())
        for address in fine.grain.components
        if address in concepts_by_address
    ):
        return False
    base_keys = _base_keys(_aggregate_inputs(coarse))
    return all(
        address in concepts_by_address
        and _safe_dropped_grain(
            concepts_by_address[address], base_keys, datasources, concepts_by_address
        )
        for address in fine_grain - coarse_grain
    )


def elect_partials(
    demanded: Iterable[BuildConcept],
    concepts_by_address: Mapping[str, BuildConcept],
    datasources: Iterable[BuildDatasource],
) -> dict[str, BuildConcept]:
    """Each demanded rollable aggregate, by address, to the coarsest strictly
    finer demanded partial of the same aggregate
    (`Rollup.reaggregated_sum_is_partial`): the query groups the rows once and
    every coarser grain re-aggregates the groups. A sourcing decision; neither
    concept changes."""
    aggregates = [
        c
        for c in _demanded_aggregates(demanded, concepts_by_address)
        if _standard_rollable(c)
    ]
    datasource_list = list(datasources)
    elected: dict[str, BuildConcept] = {}
    for coarse in aggregates:
        candidates = [
            fine
            for fine in aggregates
            if _rolls_up_from(coarse, fine, concepts_by_address, datasource_list)
        ]
        if candidates:
            elected[coarse.address] = min(
                candidates, key=lambda c: (len(c.grain.components), c.address)
            )
    return {
        address: fine
        for address, fine in elected.items()
        if not _chain_reads(address, elected, concepts_by_address)
    }


def _chain_reads(
    coarse: str,
    elected: Mapping[str, BuildConcept],
    concepts_by_address: Mapping[str, BuildConcept],
) -> bool:
    """A partial further down `coarse`'s chain of re-aggregations is grouped
    by a reader of `coarse`: `min(x) by form` off `by city, form`, itself off
    `min(x)` at a select grain holding a filter whose set reads `min(x) by
    form`, is built from itself (`Filters.partial_grouped_by_its_reader`)."""
    seen = {coarse}
    link = elected.get(coarse)
    while link is not None and link.address not in seen:
        seen.add(link.address)
        if any(
            _reads(concepts_by_address[address], coarse, set())
            for address in link.grain.components
            if address in concepts_by_address
        ):
            return True
        link = elected.get(link.address)
    return False


def sourced_arguments(
    concept: BuildConcept, partials: Mapping[str, BuildConcept]
) -> list[BuildConcept]:
    """The concepts a plan reads to compute `concept`: its lineage arguments,
    or for an aggregate elected to re-aggregate a partial (`elect_partials`),
    that partial beside its grouping keys."""
    if concept.lineage is None:
        return []
    partial = partials.get(concept.address)
    if partial is None or not isinstance(concept.lineage, BuildAggregateWrapper):
        return list(concept.lineage.concept_arguments)
    return [partial, *concept.lineage.by]


def sourced_function_arguments(
    concept: BuildConcept, partials: Mapping[str, BuildConcept]
) -> Sequence[Any]:
    """What an aggregate's function reads in the plan: its arguments, or the
    partial it is elected to re-aggregate."""
    assert isinstance(concept.lineage, BuildAggregateWrapper)
    partial = partials.get(concept.address)
    if partial is not None:
        return [partial]
    return concept.lineage.function.arguments
