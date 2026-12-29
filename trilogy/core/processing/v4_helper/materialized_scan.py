"""What a datasource scan materializes: the reads the materialized-root pre-pass
shares."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_implication import condition_meets
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource, BuildUnionDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines
from trilogy.core.processing.aggregate_rollup import (
    _conditions_supported,
    holds_every_kept_row,
)
from trilogy.core.processing.node_generators.select_node import root_is_unsourced
from trilogy.core.processing.utility import walk_lineage


def _datasource_materializes(
    concept: BuildConcept,
    ds: BuildDatasource,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> bool:
    """A datasource materializes `concept` iff it binds a COMPLETE column whose
    canonical address matches (name-independent: a differently-named column with
    the same underlying expression, `sum(x)` vs a bound `total`, satisfies it)
    and can express the query's row-narrowing conditions.

    Partialness is relative to the query, via the same `condition_meets` rule
    source-planning's `partial_is_full` uses. Two partial mechanisms:
    - Population (`complete where X`, `ds.non_partial_for`): the table holds only
      the X-subset of rows, so it's a complete source only when the query implies
      X. A `~key` merge column (`merge orid into ~orid_2`) is the degenerate case
      (intrinsically one row per key, missing values that never appear as a key,
      with no `non_partial_for` to recover it), so it never qualifies.
    - Column (`Modifier.PARTIAL`): a `partial ... complete where X` table's columns
      are individually partial but become complete once the query implies X.

    Matching on `ds.columns` (genuine bindings), not `output_concepts`, is
    deliberate: the latter includes merge-pseudonym-expanded entries that hide the
    real PARTIAL marker."""
    partial_covered = bool(
        where
        and ds.non_partial_for
        and condition_meets(where.conditional, ds.non_partial_for.conditional)
    )
    # When the persisted population is EXACTLY the query's desired rows (the query
    # `where` and the datasource's `non_partial_for` are mutually implied), the
    # condition is already applied by materialization; the datasource needs no
    # column to re-express it. A `persist ... from select derived where cat = 1`
    # drops the filter key (only the derived column is stored), so it can't pass
    # `_conditions_supported`, but its baked-in population already satisfies a
    # `... where cat = 1` query. Otherwise the datasource must express the
    # (residual) condition itself.
    population_is_exact = bool(
        partial_covered
        and where
        and ds.non_partial_for
        and condition_meets(ds.non_partial_for.conditional, where.conditional)
    )
    if not population_is_exact and not _conditions_supported(
        ds, where, environment.concepts
    ):
        return False
    if ds.non_partial_for is not None and not partial_covered:
        return False
    return any(
        col.concept.canonical_address == concept.canonical_address
        and (col.is_complete or partial_covered)
        for col in ds.columns
    )


def _scan_rows_at_grain(
    ds: BuildDatasource | BuildUnionDatasource,
    target_grain: BuildGrain,
    environment: BuildEnvironment,
) -> bool:
    """One scan row per `target_grain` tuple: the datasource's declared grain,
    or that grain plus components it functionally determines, which are
    constant per scan row. A merge is how a query grain outgrows a table that
    still answers it: `merge org.state_code into state.code` respells a
    property of `org.code` as a KEY, and every request naming it sits at
    `Grain<org.code, state.code>` over a `Grain<org.code>` table."""
    if ds.grain == target_grain:
        return True
    if ds.grain.abstract or not ds.grain.issubset(target_grain):
        return False
    return all(
        strict_fd_determines(environment, ds.grain.components, component)
        for component in target_grain.components - ds.grain.components
    )


def lineage_sourceable(
    concept: BuildConcept, environment: BuildEnvironment, seen: set[str]
) -> bool:
    """Some plan can produce `concept`: a datasource binds it, or every leaf
    of its lineage is a sourced root."""
    if concept.canonical_address in environment.materialized_canonical_concepts:
        return True
    if concept.lineage is None:
        return not root_is_unsourced(concept, environment)
    if concept.address in seen:
        return True
    seen.add(concept.address)
    return all(
        lineage_sourceable(
            environment.concepts.get(arg.address) or arg, environment, seen
        )
        for arg in concept.lineage.concept_arguments
    )


def only_stored(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """A source holds the derived value and none gives what it is computed
    from, so it can only be read: a published table without the rows behind it."""
    return (
        concept.lineage is not None
        and concept.canonical_address in environment.materialized_canonical_concepts
        and not all(
            lineage_sourceable(
                environment.concepts.get(arg.address) or arg, environment, set()
            )
            for arg in concept.lineage.concept_arguments
        )
    )


def only_stored_roots(
    addresses: Iterable[str], environment: BuildEnvironment
) -> frozenset[str]:
    return frozenset(
        address
        for address in addresses
        if (concept := environment.concepts.get(address)) is not None
        and only_stored(concept, environment)
    )


def _lineage_closure(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    return walk_lineage(
        [concept], resolve=lambda arg: environment.concepts.get(arg.address) or arg
    )


def _conditions_cannot_move(
    concept: BuildConcept,
    derivations: set[Derivation],
    ds: BuildDatasource | BuildUnionDatasource,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> bool:
    """The query's conditions leave the value `ds` stores unchanged. A
    row-level value always survives: a filter removes rows, never rewrites
    them. A WINDOW never does, since any filter reshapes its partition. An
    AGGREGATE does when the table sits at the aggregate's own grain, where
    every condition the table can express is constant within a group; stored
    below that grain (a customer total denormalized onto orders), a filter on
    `order_date` is expressible yet splits the groups the column summed."""
    if not where or not derivations & {Derivation.AGGREGATE, Derivation.WINDOW}:
        return True
    if Derivation.WINDOW in derivations:
        return False
    return _scan_rows_at_grain(ds, concept.grain, environment)


def _union_materializes(
    concept: BuildConcept,
    union: BuildUnionDatasource,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> bool:
    """A stacked family stores `concept` when it holds every kept row and
    every arm binds the column and can express the conditions; the stack heals
    the arms' partial columns (`union_unhealed_partial_addresses`)."""
    if not holds_every_kept_row(union, where):
        return False
    unhealed = union.column_level_partial_addresses
    return all(
        _conditions_supported(arm, where, environment.concepts)
        and any(
            col.concept.canonical_address == concept.canonical_address
            and col.concept.address not in unhealed
            for col in arm.columns
        )
        for arm in union.children
    )


def _lineage_derivations(
    concept: BuildConcept, environment: BuildEnvironment
) -> set[Derivation]:
    return {c.derivation for c in _lineage_closure(concept, environment)}


@dataclass(frozen=True)
class _RootDemand:
    """What every materialized-root step reads: the demanded concepts, the
    grain they are read at, the combined WHERE and the tables that may bind."""

    mandatory_list: list[BuildConcept]
    mandatory_addresses: set[str]
    target_grain: BuildGrain
    where: BuildWhereClause | None
    environment: BuildEnvironment
    datasources: Sequence[BuildDatasource]
    unions: Sequence[BuildUnionDatasource]


def _exactly_materialized(
    concept: BuildConcept,
    grain: BuildGrain,
    where: BuildWhereClause | None,
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    unions: Sequence[BuildUnionDatasource],
) -> bool:
    """A table or stacked family with one row per `grain` tuple stores
    `concept`, and the conditions leave the stored value unchanged."""
    if concept.canonical_address not in environment.materialized_canonical_concepts:
        return False
    derivations = _lineage_derivations(concept, environment)
    sources: list[BuildDatasource | BuildUnionDatasource] = [*datasources, *unions]
    return any(
        _scan_rows_at_grain(source, grain, environment)
        and _conditions_cannot_move(concept, derivations, source, where, environment)
        and (
            _datasource_materializes(concept, source, where, environment)
            if isinstance(source, BuildDatasource)
            else _union_materializes(concept, source, where, environment)
        )
        for source in sources
    )


def _keyed_grain(
    grain: BuildGrain, environment: BuildEnvironment, windows: bool = False
) -> BuildGrain:
    """`grain` with each aggregate component read as its own grain: a select of
    `sum(x) by k` alone has the aggregate as its grain, and `k` as its rows.
    With `windows`, a window keyed at a grain is read the same way: it is
    evaluated once per row of that grain and adds none."""
    components: set[str] = set()
    for address in grain.components:
        concept = environment.concepts.get(address)
        if concept is not None and (
            concept.is_aggregate
            or (
                windows
                and concept.derivation == Derivation.WINDOW
                and concept.grain.components
                and not concept.grain.abstract
            )
        ):
            components |= set(concept.grain.components)
        else:
            components.add(address)
    return BuildGrain(components=components)
