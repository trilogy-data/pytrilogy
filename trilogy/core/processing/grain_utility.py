from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence

from trilogy.core.enums import Derivation, FunctionType, JoinType, Purpose, SourceType
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_null_proofs import (
    non_null_proofs,
)
from trilogy.core.models.build.condition_utility import (
    is_null_concept,
    is_scalar_condition,
)
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    joined_fd_closure,
    strict_fd_determines,
)
from trilogy.core.models.build.functions import BuildFilterItem, BuildFunction
from trilogy.core.models.build.lineage import BuildRowsetItem
from trilogy.core.models.build.rowsets import handle_content
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.opaque_bindings import opaque_binding_addresses
from trilogy.core.processing.utility import (
    equivalent_addresses,
    join_left_sources,
    joined_right_ids,
)

GrainSource = QueryDatasource | BuildDatasource


def _null_tested_addresses(condition: BoolExpr | None) -> set[str]:
    if condition is None:
        return set()
    return {
        concept.address
        for atom in decompose_condition(condition)
        if (concept := is_null_concept(atom)) is not None
    }


def anti_join_preserved_grain(
    final_datasets: Sequence[GrainSource],
    joins: list[SourceJoin | UnnestJoin],
    condition: BoolExpr | None,
) -> BuildGrain | None:
    """Grain of the preserved side of a proven two-source anti-join."""
    if len(final_datasets) != 2 or len(joins) != 1:
        return None
    join = joins[0]
    if not isinstance(join, Join):
        return None
    if join.join_type not in (JoinType.LEFT_OUTER, JoinType.RIGHT_OUTER):
        return None
    null_tests = _null_tested_addresses(condition)
    if not null_tests:
        return None
    right = join.right
    left = next((source for source in final_datasets if source is not right), None)
    if left is None:
        return None
    nullable_side, preserved_side = (
        (right, left) if join.join_type == JoinType.LEFT_OUTER else (left, right)
    )
    nullable_addresses = {
        concept.address for concept in nullable_side.nullable_concepts
    }
    intrinsic_outputs = {
        concept.address for concept in nullable_side.output_concepts
    } - nullable_addresses
    if not (null_tests & intrinsic_outputs):
        return None
    return preserved_side.effective_grain


def _source_concept_for_address(
    source: GrainSource,
    address: str,
) -> BuildConcept | None:
    return next(
        (
            concept
            for concept in source.output_concepts
            if address in concept.equivalent_addresses
        ),
        None,
    )


def _concept_coverage_addresses(
    concept: BuildConcept, include_aggregate_by_keys: bool = True
) -> set[str]:
    addresses = set(concept.equivalent_addresses)
    # Aggregate by-keys are one-way: rows at the by-grain can be ROLLED UP to
    # produce the aggregate, but the aggregate's grain is coarser. Include them
    # when checking materialization paths; exclude when asking "is upstream
    # already at this grain": a value of its keys does not determine them
    # (`SelectGrain.by_keys_split_tuple`). Nor does a rowset's aggregate
    # column anchor its rows: two rows of `r` can share its value, and a
    # select of `r`'s columns is their distinct tuples
    # (`Rowsets.projection_is_distinct`).
    if (
        include_aggregate_by_keys
        and (
            concept.is_aggregate
            or (
                (content := handle_content(concept)) is not None
                and content.is_aggregate
            )
        )
        and concept.grain
        and not concept.grain.abstract
    ):
        addresses.update(concept.grain.components)
    if concept.derivation == Derivation.MULTISELECT and concept.keys:
        addresses.update(concept.keys)
    return addresses


def concept_source_address(concept: BuildConcept) -> str:
    if concept.derivation == Derivation.ROWSET and isinstance(
        concept.lineage, BuildRowsetItem
    ):
        return concept.lineage.content.address
    if concept.derivation == Derivation.FILTER and isinstance(
        concept.lineage, BuildFilterItem
    ):
        content = concept.lineage.content
        if isinstance(content, BuildConcept):
            return content.address
    # A pure rename is a 1:1 relabel, so for grain purposes it lives at the
    # source concept's grain. Recurse, since the renamed source may itself be
    # a rowset/filter output; otherwise a renamed projection of union outputs
    # looks like extra grain and forces a GROUP BY that drops UNION ALL rows.
    if (
        concept.derivation == Derivation.BASIC
        and isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.ALIAS
        and len(concept.lineage.concept_arguments) == 1
    ):
        return concept_source_address(concept.lineage.concept_arguments[0])
    return concept.address


def rowset_source_grain(
    grain: BuildGrain,
    environment: BuildEnvironment,
    padded: frozenset[str] = frozenset(),
) -> BuildGrain:
    concepts = [
        (
            address
            if address in padded
            else concept_source_address(environment.concepts[address])
        )
        for address in grain.components
    ]
    return BuildGrain.from_concepts(concepts, environment=environment)


def _applied_atoms(source: GrainSource) -> set[str]:
    condition = source.condition
    return (
        {str(atom) for atom in decompose_condition(condition)} if condition else set()
    )


def padded_filters(
    grain: BuildGrain,
    parents: Iterable[GrainSource],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The filtered values of `grain` whose condition no parent applied to its
    rows: NULL on every row the condition rejects, so they name none of them
    (`Filters.rejected_rows_share_one_null`). `tree_id ? c` beside `city` is
    one NULL row per city, however many trees `c` rejects."""
    applied = [_applied_atoms(parent) for parent in parents]
    padded = set()
    for address in grain.components:
        concept = environment.concepts[address]
        if concept.derivation != Derivation.FILTER or not isinstance(
            concept.lineage, BuildFilterItem
        ):
            continue
        atoms = {
            str(atom) for atom in decompose_condition(concept.lineage.where.conditional)
        }
        if not any(atoms <= held for held in applied):
            padded.add(address)
    return frozenset(padded)


def _grain_coverage_addresses(
    grain: BuildGrain,
    environment: BuildEnvironment,
    include_aggregate_by_keys: bool = True,
    padded: frozenset[str] = frozenset(),
) -> set[str]:
    addresses: set[str] = set()
    for candidate in (grain, rowset_source_grain(grain, environment, padded)):
        for address in candidate.components:
            concept = environment.concepts[address]
            addresses.update(
                _concept_coverage_addresses(
                    concept, include_aggregate_by_keys=include_aggregate_by_keys
                )
            )
    # Follow each covered address to its pseudonyms: a MULTISELECT align alias
    # expands to its keys, which are often themselves aliases of the underlying
    # column. Without this second hop a pregrain carrying the source column
    # looks like extra grain and forces a spurious group.
    for address in list(addresses):
        equivalent = environment.concepts.get(address)
        if equivalent:
            addresses.update(equivalent.equivalent_addresses)
    return addresses


def _concept_covered_by_grain(
    concept: BuildConcept,
    grain: BuildGrain,
    environment: BuildEnvironment,
) -> bool:
    return bool(
        _concept_coverage_addresses(concept)
        & _grain_coverage_addresses(grain, environment)
    )


def _right_join_keys(join: Join) -> list[BuildConcept]:
    return [pair.right for pair in join.pairs] if join.pairs else join.concepts or []


def _join_right_preserves_cardinality(
    join: SourceJoin | UnnestJoin,
    environment: BuildEnvironment,
) -> bool:
    if not isinstance(join, Join):
        return False
    if join.join_type in (JoinType.FULL, JoinType.RIGHT_OUTER, JoinType.CROSS):
        return False
    if not join.pairs and not join.concepts:
        return False

    right_grain = join.right.effective_grain
    if not right_grain.components:
        return True
    materialized_keys = [
        _source_concept_for_address(join.right, key.address) or key
        for key in _right_join_keys(join)
    ]
    coverage: set[str] = set()
    for key in materialized_keys:
        coverage.update(_concept_coverage_addresses(key))
    if right_grain.components.issubset(coverage):
        return True
    # FD closure (docs/domain_graph_design.md step 4): grain components the
    # join keys functionally determine admit at most one right row per key
    # tuple, so cardinality is preserved even though the components are not
    # among the keys.
    graph = environment.domain_graph
    if not graph.fd_edges:
        return False
    determinants = coverage | {key.address for key in materialized_keys}
    return all(
        graph.determines(determinants, component)
        for component in right_grain.components - coverage
    )


def _join_left_keys_covered_by_grain(
    join: SourceJoin | UnnestJoin,
    grain: BuildGrain,
    environment: BuildEnvironment,
) -> bool:
    if not isinstance(join, Join):
        return False
    if join.pairs:
        left_keys = [
            _source_concept_for_address(pair.node, pair.left.address) or pair.left
            for pair in join.pairs
        ]
    elif join.concepts:
        left_keys = [
            (
                _source_concept_for_address(join.left, concept.address)
                if join.left
                else None
            )
            or concept
            for concept in join.concepts
        ]
    else:
        return False
    return all(
        _concept_covered_by_grain(concept, grain, environment) for concept in left_keys
    )


def _join_right_grain_can_be_omitted(
    join: SourceJoin | UnnestJoin,
    grain: BuildGrain,
    environment: BuildEnvironment,
) -> bool:
    return _join_right_preserves_cardinality(
        join, environment
    ) and _join_left_keys_covered_by_grain(join, grain, environment)


def _datasource_addresses(source: GrainSource) -> set[str]:
    return {concept.address for concept in source.output_concepts}


def _left_join_sources(
    join: SourceJoin,
    final_datasets: Sequence[GrainSource],
) -> list[GrainSource]:
    sources = join_left_sources(join)
    if sources:
        return sources
    return [
        source
        for source in final_datasets
        if source.identifier != join.right.identifier
    ]


def _left_join_addresses(
    join: SourceJoin,
    final_datasets: Sequence[GrainSource],
) -> set[str]:
    return {
        address
        for source in _left_join_sources(join, final_datasets)
        for address in _datasource_addresses(source)
    }


def _partial_addresses(source: GrainSource) -> set[str]:
    return {concept.address for concept in source.partial_concepts}


def _opaque_addresses(sources: list[GrainSource]) -> set[str]:
    """A CASE/raw binding is non-null even on a padded row. A partial one
    still proves its side to a WHERE this merge renders (``side_proofs``),
    where no other dataset holds it: it renders off that side alone, so it
    is NULL on every row the side padded. A branch's own filter
    (``branch_proofs``) says nothing of a partial value the merge's other
    rows lack."""
    return {a for source in sources for a in opaque_binding_addresses(source)}


def _unprovable_addresses(sources: list[GrainSource]) -> set[str]:
    """Addresses a non-null proof cannot force a side through: partial
    bindings (the value may genuinely be absent from this side) and opaque
    bindings (a CASE/raw column that is non-null even on padded rows)."""
    out: set[str] = set()
    for source in sources:
        out |= _partial_addresses(source)
        out |= opaque_binding_addresses(source)
    return out


def _join_key_addresses(join: SourceJoin) -> tuple[set[str], set[str]]:
    if join.pairs:
        return (
            {pair.left.address for pair in join.pairs},
            {pair.right.address for pair in join.pairs},
        )
    keys = {concept.address for concept in join.concepts or []}
    return keys, set(keys)


def _keys_force(
    key_proofs: frozenset[str] | set[str],
    join: SourceJoin,
    sources: Sequence[GrainSource],
    final_datasets: Sequence[GrainSource],
    key_sources: Mapping[str, str],
) -> bool:
    """A consumer's join drops the rows NULL on a column ``sources`` alone
    render, which their padded rows are unless the binding is opaque. A join
    key, or a pseudonym another dataset holds, can render coalesced with the
    other side's and is not NULL there, unless the merge the consumer read
    rendered it off ``sources`` alone (``key_sources``: a `~` binding beside a
    complete one is never read)."""
    if not key_proofs:
        return False
    ids = {source.identifier for source in sources}
    opaque = set().union(*(opaque_binding_addresses(s) for s in sources))
    if any(key_sources.get(a) in ids for a in key_proofs - opaque):
        return True
    others = {
        address
        for source in final_datasets
        if source.identifier not in ids
        for address in _datasource_addresses(source)
    }
    left_keys, right_keys = _join_key_addresses(join)
    alone = {
        concept.address
        for source in sources
        for concept in source.output_concepts
        if not concept.pseudonyms & others
    } & _exclusive_addresses(sources, final_datasets)
    return bool(key_proofs & (alone - opaque - left_keys - right_keys))


def _side_forced(
    proofs: set[str],
    or_groups: list[list[set[str]]],
    side_only: set[str],
    keys: set[str],
    unprovable: set[str],
) -> bool:
    """A side is forced present when a proof names a column NULL exactly on
    its padded rows: a side-only address (under every disjunct of an OR, for
    a side-level proof), or the side's whole key tuple (complete on it, so
    every non-null key value has a match there)."""
    provable = side_only - unprovable
    if proofs & provable:
        return True
    if any(all(disjunct & provable for disjunct in group) for group in or_groups):
        return True
    return _key_tuple_forced(proofs, keys, unprovable)


def _key_tuple_forced(proofs: set[str], keys: set[str], unprovable: set[str]) -> bool:
    return bool(keys) and keys <= proofs and not keys & unprovable


def _coalesced_beside(
    keys: set[str], coalescing_keys: frozenset[str] | set[str], other: set[str]
) -> set[str]:
    """A non-NULL `union` key is either side's: it forces a side present only
    where the other side shows nothing of its own, a side the WHERE alone reads
    (`Rowsets.union_key_forces_no_side`)."""
    return keys & coalescing_keys if other else set()


def _exclusive_addresses(
    sources: Sequence[GrainSource], final_datasets: Sequence[GrainSource]
) -> set[str]:
    """Addresses only ``sources`` hold among the merge's datasets: each renders
    off this side alone, never a coalesce with a later join's side."""
    ids = {source.identifier for source in sources}
    others = {
        address
        for source in final_datasets
        if source.identifier not in ids
        for address in _datasource_addresses(source)
    }
    return {
        address for source in sources for address in _datasource_addresses(source)
    } - others


def _stream_sources(
    join: SourceJoin, final_datasets: Sequence[GrainSource], stream: frozenset[str]
) -> list[GrainSource]:
    """Every source joined before ``join``: a padded left row is NULL on all
    of them, not only on the ones its ON clause reads."""
    named = {source.identifier for source in join_left_sources(join)}
    return [
        source
        for source in final_datasets
        if source.identifier in stream or source.identifier in named
    ]


# Outputs whose value is computed by the grouping itself: a grouping that
# emits one of them is never a pure identity over its parent rows.
GROUP_COMPUTED_DERIVATIONS = frozenset(
    {
        Derivation.AGGREGATE,
        Derivation.WINDOW,
        Derivation.UNNEST,
        Derivation.RECURSIVE,
    }
)


def join_preserves_left_rows(join: Join) -> bool:
    """A lookup join: INNER/LEFT onto a side whose whole grain the join keys
    cover adds no rows to the left stream."""
    join_type = join.join_type
    right = join.right.source if isinstance(join.right, (CTE, UnionCTE)) else join.right
    if join_type not in (JoinType.INNER, JoinType.LEFT_OUTER):
        return False
    right_grain = set(right.grain.components)
    if not right_grain:
        return True
    return right_grain <= equivalent_addresses(_right_join_keys(join))


def _only_lookup_joins(joins: Iterable[SourceJoin | UnnestJoin]) -> bool:
    return all(
        isinstance(join, Join) and join_preserves_left_rows(join) for join in joins
    )


def _folded_past_null_key(source: QueryDatasource) -> bool:
    """`source` groups by a key its declared grain dropped as determined
    (`region` under `city`), which it is only where the grain is not NULL: the
    regions of no city are a row each."""
    grain = source.grain.components
    if not any(c.address in grain for c in source.nullable_concepts):
        return False
    return any(
        c.purpose == Purpose.KEY and c.address not in grain
        for c in source.output_concepts
    )


def unique_at_declared_grain(source: GrainSource) -> bool:
    """Whether ``source`` emits at most one row per its own declared grain.

    A datasource's ``grain(...)`` is a uniqueness contract, and a GROUP
    re-establishes uniqueness (`_folded_past_null_key` aside). Everything else
    passes its inputs' rows through, so it only holds the contract when every
    row-feeding input is itself unique at a grain the declaration already
    covers: a projection
    over a finer-grained input declares the grain it is heading for, not one
    it has reached, and a UNION stack concatenates its arms so a key in two
    arms arrives twice. Lookup joins neither add rows nor need their grain
    covered. A rowset boundary renames its body's keys, so a handle in the
    declaration covers the content it shows."""
    if isinstance(source, BuildDatasource):
        return True
    if source.source_type == SourceType.GROUP:
        return not _folded_past_null_key(source)
    if source.source_type == SourceType.UNION:
        return False
    if not _only_lookup_joins(source.joins):
        return False
    looked_up = joined_right_ids(source.joins)
    declared = set(source.grain.components) | _handle_contents(source)
    return all(
        unique_at_declared_grain(sub) and set(sub.grain.components) <= declared
        for sub in source.datasources
        if sub.identifier not in looked_up
    )


def _handle_contents(source: QueryDatasource) -> set[str]:
    declared = set(source.grain.components)
    return {
        address
        for c in source.output_concepts
        if c.address in declared and (content := handle_content(c)) is not None
        for address in content.all_spellings
    }


def rows_identity_at(
    root: GrainSource,
    joins: Iterable[SourceJoin | UnnestJoin],
    target_grain: BuildGrain,
) -> bool:
    """``root``'s rows, joined only to lookups, are already one per
    ``target_grain``: grouping them there keeps every row. An abstract grain
    is no grain: an ungrained source's keys need not be unique together."""
    return (
        not root.grain.abstract
        and unique_at_declared_grain(root)
        and set(root.grain.components) <= set(target_grain.components)
        and _only_lookup_joins(joins)
    )


def is_identity_group(
    datasets: Sequence[GrainSource],
    joins: list[SourceJoin | UnnestJoin],
    target_grain: BuildGrain,
    condition: BoolExpr | None,
    output_concepts: list[BuildConcept],
    rollup_concepts: list[BuildConcept],
) -> bool:
    """Grouping these joined sources to ``target_grain`` would keep every
    row: one row-feeding root, already unique at a grain the target covers,
    joined only to lookups, computing no aggregate of its own, under at most
    a scalar WHERE."""
    if rollup_concepts:
        return False
    right_ids = joined_right_ids(joins)
    roots = [source for source in datasets if source.identifier not in right_ids]
    if len(roots) != 1:
        return False
    if not rows_identity_at(roots[0], joins, target_grain):
        return False
    supplied = {
        concept.address for source in datasets for concept in source.output_concepts
    }
    if any(
        concept.derivation in GROUP_COMPUTED_DERIVATIONS
        and concept.address not in supplied
        for concept in output_concepts
    ):
        return False
    return condition is None or is_scalar_condition(condition, materialized=supplied)


def calculate_joined_pregrain(
    final_datasets: Sequence[GrainSource],
    joins: list[SourceJoin | UnnestJoin],
    grain: BuildGrain,
    environment: BuildEnvironment,
) -> BuildGrain:
    cardinality_preserved = {
        join.right.identifier
        for join in joins
        if isinstance(join, Join)
        and _join_right_grain_can_be_omitted(join, grain, environment)
    }
    output = BuildGrain()
    for source in final_datasets:
        if source.identifier in cardinality_preserved:
            continue
        output += source.effective_grain
    return output


def grain_satisfied_by_pregrain(
    pregrain: BuildGrain,
    grain: BuildGrain,
    environment: BuildEnvironment,
) -> bool:
    # The grain, its rowset source grain and their pseudonyms: a MULTISELECT
    # align identity covers its source keys, else a pregrain carrying them
    # looks like extra grain.
    coverage = _grain_coverage_addresses(grain, environment)
    if pregrain.components.issubset(coverage):
        return True
    # FD closure: a pregrain component the grain functionally determines is
    # constant within each group, so grouping by {grain, component} reduces
    # to {grain} and the pregrain is satisfied without regrouping.
    graph = environment.domain_graph
    if not graph.fd_edges:
        return False
    return all(
        graph.determines(coverage, component)
        for component in pregrain.components - coverage
    )


def determined_past_nulls(
    environment: BuildEnvironment,
    coverage: set[str],
    nullable: set[str],
    components: Iterable[str],
) -> bool:
    """Every component is covered, or determined by covered columns non-null
    on every row (`nullable` spelled every way, as `equivalent_addresses`: a
    key NULL on some row is NULL there under every one of its spellings)."""
    closure = joined_fd_closure(environment, coverage - nullable)
    return all(
        component in coverage or component in closure for component in components
    )


def rows_unique_at_outputs(
    joined: BuildGrain,
    outputs: list[BuildConcept],
    nullable: Iterable[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """The joined rows are already one per output row: every row identity the
    stream carries is projected, or determined by projected columns non-null
    on every row. `joined` is the UNFOLDED union of the sources' grains: the
    key-hierarchy fold (`user.id` under `id`) holds only where the key is
    present, and after `users LEFT items FULL products` it is padded."""
    return determined_past_nulls(
        environment,
        equivalent_addresses(outputs),
        equivalent_addresses(nullable),
        joined.components,
    )


def condition_key_grain(
    condition: BoolExpr | None,
    environment: BuildEnvironment,
) -> BuildGrain:
    if condition is None:
        return BuildGrain()
    return BuildGrain(
        components={
            address
            for address in non_null_proofs(condition)
            if environment.concepts[address].purpose == Purpose.KEY
        }
    )


def has_condition_key_outside_grain(
    condition: BoolExpr | None,
    grain: BuildGrain,
    environment: BuildEnvironment,
) -> bool:
    """A WHERE on a key the grain neither contains nor functionally determines
    reaches that key through a finer relation, so the merge must regroup. A key
    the grain determines (`city` under a `tree_id` grain) is constant per
    output row: the filter only removes rows and adds no grain."""
    condition_grain = condition_key_grain(condition, environment)
    if not condition_grain.components:
        return False
    return not grain_satisfied_by_pregrain(condition_grain, grain, environment)


def grain_claim_unheld(
    outputs: list[BuildConcept],
    parent_grain: set[str],
    parent_outputs: set[str],
    environment: BuildEnvironment,
) -> bool:
    """Whether a projection of `outputs` off a parent at `parent_grain` claims
    a grain the parent's rows do not hold, with nothing to widen back to."""
    if (
        not parent_grain
        or parent_grain.issubset({c.address for c in outputs})
        or parent_grain.issubset(parent_outputs)
    ):
        return False
    claimed = BuildGrain.from_concepts(outputs).components
    return not all(
        component in claimed or strict_fd_determines(environment, claimed, component)
        for component in parent_grain
    )
