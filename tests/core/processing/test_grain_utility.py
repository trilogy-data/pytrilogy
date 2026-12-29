"""Unit coverage for the private helpers in ``grain_utility``.

These exercise the type-narrowing guards and edge branches that aren't
naturally hit by the higher-level merge-node tests, so we get full coverage
without contriving end-to-end queries.
"""

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    FunctionType,
    JoinType,
    Modifier,
    Purpose,
    SourceType,
)
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildComparison
from trilogy.core.models.build.datasource import BuildColumnAssignment, BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.core import DataType
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.grain_utility import (
    _join_left_keys_covered_by_grain,
    _join_right_preserves_cardinality,
    _left_join_addresses,
    anti_join_preserved_grain,
    is_identity_group,
    unique_at_declared_grain,
)
from trilogy.core.processing.join_proofs import JoinProofs, downgrade_join_for_proofs
from trilogy.core.processing.join_type_narrowing import narrow_join_types
from trilogy.core.processing.utility import join_sequence, keep_planned_join_types


def test_anti_join_preserves_retained_side_grain():
    customer_id = _concept("customer_id")
    order_id = _concept("order_id")
    customer = _datasource(
        "customer", [customer_id], BuildGrain(components={customer_id.address})
    )
    orders = _datasource(
        "orders", [order_id], BuildGrain(components={order_id.address})
    )
    join = Join(
        right=orders,
        join_type=JoinType.LEFT_OUTER,
        concepts=[],
    )
    condition = BuildComparison(
        left=order_id,
        operator=ComparisonOperator.IS,
        right=MagicConstants.NULL,
    )

    assert anti_join_preserved_grain([customer, orders], [join], condition) == (
        customer.effective_grain
    )

    orders.columns[0].modifiers.add(Modifier.NULLABLE)
    assert anti_join_preserved_grain([customer, orders], [join], condition) is None


def _concept(
    name: str,
    *,
    purpose: Purpose = Purpose.KEY,
    derivation: Derivation = Derivation.ROOT,
    keys: set[str] | None = None,
) -> BuildConcept:
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=DataType.STRING,
        purpose=purpose,
        build_is_aggregate=False,
        derivation=derivation,
        namespace="test",
        grain=BuildGrain(),
        keys=keys,
        pseudonyms=set(),
    )


def _datasource(
    name: str,
    concepts: list[BuildConcept],
    grain: BuildGrain | None = None,
) -> BuildDatasource:
    return BuildDatasource(
        name=name,
        columns=[BuildColumnAssignment(alias=c.name, concept=c) for c in concepts],
        address=name,
        namespace="test",
        grain=grain if grain is not None else BuildGrain(),
    )


def _unnest_join() -> UnnestJoin:
    return UnnestJoin(
        concepts=[],
        parent=BuildFunction(
            operator=FunctionType.UNNEST,
            arguments=[],
            output_data_type=DataType.STRING,
            output_purpose=Purpose.PROPERTY,
            arg_count=0,
        ),
        alias="unnest_test",
    )


def test_multiselect_join_key_covers_grain_through_its_keys():
    """A multiselect join key whose ``keys`` are a superset of the right grain
    covers it even when the key's own address is not in the grain."""
    a = _concept("a")
    multiselect_concept = _concept(
        "ms",
        purpose=Purpose.PROPERTY,
        derivation=Derivation.MULTISELECT,
        keys={"test.a", "test.b"},
    )
    no_overlap = _concept(
        "ms_other",
        purpose=Purpose.PROPERTY,
        derivation=Derivation.MULTISELECT,
        keys={"test.x"},
    )
    right = _datasource(
        "r",
        [a, multiselect_concept, no_overlap],
        grain=BuildGrain(components={a.address}),
    )
    join = Join(
        right=right, join_type=JoinType.LEFT_OUTER, concepts=[multiselect_concept]
    )
    assert _join_right_preserves_cardinality(join, BuildEnvironment()) is True

    join = Join(right=right, join_type=JoinType.LEFT_OUTER, concepts=[no_overlap])
    assert _join_right_preserves_cardinality(join, BuildEnvironment()) is False


def test_join_key_must_cover_the_whole_right_grain():
    """A key that is one of several grain components admits many right rows
    per key value; only a grain the keys cover entirely preserves
    cardinality."""
    a = _concept("a")
    q = _concept("q")
    whole = _datasource("r", [a], grain=BuildGrain(components={a.address}))
    join = Join(right=whole, join_type=JoinType.LEFT_OUTER, concepts=[a])
    assert _join_right_preserves_cardinality(join, BuildEnvironment()) is True
    partial = _datasource(
        "r2", [a, q], grain=BuildGrain(components={a.address, q.address})
    )
    join = Join(right=partial, join_type=JoinType.LEFT_OUTER, concepts=[a])
    assert _join_right_preserves_cardinality(join, BuildEnvironment()) is False


def test_join_right_preserves_cardinality_unnest_join_returns_false():
    """Type-narrowing guard: UnnestJoin can't preserve right cardinality."""
    assert (
        _join_right_preserves_cardinality(_unnest_join(), BuildEnvironment()) is False
    )


def test_join_right_preserves_cardinality_abstract_right_grain():
    """When right_datasource has no grain components and no key outputs, the
    abstract-grain branch returns True without inspecting join keys."""
    k = _concept(
        "k", purpose=Purpose.PROPERTY
    )  # PROPERTY so effective_grain stays empty
    right = _datasource("r", [k])
    join = Join(
        right=right,
        join_type=JoinType.LEFT_OUTER,
        concepts=[k],
    )
    assert _join_right_preserves_cardinality(join, BuildEnvironment()) is True


def test_join_right_preserves_cardinality_fd_determined_grain():
    """The join key functionally determines the right grain component (FD
    edge in the domain graph) — at most one right row per key tuple, so
    cardinality is preserved even though the grain key is not a join key."""
    from trilogy.core.domain_edges import FDEdge

    # `a` is a non-key attribute on the right side, so it neither enters the
    # effective grain nor overlaps it — only the FD can prove preservation
    a = _concept("a", purpose=Purpose.PROPERTY)
    b = _concept("b")
    right = _datasource("r", [a, b], grain=BuildGrain(components={b.address}))
    join = Join(
        right=right,
        join_type=JoinType.LEFT_OUTER,
        concepts=[a],
    )
    env = BuildEnvironment()
    assert _join_right_preserves_cardinality(join, env) is False
    env.domain_graph.add_fd(
        FDEdge(determinants=frozenset({a.address}), dependent=b.address)
    )
    assert _join_right_preserves_cardinality(join, env) is True


def test_grain_satisfied_by_pregrain_fd_reduces_group():
    """A pregrain component the grain functionally determines is constant
    within each group — {a, b} with a → b reduces to {a}, satisfied without
    a regroup."""
    from trilogy.core.domain_edges import FDEdge
    from trilogy.core.processing.grain_utility import grain_satisfied_by_pregrain

    a = _concept("a")
    b = _concept("b")
    env = BuildEnvironment()
    env.concepts[a.address] = a
    env.concepts[b.address] = b
    pregrain = BuildGrain(components={a.address, b.address})
    grain = BuildGrain(components={a.address})
    assert grain_satisfied_by_pregrain(pregrain, grain, env) is False
    env.domain_graph.add_fd(
        FDEdge(determinants=frozenset({a.address}), dependent=b.address)
    )
    assert grain_satisfied_by_pregrain(pregrain, grain, env) is True


def test_join_left_keys_covered_by_grain_unnest_join_returns_false():
    """Mirror guard for the left-keys helper."""
    assert (
        _join_left_keys_covered_by_grain(
            _unnest_join(),
            BuildGrain(),
            environment=None,  # type: ignore[arg-type]
        )
        is False
    )


def test_join_left_keys_covered_by_grain_no_pairs_no_concepts():
    """Defensive else-branch: when both concept_pairs and concepts end up empty,
    fall through to False."""
    k = _concept("k", purpose=Purpose.PROPERTY)
    right = _datasource("r", [k])
    join = Join(
        right=right,
        join_type=JoinType.LEFT_OUTER,
        concepts=[],
    )
    join.pairs = None
    join.concepts = None
    assert (
        _join_left_keys_covered_by_grain(
            join,
            BuildGrain(),
            environment=None,  # type: ignore[arg-type]
        )
        is False
    )


def test_left_join_addresses_no_pairs_no_left_datasource():
    """When left_datasource is None and no concept_pairs, fall back to all
    addresses across non-right final_datasets."""
    a = _concept("a", purpose=Purpose.PROPERTY)
    b = _concept("b", purpose=Purpose.PROPERTY)
    left = _datasource("left", [a])
    right = _datasource("right", [b])

    join = Join(
        right=right,
        join_type=JoinType.LEFT_OUTER,
        concepts=[],
    )
    join.pairs = None
    addresses = _left_join_addresses(join, [left, right])
    assert addresses == {a.address}


def test_narrow_join_types_unnest_join_no_op():
    """Narrowing an UnnestJoin must short-circuit cleanly."""
    join = _unnest_join()
    narrow_join_types([join], JoinProofs(proofs={"x"}, filtered_ids={"y"}), [])
    assert isinstance(join, UnnestJoin)


def _directional(join_type: JoinType) -> tuple[Join, list[BuildDatasource]]:
    k = _concept("k")
    a = _concept("a", purpose=Purpose.PROPERTY)
    b = _concept("b", purpose=Purpose.PROPERTY)
    left = _datasource("left", [k, a])
    right = _datasource("right", [k, b])
    join = Join(left=left, right=right, join_type=join_type, concepts=[k])
    return join, [left, right]


def test_a_directional_join_whose_padded_side_is_forced_is_inner():
    """A side a proof forces narrows a LEFT/RIGHT as it does a FULL: an
    earlier narrowing that made the FULL directional leaves the other side's
    proof to finish it."""
    for join_type, proof in (
        (JoinType.LEFT_OUTER, "test.b"),
        (JoinType.RIGHT_OUTER, "test.a"),
    ):
        join, datasets = _directional(join_type)
        downgrade_join_for_proofs(join, {proof}, datasets)
        assert join.join_type == JoinType.INNER, join_type


def test_a_directional_join_whose_kept_side_is_forced_stays_outer():
    for join_type, proof in (
        (JoinType.LEFT_OUTER, "test.a"),
        (JoinType.RIGHT_OUTER, "test.b"),
    ):
        join, datasets = _directional(join_type)
        downgrade_join_for_proofs(join, {proof}, datasets)
        assert join.join_type == join_type


def test_a_consumer_key_read_off_one_side_forces_the_side_complete_on_it():
    """A consumer's join drops a row NULL on the key the merge rendered off
    the left alone, and a non-null key has a match on a right complete on it."""
    join, datasets = _directional(JoinType.LEFT_OUTER)
    downgrade_join_for_proofs(
        join,
        set(),
        datasets,
        key_proofs={"test.k"},
        key_sources={"test.k": datasets[0].identifier},
    )
    assert join.join_type == JoinType.INNER


def test_a_consumer_key_read_coalesced_forces_no_side():
    join, datasets = _directional(JoinType.LEFT_OUTER)
    downgrade_join_for_proofs(join, set(), datasets, key_proofs={"test.k"})
    assert join.join_type == JoinType.LEFT_OUTER


def test_a_join_keeps_its_planned_type_where_it_now_keeps_more():
    """A RIGHT planned INNER returns to INNER; a LEFT planned FULL keeps the
    LEFT, which keeps nothing the FULL did not."""
    for now, planned, kept in (
        (JoinType.RIGHT_OUTER, JoinType.INNER, JoinType.INNER),
        (JoinType.RIGHT_OUTER, JoinType.LEFT_OUTER, JoinType.LEFT_OUTER),
        (JoinType.LEFT_OUTER, JoinType.FULL, JoinType.LEFT_OUTER),
    ):
        join, datasets = _directional(planned)
        ids = [d.identifier for d in datasets]
        sequence = join_sequence([join], ids)
        assert sequence is not None
        join.join_type = now
        keep_planned_join_types([join], ids, sequence)
        assert join.join_type == kept, (now, planned)


def test_a_join_pairing_other_parents_keeps_its_type():
    join, datasets = _directional(JoinType.INNER)
    sequence = join_sequence([join], [d.identifier for d in datasets])
    assert sequence is not None
    join.join_type = JoinType.RIGHT_OUTER
    keep_planned_join_types(
        [join], [d.identifier for d in reversed(datasets)], sequence
    )
    assert join.join_type == JoinType.RIGHT_OUTER


def test_a_join_reading_no_parent_has_no_sequence():
    join, datasets = _directional(JoinType.INNER)
    assert join_sequence([join], [datasets[0].identifier]) is None


def _scan(columns, datasource, grain, source_type=SourceType.SELECT):
    return QueryDatasource(
        input_concepts=columns,
        output_concepts=columns,
        datasources=[datasource],
        grain=grain,
        joins=[],
        source_map={column.address: {datasource} for column in columns},
        source_type=source_type,
    )


def test_identity_group_over_unique_datasource(test_environment: Environment):
    env = test_environment.materialize_for_select()
    datasource = next(iter(env.datasources.values()))
    columns = [column.concept for column in datasource.columns]
    assert is_identity_group([datasource], [], datasource.grain, None, columns, [])
    assert is_identity_group([datasource], [], BuildGrain(), None, columns, []) is False


def test_identity_group_rejects_projection_over_finer_grain(
    test_environment: Environment,
):
    env = test_environment.materialize_for_select()
    datasource = next(iter(env.datasources.values()))
    columns = [column.concept for column in datasource.columns]
    coarse = BuildGrain(components={columns[0].address})
    fine = BuildGrain(components={column.address for column in columns})
    scan = _scan(columns, datasource, fine, SourceType.GROUP)
    projection = _scan(columns, scan, coarse)
    assert unique_at_declared_grain(scan) is True
    assert unique_at_declared_grain(projection) is False
    assert is_identity_group([projection], [], coarse, None, columns, []) is False


def test_group_past_a_null_key_is_not_unique_at_the_key_alone():
    city, region = _concept("city"), _concept("region")
    trees = _datasource("trees", [city, region])
    group = _scan(
        [city, region],
        trees,
        BuildGrain(components={city.address}),
        SourceType.GROUP,
    )
    assert unique_at_declared_grain(group) is True
    group.nullable_concepts = [city]
    assert unique_at_declared_grain(group) is False


def test_identity_group_rejects_union_stack_and_aggregates(
    test_environment: Environment,
):
    env = test_environment.materialize_for_select()
    datasource = next(iter(env.datasources.values()))
    columns = [column.concept for column in datasource.columns]
    stack = _scan(columns, datasource, datasource.grain, SourceType.UNION)
    assert unique_at_declared_grain(stack) is False
    assert is_identity_group([stack], [], datasource.grain, None, columns, []) is False
    total = _concept("total", purpose=Purpose.METRIC, derivation=Derivation.AGGREGATE)
    assert (
        is_identity_group(
            [datasource], [], datasource.grain, None, columns + [total], []
        )
        is False
    )


def test_grain_satisfied_by_pregrain_rowset_aggregate_handle_covers_its_grain():
    """A rowset handle over an aggregate anchors rows at the handle's grain
    exactly as the aggregate would: selecting `rs.total` (by `rs.k`) beside
    rows keyed `rs.k` needs no regroup even with `rs.k` unprojected."""
    from typing import cast

    from trilogy.core.models.author.lineage import SelectLineage
    from trilogy.core.models.build.lineage import BuildRowsetItem, BuildRowsetLineage
    from trilogy.core.processing.grain_utility import grain_satisfied_by_pregrain

    key = _concept("rs.k")
    body_total = _concept(
        "total", purpose=Purpose.METRIC, derivation=Derivation.AGGREGATE
    )
    body_total.build_is_aggregate = True
    handle = _concept("rs.total", purpose=Purpose.METRIC, derivation=Derivation.ROWSET)
    handle.grain = BuildGrain(components={key.address})
    handle.lineage = BuildRowsetItem(
        content=body_total,
        rowset=BuildRowsetLineage(
            name="rs",
            derived_concepts=[handle.address],
            select=cast(SelectLineage, None),
        ),
    )
    env = BuildEnvironment()
    for c in (key, body_total, handle):
        env.concepts[c.address] = c
    pregrain = BuildGrain(components={key.address})
    assert grain_satisfied_by_pregrain(
        pregrain, BuildGrain(components={handle.address}), env
    )
    handle.lineage = None
    assert not grain_satisfied_by_pregrain(
        pregrain, BuildGrain(components={handle.address}), env
    )
