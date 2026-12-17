import pytest

from tests.helpers.models import CUSTOMERS_DERIVED
from trilogy import Environment
from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    JoinType,
    Purpose,
    SourceType,
)
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildComparison, BuildConditional
from trilogy.core.models.build.datasource import BuildColumnAssignment, BuildDatasource
from trilogy.core.models.core import DataType
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import ConceptPair
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.join_key_carries import key_providers
from trilogy.core.processing.join_key_twins import (
    _determined_within,
    _equated_on,
    _group_rows,
    _inner_shape,
    _matched_kept,
    _merged_rows,
    _null_rejecting,
    _one_value_set,
    _regroups_own_rows,
)
from trilogy.core.processing.join_sides import (
    _row_tables,
    _total_input,
)

CITY, SPECIES = "local.city", "local.species"


def _concept(address: str) -> BuildConcept:
    namespace, name = address.split(".")
    return BuildConcept(
        name=name,
        canonical_name=name,
        namespace=namespace,
        datatype=DataType.STRING,
        purpose=Purpose.KEY,
        build_is_aggregate=False,
        grain=BuildGrain(components=set()),
    )


def _table(name: str, addresses: list[str]) -> BuildDatasource:
    return BuildDatasource(
        name=name,
        columns=[
            BuildColumnAssignment(alias=a.split(".")[1], concept=_concept(a))
            for a in addresses
        ],
        address=name,
        grain=BuildGrain(),
    )


def _merge(join_type: JoinType, **matched: bool) -> QueryDatasource:
    trees = _table("trees", [CITY, SPECIES])
    enrichment = _table("enrichment", [SPECIES])
    return QueryDatasource(
        input_concepts=[],
        output_concepts=[_concept(CITY), _concept(SPECIES)],
        datasources=[trees, enrichment],
        source_map={CITY: {trees}, SPECIES: {trees, enrichment}},
        grain=BuildGrain(),
        joins=[
            Join(
                left=trees,
                right=enrichment,
                join_type=join_type,
                pairs=[
                    ConceptPair(
                        left=_concept(SPECIES), right=_concept(SPECIES), node=trees
                    )
                ],
                **matched,
            )
        ],
        source_type=SourceType.SELECT,
    )


def test_an_inner_join_with_both_sides_matched_equates_its_key():
    merge = _merge(JoinType.INNER, matched_left=True, matched_right=True)
    assert _one_value_set(merge, _concept(SPECIES)) == {"trees", "enrichment"}
    assert _one_value_set(merge, _concept(CITY)) == {"trees"}


def test_an_inner_join_thinning_one_side_keeps_the_others_values():
    merge = _merge(JoinType.INNER, matched_left=True)
    assert _one_value_set(merge, _concept(SPECIES)) == {"trees"}
    assert _one_value_set(merge, _concept(CITY)) == {"trees"}


def test_an_inner_join_that_may_drop_rows_of_both_proves_nothing():
    merge = _merge(JoinType.INNER)
    assert _one_value_set(merge, _concept(SPECIES)) == frozenset()
    assert _one_value_set(merge, _concept(CITY)) == frozenset()


def test_an_outer_join_keeps_rows_but_equates_nothing():
    assert _one_value_set(_merge(JoinType.FULL), _concept(SPECIES)) == frozenset()
    assert _one_value_set(_merge(JoinType.FULL), _concept(CITY)) == {"trees"}
    assert _one_value_set(_merge(JoinType.LEFT_OUTER), _concept(SPECIES)) == frozenset()


def test_a_merge_dropping_every_binder_is_the_computed_provider():
    merge = _merge(JoinType.INNER)
    assert key_providers(merge, CITY) == frozenset()
    assert key_providers(merge, CITY, computed=True) == {merge.identifier}
    kept = _merge(JoinType.INNER, matched_left=True)
    assert key_providers(kept, CITY, computed=True) == {"trees"}


def test_a_derived_key_is_one_value_set_at_its_source():
    merge = _merge(JoinType.INNER)
    merge.output_concepts.append(_concept("local.v0"))
    assert key_providers(merge, "local.v0", computed=True) == {merge.identifier}
    assert _one_value_set(merge, _concept("local.v0")) == {merge.identifier}


def _beside_set(existence: bool) -> QueryDatasource:
    trees = _table("trees", [CITY, SPECIES])
    gate = _table("gate", [CITY])
    return QueryDatasource(
        input_concepts=[],
        output_concepts=[_concept(CITY)],
        datasources=[trees, gate],
        source_map={CITY: {trees} | (set() if existence else {gate})},
        existence_source_map={"local.member": {gate}} if existence else {},
        grain=BuildGrain(),
        joins=[],
        source_type=SourceType.SELECT,
    )


def test_a_set_only_a_subselect_reads_binds_no_value():
    assert _one_value_set(_beside_set(True), _concept(CITY)) == {"trees"}
    assert _row_tables(_beside_set(True)) == {"trees"}
    assert _one_value_set(_beside_set(False), _concept(CITY)) == frozenset()
    assert _row_tables(_beside_set(False)) == {"trees", "gate"}


def test_rows_of_a_padded_side_hold_no_row_of_it():
    assert _row_tables(_merge(JoinType.INNER)) == {"trees", "enrichment"}
    assert _row_tables(_merge(JoinType.LEFT_OUTER)) == {"trees"}
    assert _row_tables(_merge(JoinType.FULL)) == frozenset()


def test_a_total_reads_its_table_bare_or_not_at_all():
    trees = _table("trees", [CITY])
    total = QueryDatasource(
        input_concepts=[],
        output_concepts=[_concept(CITY)],
        datasources=[trees],
        source_map={CITY: {trees}},
        grain=BuildGrain(),
        joins=[],
        source_type=SourceType.GROUP,
    )
    assert _total_input(total) == "trees"
    assert _total_input(_merge(JoinType.INNER)) is None


def _inner(left, right, key: str, **matched: bool) -> Join:
    pair = ConceptPair(left=_concept(key), right=_concept(key), node=left)
    return Join(
        left=left, right=right, join_type=JoinType.INNER, pairs=[pair], **matched
    )


def _over(source, source_type: SourceType, **kwargs) -> QueryDatasource:
    return QueryDatasource(
        input_concepts=[],
        output_concepts=list(source.output_concepts),
        datasources=[source],
        source_map={c.address: {source} for c in source.output_concepts},
        joins=[],
        source_type=source_type,
        **{"grain": BuildGrain(), **kwargs},
    )


GATE_ATOM = BuildComparison(
    left=_concept(CITY), right="A", operator=ComparisonOperator.EQ
)


def _gated(trees: BuildDatasource, gate: BuildDatasource, extra=()) -> QueryDatasource:
    """`trees` and `gate` joined on city, under the gate's filter."""
    rows = QueryDatasource(
        input_concepts=[],
        output_concepts=[_concept(CITY), _concept(SPECIES)],
        datasources=[trees, gate, *extra],
        source_map={CITY: {trees, gate}, SPECIES: {trees}},
        grain=BuildGrain(),
        joins=[_inner(trees, gate, CITY, matched_left=True)],
        source_type=SourceType.MERGE,
    )
    return _over(rows, SourceType.SELECT, condition=GATE_ATOM)


def _beside_its_group(filtered: bool, extra=()) -> QueryDatasource:
    """The gated rows' per-species group, joined back onto the rows."""
    trees = _table("trees", [CITY, SPECIES])
    gate = _table("gate", [CITY])
    group = _over(
        _gated(trees, gate, extra),
        SourceType.GROUP,
        grain=BuildGrain(components={SPECIES}),
    )
    stream = QueryDatasource(
        input_concepts=[],
        output_concepts=[_concept(CITY), _concept(SPECIES)],
        datasources=[trees, group, gate],
        source_map={CITY: {trees, gate}, SPECIES: {trees, group}},
        grain=BuildGrain(),
        joins=[
            _inner(trees, group, SPECIES),
            _inner(trees, gate, CITY, matched_left=True),
        ],
        source_type=SourceType.MERGE,
    )
    if not filtered:
        return stream
    return _over(stream, SourceType.SELECT, condition=GATE_ATOM)


def test_a_group_of_the_gated_rows_drops_only_rows_the_gate_drops():
    assert _one_value_set(_beside_its_group(True), _concept(SPECIES)) == {"trees"}
    assert _one_value_set(_beside_its_group(False), _concept(SPECIES)) == frozenset()


def test_a_group_of_other_rows_drops_rows_of_the_stream():
    other = [_table("enrichment", [SPECIES])]
    merged = _beside_its_group(True, other)
    assert _one_value_set(merged, _concept(SPECIES)) == frozenset()


def test_a_regroup_keeps_both_sides_only_under_its_filters():
    stream = _beside_its_group(False)
    join = stream.joins[0]
    assert isinstance(join, Join)
    assert _regroups_own_rows(stream, join, [GATE_ATOM])
    assert not _regroups_own_rows(stream, join, [])
    assert _matched_kept(stream, {join.right.identifier}) == {
        "trees",
        join.right.identifier,
    }


def test_a_group_past_a_limit_or_its_own_condition_reads_no_rows():
    trees, gate = _table("trees", [CITY, SPECIES]), _table("gate", [CITY])
    rows = _gated(trees, gate)
    grain = BuildGrain(components={SPECIES})
    assert _group_rows(_over(rows, SourceType.GROUP, grain=grain)) is not None
    limited = _over(_over(rows, SourceType.SELECT, limit=1), SourceType.GROUP)
    assert _group_rows(limited) is None
    having = _over(rows, SourceType.GROUP, grain=grain, condition=GATE_ATOM)
    assert _group_rows(having) is None


def test_an_outer_join_has_no_inner_shape():
    assert _inner_shape(_merge(JoinType.INNER).joins) is not None
    assert _inner_shape(_merge(JoinType.LEFT_OUTER).joins) is None


FORM = "local.tree_form"


def _beside_a_lookup(condition) -> QueryDatasource:
    """`trees` INNER a per-species lookup of `tree_form`, neither matched,
    under `condition`."""
    trees = _table("trees", [CITY, SPECIES])
    forms = _table("forms", [SPECIES, FORM])
    rows = QueryDatasource(
        input_concepts=[],
        output_concepts=[_concept(CITY), _concept(SPECIES), _concept(FORM)],
        datasources=[trees, forms],
        source_map={CITY: {trees}, SPECIES: {trees, forms}, FORM: {forms}},
        grain=BuildGrain(),
        joins=[_inner(trees, forms, SPECIES)],
        source_type=SourceType.MERGE,
    )
    return _over(rows, SourceType.SELECT, condition=condition)


def _form_is(operator: ComparisonOperator, right) -> BuildComparison:
    return BuildComparison(left=_concept(FORM), right=right, operator=operator)


def test_a_filter_rejecting_the_lookups_padding_keeps_the_rows_beside_it():
    gated = _beside_a_lookup(_form_is(ComparisonOperator.EQ, "x"))
    assert _one_value_set(gated, _concept(CITY)) == {"trees"}
    assert _one_value_set(gated, _concept(SPECIES)) == {"trees"}
    assert _one_value_set(gated, _concept(FORM)) == frozenset()


def test_a_filter_passing_a_null_or_reading_the_rows_keeps_nothing():
    nulls = _form_is(ComparisonOperator.IS, MagicConstants.NULL)
    assert _one_value_set(_beside_a_lookup(nulls), _concept(CITY)) == frozenset()
    either = BuildConditional(
        left=_form_is(ComparisonOperator.EQ, "x"),
        right=GATE_ATOM,
        operator=BooleanOperator.OR,
    )
    assert _one_value_set(_beside_a_lookup(either), _concept(CITY)) == frozenset()
    assert _one_value_set(_beside_a_lookup(GATE_ATOM), _concept(CITY)) == frozenset()


def _status_aggregates() -> dict[str, BuildConcept]:
    env = Environment()
    env.parse(
        CUSTOMERS_DERIVED
        + "auto n <- count(order_id) by status; auto s <- sum(amount) by status;"
        + "auto t <- count(order_id) by order_id, status;"
    )
    return env.materialize_for_select().concepts


@pytest.mark.parametrize(
    "name,operator,value,rejects",
    [
        ("n", ComparisonOperator.EQ, 1, True),
        ("n", ComparisonOperator.GT, 0, True),
        ("n", ComparisonOperator.EQ, 0, False),
        ("n", ComparisonOperator.GTE, 0, False),
        ("s", ComparisonOperator.EQ, 0, True),
    ],
)
def test_a_count_rejects_its_padding_only_where_zero_fails(
    name: str, operator: ComparisonOperator, value: int, rejects: bool
):
    atom = BuildComparison(
        left=_status_aggregates()[f"local.{name}"], right=value, operator=operator
    )
    assert _null_rejecting(atom) is rejects


def test_an_aggregate_by_the_rows_keys_is_determined_by_them():
    concepts = _status_aggregates()
    spelled = {"local.status": "c~local.status", "local.order_id": "c~local.order_id"}
    within = frozenset({"c~local.status", "c~local.customer_id"})
    assert _determined_within(concepts["local.n"], spelled, within)
    assert not _determined_within(concepts["local.t"], spelled, within)
    assert not _determined_within(concepts["local.amount"], spelled, within)


def _joined_to_gate(*later: Join | UnnestJoin) -> QueryDatasource:
    trees = _table("trees", [CITY, SPECIES])
    gate = _table("gate", [CITY])
    rows = _gated(trees, gate).datasources[0]
    assert isinstance(rows, QueryDatasource)
    rows.joins = [*rows.joins, *later]
    return rows


def test_a_merge_inner_joining_a_source_equates_it_with_its_partner():
    assert _equated_on(_joined_to_gate(), CITY, "gate") == {"trees", "gate"}
    assert _equated_on(_joined_to_gate(), SPECIES, "gate") == frozenset()
    assert _equated_on(_joined_to_gate(), CITY, "trees") == frozenset()


def test_a_join_padding_the_stream_after_it_equates_nothing():
    trees = _table("trees", [CITY, SPECIES])
    other = _table("other", [SPECIES])
    padding = Join(
        left=trees,
        right=other,
        join_type=JoinType.RIGHT_OUTER,
        pairs=[
            ConceptPair(left=_concept(SPECIES), right=_concept(SPECIES), node=trees)
        ],
    )
    unnest = UnnestJoin(concepts=[_concept(SPECIES)], parent=None)  # type: ignore[arg-type]
    assert _equated_on(_joined_to_gate(padding), CITY, "gate") == frozenset()
    assert _equated_on(_joined_to_gate(unnest), CITY, "gate") == frozenset()


def test_rows_read_off_a_merge_through_filters_and_groups():
    rows = _gated(_table("trees", [CITY, SPECIES]), _table("gate", [CITY]))
    group = _over(rows, SourceType.GROUP, grain=BuildGrain(components={SPECIES}))
    assert _merged_rows(group) is rows.datasources[0]
    assert _merged_rows(_over(group, SourceType.UNION)) is None
    assert _merged_rows(_table("trees", [CITY])) is None
