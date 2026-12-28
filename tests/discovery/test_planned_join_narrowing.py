"""Outer joins the planner narrows itself that only the optimizer's join
upgrade narrowed before (handoff 2.1 step 4): read off the planned
`QueryDatasource`, before any optimizer phase runs."""

import random
from decimal import Decimal
from pathlib import Path

import pytest

from tests.core.processing.test_keyed_class_beside_trees import MODEL as TREES_MODEL
from tests.core.processing.test_keyed_class_beside_trees import _statement
from tests.core.processing.test_v4_root_partition import _MODEL as ROOT_MODEL
from tests.core.processing.test_v4_root_partition import _REV, _REV_KEYS
from tests.discovery.test_dimension_chain_oracle_laws import UNFLOWN, _draw
from tests.discovery.test_oracle_sweep_laws import BASE as SWEEP_MODEL
from tests.discovery.test_rollup_resolution_laws import BASE as TREES_BASE
from tests.discovery.test_rollup_resolution_laws import SUMMARY as TREES_SUMMARY
from tests.discovery.test_summary_cover_laws import BASE as SUMMARY_BASE
from tests.discovery.test_summary_cover_laws import SUMMARY
from tests.engine.test_duckdb_partial_key_assembly import _FORKED as FORKED_MODEL
from tests.engine.test_grain_pin_unnest_merge_filter import MERGED_SPECIES
from tests.engine.test_grain_pin_unnest_merge_filter import MODEL as PIN_MODEL
from tests.engine.test_unmodelled_regions import (
    TWO_FACT_JOIN_DERIVED,
    TWO_FACT_JOIN_MATERIALIZED,
)
from tests.helpers.models import CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED
from tests.helpers.rows import twin_rows, twins
from tests.helpers.walk_order import flip_walk_spelling
from tests.join_matrix.test_filtered_rowset_anchor import MODEL as ANCHOR_MODEL
from tests.join_matrix.test_predrop_chain_narrowing import MODEL_MERGED_MEMBER
from tests.optimization.test_multihop_not_null_preserved import NULLABLE_FK_MODEL
from tests.optimization.test_null_rejection_laws import SPLIT
from tests.test_three_source_scoped_outer_join import (
    _CATALOG,
    _CUSTOMER,
    _ITEM,
    _STORE,
    _WEB,
    THREE_SOURCE_CHAINED,
)
from trilogy import Dialects, Environment
from trilogy.core.enums import JoinType
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.query_node import get_query_datasources

TPC_DS = Path(__file__).parents[1] / "modeling" / "tpc_ds_duckdb"
THREE_SOURCE_MODELS = {
    "item": _ITEM,
    "customer": _CUSTOMER,
    "store_sales": _STORE,
    "catalog_sales": _CATALOG,
    "web_sales": _WEB,
}


def _join_types(ds: QueryDatasource) -> list[tuple[str, JoinType]]:
    out = [
        (join.right.identifier, join.join_type)
        for join in ds.joins
        if isinstance(join, Join)
    ]
    for source in ds.datasources:
        if isinstance(source, QueryDatasource):
            out += _join_types(source)
    return out


def _env(model: str) -> Environment:
    env = Environment()
    env.parse(model)
    return env


def _joins(model: str, query: str) -> list[tuple[str, JoinType]]:
    env = _env(model)
    _, statements = env.parse(query)
    return _join_types(get_query_datasources(env, statements[-1]))


def _planned(model: str, query: str) -> set[JoinType]:
    return {jt for _, jt in _joins(model, query)}


def test_complete_bindings_of_a_nullable_key_join_inner():
    planned = _planned(
        NULLABLE_FK_MODEL,
        "select state, count(sale_id) as n where address_sk is not null;",
    )
    assert planned == {JoinType.INNER}
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(NULLABLE_FK_MODEL))
        .execute_query(
            "select state, count(sale_id) as n where address_sk is not null"
            " order by state;"
        )
        .fetchall()
    )
    assert rows == [("CA", 1), ("NY", 1)]


def test_a_where_on_a_partial_column_one_side_alone_holds_narrows_it():
    assert _planned(SPLIT, "where ret_plus < 2 select order_id, item_id;") == {
        JoinType.INNER
    }


def test_a_flag_proof_reaches_through_the_merge_passing_the_flag():
    for model in (TWO_FACT_JOIN_DERIVED, TWO_FACT_JOIN_MATERIALIZED):
        planned = _joins(
            model, "select reason_class, count(ticket) as n where is_returned;"
        )
        sales_returns = [
            jt for right, jt in planned if right.startswith("returns_at_local_item_sk")
        ]
        assert sales_returns and set(sales_returns) == {JoinType.INNER}, planned


def test_a_where_read_off_one_of_a_relations_sibling_nodes_narrows_its_parent():
    query = _REV + " where r.rev > 4 and state = 'ca'" + _REV_KEYS
    users = [jt for right, jt in _joins(ROOT_MODEL, query) if right.startswith("users")]
    assert users and JoinType.FULL not in users, users
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(ROOT_MODEL))
        .execute_query(query)
        .fetchall()
    )
    assert [tuple(r) for r in rows] == [
        (1, 1, "ca", "acme", Decimal("5.0")),
        (1, 2, "ca", "zed", Decimal("7.0")),
    ]


def test_a_merged_key_is_not_null_proves_each_side_complete_on_it():
    planned = _joins(TREES_MODEL, _statement(["predicted"], "having"))
    trees = [jt for right, jt in planned if right.startswith("(enrichment")]
    assert trees and JoinType.FULL not in trees, planned


def test_a_pinned_value_proves_its_anchor():
    planned = _planned(
        PIN_MODEL + MERGED_SPECIES,
        "select upper(species) as s, tree_id where bucket = 'Same' order by s;",
    )
    assert JoinType.FULL not in planned, planned


def test_twin_aggregates_of_one_stream_through_an_equating_join():
    planned = _planned(
        SWEEP_MODEL,
        "select city, tree_form, sum(max(height) by city, species) as v0, "
        "sum(height ? (city = 'A' and city in ('B'))) as v1, "
        "min(height ? (sum(height) by city - max(height) by tree_form < 0 "
        "and sum(height) by city = count_distinct(tag) by species)) as v2 "
        "where not (height is not null) having tree_form = 'linden';",
    )
    assert JoinType.FULL not in planned, planned


def test_twin_aggregates_of_a_key_their_shared_stream_computes():
    query = (
        "select city, species ? max(height) by city > 5 as v0, "
        "sum(height) by v0 as v2, count(tree_id) as v3"
    )
    assert _planned(SWEEP_MODEL, query + ";") == {JoinType.INNER}
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query + " order by city, v0;")
        .fetchall()
    )
    assert rows == [("A", None, 8, 4), ("B", "Acer", 7, 1), ("B", "Tilia", 2, 1)]


def test_a_join_onto_lefts_an_inner_equated_reads_its_lead_left():
    query = (
        "select city, tag, species ? max(height) by city > 5 as v0, "
        "sum(height) by city, v0 as a, sum(height) by v0, tag as b"
    )
    assert _planned(SWEEP_MODEL, query + ";") == {JoinType.INNER}
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query + " order by city, tag;")
        .fetchall()
    )
    assert rows == [
        ("A", "x", None, 8, 8),
        ("A", "y", None, 8, None),
        ("B", "x", "Tilia", 2, 2),
        ("B", "y", "Acer", 7, 7),
    ]


def test_a_split_key_gate_pairs_inner_with_the_totals_it_gates():
    query = (
        "select city, species, count(tree_id) by species as v0, "
        "count(tree_id) by city as v1 where max(height) by city, species < 7"
    )
    assert _planned(SWEEP_MODEL, query + ";") == {JoinType.INNER}
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query + " order by city, species;")
        .fetchall()
    )
    assert rows == [("A", "Acer", 2, 3), ("A", "Quercus", 1, 3), ("B", "Tilia", 1, 1)]


def test_a_split_key_gate_an_inner_equated_with_the_rows_witnesses_the_key():
    query = (
        "select city, tree_form, count(tree_id) by tree_form as v0, "
        "count(tree_id) by city as v1 where min(height) by city, species != 7"
    )
    city_totals = [
        jt
        for ident, jt in _joins(SWEEP_MODEL, query + ";")
        if ident.endswith("grouped_by_local.city_at_local_city")
    ]
    assert city_totals == [JoinType.INNER]
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query + " order by city, tree_form;")
        .fetchall()
    )
    assert rows == [("A", "broadleaf", 3, 3), ("B", "linden", 1, 1)]


def test_twins_of_one_stream_each_beside_the_total_over_it():
    query = (
        "select species, max(height) by tree_form as a, count(tree_id) by tree_form as b "
        "where count_distinct(tag) by * > 1"
    )
    assert _planned(SWEEP_MODEL, query + ";") == {JoinType.INNER}
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query + " order by species;")
        .fetchall()
    )
    assert rows == [
        ("Acer", 7, 4),
        ("Quercus", 7, 4),
        ("Tilia", 2, 1),
        ("Ulmus", None, 1),
    ]


def test_twins_of_one_stream_beside_the_set_its_filter_reads():
    query = (
        "select city, tree_form, count(tree_id) as v0, max(height) as v1, "
        "max(min(height) by city, species) / (count(tree_id) - 1) as v2 "
        "where not (city in (city ? min(height) by city != 3))"
    )
    assert _planned(SWEEP_MODEL, query + ";") == {JoinType.INNER}
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query + " order by tree_form nulls last;")
        .fetchall()
    )
    assert rows == [("A", "broadleaf", 3, 5, 2.5), ("A", None, 1, None, None)]


def test_a_side_covered_on_the_rights_grain_pairs_inner_past_a_key_it_prunes():
    """Items pair orders on `(order_id, user_id)`; `user_id` is `~` on both
    and covers neither way, but the ON keeps only the orders grain."""
    query = "select order_id, product_id, total_pair_cost"
    orders = [
        jt
        for right, jt in _joins(FORKED_MODEL, query + ";")
        if right.startswith("orders")
    ]
    assert orders == [JoinType.INNER]
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(FORKED_MODEL))
        .execute_query(query + " order by order_id nulls last, product_id;")
        .fetchall()
    )
    assert rows == [
        (100, 10, 100),
        (100, 20, 150),
        (101, 10, 120),
        (102, 20, 210),
        (None, 30, None),
    ]


def test_a_split_key_gate_by_the_rows_keys_pairs_inner_with_its_totals():
    """Law `spellings[11884]`: each filtered total's gate reads an aggregate
    by `species`, or by `(city, tree_form)`, keys of the rows beside it, so
    the walk narrows both joins as it types them."""
    query = (
        "select tree_id, max(height) by city, tree_form as v0 "
        "where sum(height) by species < 30 having count_distinct(tag) by species = 1 "
        "or max(height) by city, tree_form > 1"
    )
    assert _planned(SWEEP_MODEL, query + ";") == {JoinType.INNER}
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query + " order by tree_id;")
        .fetchall()
    )
    assert rows == [("a1", 5), ("a2", 5), ("a3", 5), ("b1", 7), ("b2", 2)]


def test_a_relation_rollup_lookup_pairs_as_the_walk_types_it():
    """The FULL a merged relation key's pairs join on is the walk's to infer,
    not a force on the summary's own lookup."""
    query = "select bucket, biome, count(tree_id) as n"
    lookups = [
        jt
        for right, jt in _joins(SUMMARY_BASE + SUMMARY, query + ";")
        if right.startswith("enrichment")
    ]
    assert lookups == [JoinType.INNER]
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SUMMARY_BASE + SUMMARY))
        .execute_query(query + " order by bucket nulls last, biome;")
        .fetchall()
    )
    assert rows == [
        ("Introduced", "desert", 2),
        ("Native", "forest", 4),
        (None, "forest", 1),
    ]


def test_a_widened_lookup_takes_back_its_covered_type_under_the_where():
    """q64: each dimension the `agg_99` arm joins is covered by it, so the
    walk types the join to keep only the dimension's rows (RIGHT), widened to
    FULL past the item lookup's padding. The WHERE on both arms' counts drops
    that padding and the dimension's own unmatched rows: neither side keeps a
    row, so the restored join is INNER, not the LEFT the optimizer narrowed."""
    env = Environment(working_path=TPC_DS)
    _, statements = env.parse((TPC_DS / "query64.preql").read_text())
    lookups = [
        jt
        for right, jt in _join_types(get_query_datasources(env, statements[-1]))
        if right.startswith(
            ("ss.store.", "ss.pos_address.", "ss.customer.current_address.")
        )
    ]
    assert lookups == [JoinType.INNER] * 3


def test_a_stream_of_lefts_each_covered_pairs_without_padding_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Walked web first, the chain `catalog ⊆ web ⊆ store` joins catalog LEFT
    onto web, then both onto store: every row is one of web's, which store
    covers, so the store join keeps only store's rows."""
    flip_walk_spelling(monkeypatch, "shape_flipped")
    for name, text in THREE_SOURCE_MODELS.items():
        (tmp_path / f"{name}.preql").write_text(text)
    env = Environment(working_path=tmp_path)
    _, statements = env.parse(THREE_SOURCE_CHAINED)
    planned = {jt for _, jt in _join_types(get_query_datasources(env, statements[-1]))}
    assert JoinType.FULL not in planned


def test_a_covered_lookup_past_a_thinned_left_keeps_none_of_its_own_rows():
    """The aircraft cover the `~` model table, but the RIGHT join to the
    flights dropped the aircraft no flight flew. A model only those name is
    no extension member, so the lookup joins LEFT, as the optimizer narrowed
    it, not FULL."""
    lookups = [
        jt
        for right, jt in _joins(
            UNFLOWN.format(model="~"), "select model_maker, count(id) as n;"
        )
        if right.startswith("aircraft_model")
    ]
    assert lookups == [JoinType.LEFT_OUTER]


def test_a_rowset_of_the_subset_sides_own_key_pairs_inner():
    """`members.mid` is `cust` under a filter, so the subset join's two
    directions resolve EQUAL: each side's rows have a partner. The `~` the
    `subset join` stamps on the sales scan speaks to the relation, not to the
    rows the scan holds, so the sales group still carries every `cust`."""
    planned = _planned(
        ANCHOR_MODEL,
        "rowset members <- select cust as mid where cust < 9;\n"
        "select cust, sum(amount) as total subset join cust = members.mid;",
    )
    assert planned == {JoinType.INNER}


def test_a_join_onto_a_left_joined_pair_reads_its_lead():
    """`dsup` is LEFT joined onto the complete `dim`, so the next ON's
    `coalesce(dim.k, dsup.k)` is `dim.k`: `dim` covering the `~k` fact
    decides the join, whatever `dsup` holds."""
    planned = _planned(MODEL_MERGED_MEMBER, "select k, dim_val, fact_val, sup_val;")
    assert planned == {JoinType.LEFT_OUTER}


HACKERNEWS = Path(__file__).parents[1] / "modeling" / "hackernews"


def test_a_gate_its_consumer_applies_pairs_inner_with_the_totals_it_gates():
    """The per-root count reads the posts the WHERE on the root's year and
    title passes; the root rows beside it are unfiltered, and a filter node
    above the merge applies that WHERE. Each root row passing it has a
    count, and each count is a root's, so the merge pairs them INNER."""
    env = Environment(working_path=HACKERNEWS)
    _, statements = env.parse((HACKERNEWS / "adhoc05.preql").read_text())
    planned = {jt for _, jt in _join_types(get_query_datasources(env, statements[-1]))}
    assert planned == {JoinType.INNER}


def test_a_filtered_group_pairs_inner_with_the_table_it_reads():
    """The per-species averages read the species off `enrichment` past the
    WHERE; the lookup of each species' `tree_form` reads every `enrichment`
    row. Each average's species is a lookup row, so it joins INNER."""
    query = (
        "select species, sum(height) by tree_form as v0, avg(height) as v1 "
        "where coalesce(tree_form, 'none') = 'none'"
    )
    assert _planned(SWEEP_MODEL, query + ";") == {JoinType.INNER}
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query + " order by species;")
        .fetchall()
    )
    assert rows == [("Ulmus", None, None)]


@pytest.mark.parametrize(
    "where",
    [
        "count(tree_id) by city > 2",
        "count_distinct(tag) by city >= 2 and coalesce(tree_form, 'none') = 'none'",
    ],
)
def test_a_group_of_the_gated_rows_beside_them_drops_no_row_the_gate_keeps(
    where: str,
):
    """`count(tree_id) by tree_form` reads the gated rows joined to their own
    per-species counts: a gated row's species is one the counts were grouped
    from, so that join drops only rows the gate drops, and its `tree_form`s
    are those of the gated rows `sum(height) by tree_form` reads. The two
    pair INNER, as do the species rows beside them."""
    query = (
        "select species, sum(height) by tree_form / count(tree_id) by tree_form "
        f"as v0, min(height) / count(tree_id) as v1 where {where}"
    )
    assert _planned(SWEEP_MODEL, query + ";") == {JoinType.INNER}


def test_a_group_of_the_gated_rows_beside_them_keeps_the_gated_rows():
    query = (
        "select species, sum(height) by tree_form / count(tree_id) by tree_form "
        "as v0, min(height) / count(tree_id) as v1 where count(tree_id) by city > 2 "
        "order by species;"
    )
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(query)
        .fetchall()
    )
    assert rows == [
        ("Acer", 8 / 3, 1.5),
        ("Quercus", 8 / 3, 5.0),
        ("Ulmus", None, None),
    ]


GATED_LOOKUP = (
    "select city, tree_form, sum(max(height) by city, species) / "
    "(max(height) - min(height)) as v1 where max(height) by city, species <= 10"
)


def test_a_lookup_beside_a_gated_group_pairs_inner_under_a_gate_on_the_group():
    """The per-`(city, species)` maxima the WHERE gates join the unfiltered
    lookup of each pair's `tree_form`; a lookup row with no maximum would hold
    a NULL one, which `<= 10` rejects. So that join drops no row the gate
    keeps, and the `(city, tree_form)` groups over each pair INNER."""
    assert _planned(SWEEP_MODEL, GATED_LOOKUP + ";") == {JoinType.INNER}


def test_a_gate_keeping_null_maxima_keeps_their_pairs():
    nullable = GATED_LOOKUP.replace("<= 10", "is null or species = 'Acer'")
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(nullable + " order by city, tree_form nulls last;")
        .fetchall()
    )
    assert rows == [
        ("A", "broadleaf", None),
        ("A", None, None),
        ("B", "broadleaf", None),
    ]


def test_a_lookup_beside_a_gated_group_keeps_the_gated_rows():
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(SWEEP_MODEL))
        .execute_query(GATED_LOOKUP + " order by city, tree_form;")
        .fetchall()
    )
    assert rows == [
        ("A", "broadleaf", 4.0),
        ("B", "broadleaf", None),
        ("B", "linden", None),
    ]


def test_a_reader_proving_a_key_covered_keeps_the_narrowing_its_other_keys_give():
    """Narrowed under the INNER on `id` and on `tail_num`, the merge below
    re-resolves the reader over it, which now proves `tail_num` covered and
    stops pairing on it. The INNER on `id` still rejects the same padding, so
    the merge keeps its narrowing (RIGHT, INNER) on `id` alone instead of
    planning FULL. The one LEFT is the statement's, from the tails onto the
    sums: a tail no flight names is a row of its own (`~tail_num`)."""
    text, _ = _draw(random.Random(204))
    query = "select airport_name, tail_num, sum(group(seats) by id) as s;"
    assert _planned(text, query) == {
        JoinType.RIGHT_OUTER,
        JoinType.INNER,
        JoinType.LEFT_OUTER,
    }


ABSENT_KEY_GATE = (
    "select customer_id, status, count(customer_id) by status as c "
    "where count({counted}) by status = 1;"
)


@pytest.mark.parametrize("model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED])
@pytest.mark.parametrize("counted", ["customer_id", "order_id"])
def test_a_count_gated_by_a_count_of_its_key_pairs_inner_with_the_rows(
    model: str, counted: str
):
    """`c` is grouped from the rows the gate keeps. The gate reads a count by
    `status`, a function of the rows' own key, and a count reads 0 on
    padding, which `= 1` rejects: a row with no `c` fails the WHERE anyway.
    Only the region's LEFT onto `orders` stays outer."""
    joins = _joins(model, ABSENT_KEY_GATE.format(counted=counted))
    assert {jt for right, jt in joins if not right.startswith("orders")} == {
        JoinType.INNER
    }


def test_a_count_gated_by_a_count_of_its_key_keeps_the_gated_rows():
    query = ABSENT_KEY_GATE.format(counted="order_id")
    assert twin_rows(*twins(CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED), query) == [
        (1, "in-transit", 2),
        (3, "in-transit", 2),
    ]


ROWS_GATED_ON_A_COUNT = (
    "select city, species, city ? city = 'B' as v0, "
    "min(count(tree_id) by city, species, v0) over (partition by city, v0) as v1 "
    "where max(height) by city, tree_form >= count(tree_id) by tree_form"
)


@pytest.mark.parametrize("model", [TREES_BASE, TREES_BASE + TREES_SUMMARY])
def test_rows_gated_on_a_count_pair_inner_with_the_count_they_joined(model: str):
    """The per-species counts are grouped from rows joined INNER, null-safely,
    onto the per-`tree_form` count, so each of their `tree_form`s, the NULL
    one included, is a key of it. The gate passes that count's 0 padding,
    yet the final merge's join onto it drops no row (filters law 326039)."""
    assert _planned(model, ROWS_GATED_ON_A_COUNT + ";") == {JoinType.INNER}


def test_rows_gated_on_a_count_keep_the_rows_the_gate_keeps():
    rows = (
        Dialects.DUCK_DB.default_executor(environment=_env(TREES_BASE))
        .execute_query(ROWS_GATED_ON_A_COUNT + " order by city, species;")
        .fetchall()
    )
    assert rows == [
        ("A", "Acer", None, 1),
        ("A", "Quercus", None, 1),
        ("B", "Acer", "B", 1),
        ("B", "Tilia", "B", 1),
    ]
