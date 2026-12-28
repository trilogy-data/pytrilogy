"""When a total and the rows beside it are planned in one graph
(`one_row_select._shared`): a test for each reason not to, and for the gate of
one-row values that is none."""

import pytest

from tests.discovery.test_oracle_scalars_laws import EXTRA
from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects

SALES = """
key sale int;
property sale.qty int;
key item int;
property item.price int;
property <*>.knob int;
datasource sales (sale: sale, item: ~?item, qty: qty) grain (sale)
query '''select * from (values (1, 1, 5), (2, 1, 7), (3, 2, 1), (4, null, 4))
    as sales(sale, item, qty)''';
datasource items (item: item, price: price) grain (item)
query '''select * from (values (1, 10), (2, 20), (3, 30)) as items(item, price)''';
root datasource knobs (knob: knob) query '''select 5 as knob''';
const fun <- 47;
"""


def _run(model: str, query: str) -> tuple[str, list[tuple]]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    sql = executor.generate_sql(query)[-1]
    rows = [tuple(r) for r in executor.execute_raw_sql(sql).fetchall()]
    return sql, sorted(rows, key=str)


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select price, sum(qty * price) by * as t;",
            [(10, 140), (20, 140), (30, 140)],
        ),
        (
            "select qty, sum(qty * price) by * as t;",
            [(1, 140), (4, 140), (5, 140), (7, 140)],
        ),
        (
            "where qty > 1 select qty, sum(qty * price) by * as t;",
            [(4, 120), (5, 120), (7, 120)],
        ),
        (
            "where qty > 100 select qty, sum(qty * price) by * as t;",
            [(None, None)],
        ),
    ],
)
def test_a_total_joining_another_table_is_planned_apart(query, expected):
    assert _run(SALES, query)[1] == expected


def test_summaries_answer_each_side_without_the_base_table():
    sql, rows = _run(
        BASE + SUMMARY,
        "select city, count(tree_id) by * as n where count(tree_id) by city < 3;",
    )
    assert rows == [("B", 2)]
    assert 'as "trees"' not in sql


def test_rows_of_filters_alone_are_not_joined_to_the_totals_scan():
    sql, rows = _run(
        SALES,
        "where sum(qty) by item > 4 "
        "select item ? price > 10 as r, count(sale) by * as t;",
    )
    assert rows == [(None, 2)]
    assert sql.count("JOIN ") - sql.count("on 1=1") == 2


def test_a_gate_of_one_row_values_shares_the_scan():
    sql, rows = _run(
        SALES, "where fun > 40 select item, sum(qty) as r, count(sale) by * as t;"
    )
    assert rows == [(1, 12, 4), (2, 1, 4), (3, None, 4), (None, 4, 4)]
    assert sql.count("as sales(") == 1


@pytest.mark.parametrize("gate", ["knob > 9", "fun > 90", "knob is null"])
@pytest.mark.parametrize("rows", ["item", "price", "sale, qty", "item, sum(qty) as r"])
def test_a_gate_that_fails_leaves_the_total(gate, rows):
    empty = (None,) * len(rows.replace("sum(qty) as r", "r").split(", "))
    for total, value in (("count(sale)", 0), ("sum(qty)", None)):
        query = f"where {gate} select {rows}, {total} by * as t;"
        assert _run(SALES, query)[1] == [(*empty, value)]


GATED = {
    # WHERE -> the items kept, and sum(qty), count(sale), max(price) over them
    "sum(qty) by item > 4": ([1], 12, 2, 10),
    "sum(qty) by item > 3": ([1, None], 16, 3, 10),
    "sum(qty) by item is null": ([3], None, 0, 30),
    "count(sale) by item < 2": ([2, 3, None], 5, 2, 30),
    "sum(qty) by item > 0 and price < 20": ([1], 12, 2, 10),
    "sum(qty) by item > 99": ([None], None, 0, None),
}


@pytest.mark.parametrize("gate", GATED)
@pytest.mark.parametrize("beside", ["", "sum(qty) as r, ", "price, "])
def test_every_total_reads_the_rows_a_gate_on_a_partial_key_keeps(gate, beside):
    items, *totals = GATED[gate]
    query = (
        f"where {gate} select item, {beside}sum(qty) by * as t, "
        "count(sale) by * as n, max(price) by * as p;"
    )
    rows = _run(SALES, query)[1]
    assert sorted((r[0] for r in rows), key=str) == sorted(items, key=str)
    assert {r[-3:] for r in rows} == {tuple(totals)}


@pytest.mark.parametrize("item", ["~?item", "?item"])
@pytest.mark.parametrize(
    "select,expected",
    [
        ("item, sum(qty) as r, count(sale) by * as t", [(1, 12, 2)]),
        ("item, max(qty) as r, sum(qty) by * as t", [(1, 7, 12)]),
        ("item, sum(qty) as r, max(price) by * as t", [(1, 12, 10)]),
    ],
)
def test_a_total_beside_the_grouping_its_where_tests(item, select, expected):
    model = SALES.replace("~?item", item)
    assert _run(model, f"where sum(qty) by item > 4 select {select};")[1] == expected


def test_a_total_beside_a_tested_grouping_that_keeps_nothing():
    query = (
        "where sum(qty) by item > 99 select item, sum(qty) as r, "
        "sum(qty) by * as t, max(price) by * as t2;"
    )
    assert _run(SALES, query)[1] == [(None, None, None, None)]


STORES = """
key sale int;
property sale.qty int;
key item int;
key store int;
datasource sales (sale: sale, item: ~?item, store: ~?store, qty: qty) grain (sale)
query '''select * from (values (1, 1, 1, 5), (2, 1, 2, 7), (3, 2, 1, 3),
    (4, null, 2, 4), (5, 2, null, 9)) as sales(sale, item, store, qty)''';
datasource items (item: item) grain (item)
query '''select * from (values (1), (2), (3)) as items(item)''';
datasource stores (store: store) grain (store)
query '''select * from (values (1), (2), (3)) as stores(store)''';
"""


@pytest.mark.parametrize("total,expected", [("sum", 20), ("max", 9)])
def test_a_total_of_aggregates_by_another_key_than_the_gates(total, expected):
    query = (
        "where sum(qty) by store > 8 "
        f"select store, count(sale) as r, {total}(sum(qty) by item) by * as t;"
    )
    assert _run(STORES, query)[1] == [(2, 2, expected), (None, 1, expected)]


@pytest.mark.parametrize("beside", ["", ", sum(qty) as r", ", price"])
@pytest.mark.parametrize(
    "gate,total,expected",
    [
        ("sum(qty) by item < 5", "sum(sum(qty) by item)", 5),
        ("sum(qty) by item < 5", "max(sum(qty) by item)", 4),
        ("sum(qty) by item > 3", "sum(sum(qty) by item)", 16),
        ("count(sale) by item < 2", "sum(count(sale) by item)", 2),
    ],
)
def test_a_total_of_tested_aggregates_keeps_the_group_of_no_item(
    gate, total, expected, beside
):
    query = f"where {gate} select item{beside}, {total} by * as t;"
    assert {row[-1] for row in _run(SALES, query)[1]} == {expected}


def test_a_total_rolled_up_from_the_shown_groups_tests_the_gate_once():
    query = (
        "where count(sale) by item = 1 or price > 25 "
        "select item, count(sale) as r, count(sale) by * as t;"
    )
    assert _run(SALES, query)[1] == [(2, 1, 2), (3, 0, 2), (None, 1, 2)]


@pytest.mark.parametrize("gate,price", [("> 4", 10), ("> 99", None), ("= 1", 20)])
@pytest.mark.parametrize("measure", ["sum(qty)", "max(qty)"])
def test_a_total_of_another_measure_than_the_shown_groups_is_filtered(
    gate, price, measure
):
    query = (
        f"where sum(qty) by item {gate} select item, {measure} as r, "
        f"{measure} by * as t, sum(price) by * as p;"
    )
    for item in ("~?item", "?item"):
        rows = _run(SALES.replace("~?item", item).replace(", (3, 30)", ""), query)[1]
        assert {row[-1] for row in rows} == {price}


@pytest.mark.parametrize(
    "gate,total,scans",
    [
        ("sum(qty) by item > 4", 1, 1),
        ("count(sale) by item > 1", 1, 1),
        ("count(sale) by item < 2", 2, 2),
        ("sum(qty) by item is null", 1, 2),
        ("sum(coalesce(qty, 9)) by item > 4", 2, 2),
        ("count(coalesce(qty, 9)) by item = 1", 2, 2),
    ],
)
def test_a_total_reads_the_unsold_items_only_where_the_gate_can_keep_one(
    gate, total, scans
):
    sql, rows = _run(SALES, f"where {gate} select sale, qty, count(item) by * as t;")
    assert {row[-1] for row in rows} == {total}
    assert sql.count("(values") == scans


@pytest.mark.parametrize(
    "gate,items",
    [
        ("sum(coalesce(qty, 9)) by item > 4", [1, 3]),
        ("count(coalesce(qty, 9)) by item = 1", [2, 3, None]),
    ],
)
@pytest.mark.parametrize(
    "total", ["sum(qty) by *", "max(price) by *, max(qty) by *", "count(sale) by *"]
)
def test_a_total_leaves_an_item_only_its_gate_has_a_value_for(gate, items, total):
    totals = ", ".join(f"{t} as t{n}" for n, t in enumerate(total.split(", ")))
    rows = _run(SALES, f"where {gate} select item, {totals};")[1]
    assert sorted((r[0] for r in rows), key=str) == items


@pytest.mark.parametrize(
    "where", ["count(sale) by item < 2", "sum(qty) by item < 5", "coalesce(qty, 9) > 5"]
)
def test_the_total_shown_does_not_change_the_rows(where):
    shown = [
        sorted((r[0] for r in rows), key=str)
        for total in ("max(price)", "sum(price)", "sum(qty)", "count(item)")
        if (rows := _run(SALES, f"where {where} select item, {total} by * as t;")[1])
    ]
    assert all(rows == shown[0] for rows in shown)


def test_a_total_beside_rows_completed_by_its_table_reads_them_once():
    query = "where coalesce(qty, 9) > 5 select item, max(price) by * as t;"
    sql, rows = _run(SALES, query)
    assert rows == [(1, 30), (3, 30)]
    assert sql.count("(values") == 2
    assert sql.count("JOIN ") - sql.count("on 1=1") == 1


@pytest.mark.parametrize(
    "gate", ["sum(qty) by item > 4", "sum(coalesce(qty, 9)) by item > 11"]
)
@pytest.mark.parametrize("beside", ["count(item)", "max(price)"])
def test_a_total_keeps_the_sales_of_no_item_beside_a_total_of_items(gate, beside):
    model = SALES.replace("(4, null, 4)", "(4, null, 12)")
    query = (
        f"where {gate} or price > 25 select item, sum(qty) as r, "
        f"sum(qty) by * as t, {beside} by * as u;"
    )
    assert {row[2] for row in _run(model, query)[1]} == {24}


def test_a_filter_on_a_membership_set_restricts_none_of_the_rows():
    query = """select height > 2 as big, tag ? count(tree_id) by city
        - sum(height) by * < 3 as v0, min(height ? tag in (tag ? tree_form =
        'broadleaf')) as v2, min(height) by * as v3;"""
    rows = _run(BASE, query)[1]
    assert len(rows) == len(set(rows)) == 5


def test_totals_over_a_full_join_planned_from_either_side():
    query = (
        "rowset r <- select city, 1 / count(tree_id) by * as v0;"
        "rowset t <- select city, max(height) as w0;"
        "select t.w0, min(r.v0) by * as p0, min(t.w0) by * as p1 "
        "equal join r.city = t.city where t.w0 != 6 or r.v0 = 5;"
    )
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(BASE)
    rows = sorted(tuple(r) for r in executor.execute_text(query)[-1].fetchall())
    assert rows == [(5, pytest.approx(1 / 6), 5), (7, pytest.approx(1 / 6), 5)]


@pytest.mark.parametrize("gate", ["s.o1 > 10", "min(s.o0) by * > 10 or s.o1 > 10"])
def test_an_aggregate_of_no_key_drops_no_row_beside_it(gate):
    query = (
        "with s as select count(tree_id) as o0, count(species) as o1;"
        f"select s.o1, avg(s.o0) as p0 where {gate};"
    )
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(BASE)
    assert executor.execute_text(query)[-1].fetchall() == []


def test_a_total_over_a_gates_row_carries_no_gate():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(BASE + SUMMARY + EXTRA)
    query = "select count(1) as v0 where max(height) by * = 7 or count(gone) by * > 0;"
    assert executor.execute_text(query)[-1].fetchall() == [(1,)]
