import pytest

from tests.helpers.rows import fetch_rows
from trilogy import Dialects

MODEL = """
key order_id int;
key line_no int;
key supplier_id int;
key region_id int;
property <order_id, line_no>.qty int;
property supplier_id.weight int;
property supplier_id.kind string;
property region_id.pop int;
datasource lines (order_id, line_no, supplier_id: {partial}supplier_id, qty)
grain (order_id, line_no)
query '''select * from (values (1,1,7,5), (1,2,7,5), (2,1,8,5), (3,1,7,2))
    t(order_id, line_no, supplier_id, qty)''';
datasource suppliers (supplier_id, weight, region_id, kind) grain (supplier_id)
query '''select * from (values (7,10,1,'e'), (8,20,1,'e'){orphan})
    t(supplier_id, weight, region_id, kind)''';
datasource regions (region_id, pop) grain (region_id)
query '''select * from (values (1,100)) t(region_id, pop)''';
"""
COMPLETE = MODEL.format(partial="", orphan="")
PARTIAL = MODEL.format(partial="~", orphan=", (9,99,1,'g')")
SPELLINGS = ["inline", "named", "nested"]


def spelled(value: str, spelling: str) -> tuple[str, str]:
    if spelling == "inline":
        return "", value
    if spelling == "named":
        return f"auto v <- {value};\n", "v"
    return f"auto base <- {value};\nauto v <- base + 0;\n", "v"


def answer(model: str, value: str, spelling: str, select: str) -> tuple[str, list]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    definition, read = spelled(value, spelling)
    query = definition + select.format(v=read)
    rows = [tuple(r) for r in fetch_rows(executor, query)]
    return executor.generate_sql(query)[-1], rows


FACT_FILTERED = [
    ("weight * 2", "order_id, sum({v}) as m", [(1, 20), (2, 40)]),
    ("weight * 2", "sum({v}) as m, sum(qty) as c", [(60, 15)]),
    ("weight * 2", "count({v}) as n, avg({v}) as m", [(2, 30)]),
    ("case when weight > 10 then 3 else 1 end", "sum({v}) as m", [(4,)]),
    ("filter weight where weight < 15", "sum({v}) as m", [(10,)]),
    ("weight + pop", "sum({v}) as m", [(230,)]),
    ("pop * 2", "sum({v}) as m", [(200,)]),
    ("weight * qty", "sum({v}) as m", [(200,)]),
]


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize("model", [COMPLETE, PARTIAL], ids=["complete", "partial"])
@pytest.mark.parametrize("value, outputs, expected", FACT_FILTERED)
def test_a_dimension_value_under_a_fact_filter(
    value: str, outputs: str, expected: list, model: str, spelling: str
):
    select = f"where qty = 5 select {outputs};"
    sql, rows = answer(model, value, spelling, select)
    assert sorted(rows) == expected, sql


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize(
    "model, expected", [(COMPLETE, 60), (PARTIAL, 258)], ids=["complete", "partial"]
)
def test_a_dimension_value_beside_a_fact_total(
    model: str, expected: int, spelling: str
):
    select = "where supplier_id > 0 select sum({v}) as m, sum(qty) as c;"
    sql, rows = answer(model, "weight * 2", spelling, select)
    assert rows == [(expected, 17)], sql
    assert sql.count('as "suppliers"') == 1
    if model == PARTIAL:
        assert sql.count('as "lines"') == 1, sql


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize("value, total", [("weight", 30), ("weight * 2", 60)])
def test_a_dimension_value_beside_a_fact_count(value: str, total: int, spelling: str):
    select = "select kind, sum({v}) as m, count(order_id) as c;"
    sql, rows = answer(COMPLETE, value, spelling, select)
    assert rows == [("e", total, 3)], sql


FILTERED = {
    "inline": "select order_id, sum(weight * 2 ? qty = 5) as m;",
    "named": "auto v <- weight * 2; select order_id, sum(v ? qty = 5) as m;",
}


@pytest.mark.parametrize("spelling", FILTERED)
def test_a_filtered_value_is_one_per_row_its_condition_tests(spelling: str):
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(COMPLETE)
    rows = fetch_rows(executor, FILTERED[spelling])
    assert {tuple(r) for r in rows} == {(1, 40), (2, 40), (3, None)}


@pytest.mark.parametrize("spelling", ["inline", "named"])
def test_a_rollup_of_a_fact_value_reads_the_scan(spelling: str):
    select = "select *rollup((select order_id, sum({v}) as m), order_id);"
    sql, rows = answer(COMPLETE, "qty * 2", spelling, select)
    assert set(rows) == {(1, 20), (2, 10), (3, 4), (None, 34)}, sql
    assert sql.count("SELECT") == 2, sql


TWO_FACTS = """
key order_id int;
key visit_id int;
key customer_id int;
key product_id int;
property order_id.amount int;
property product_id.price int;
property customer_id.score int;
property customer_id.tier string;
datasource orders (order_id, customer_id: ~customer_id, product_id, amount)
grain (order_id)
query '''select * from (values (1,1,1,5), (2,1,2,9), (3,2,2,7), (4,3,2,8))
    t(order_id, customer_id, product_id, amount)''';
datasource products (product_id, price) grain (product_id)
query '''select * from (values (1,2), (2,4)) t(product_id, price)''';
datasource visits (visit_id, customer_id: ~customer_id) grain (visit_id)
query '''select * from (values (1,1), (2,1), (3,2), (4,4))
    t(visit_id, customer_id)''';
datasource customers (customer_id, score, tier) grain (customer_id)
query '''select * from (values
    (1,10,'a'), (2,20,'b'), (3,70,'a'), (4,60,'b'), (5,30,'c'))
    t(customer_id, score, tier)''';
"""


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize(
    "select, expected",
    [
        ("select sum({v}) as m, count(visit_id) as c;", [(380, 4)]),
        (
            "select tier, sum({v}) as m, count(visit_id) as c;",
            [("a", 160, 2), ("b", 160, 2), ("c", 60, 0)],
        ),
        (
            "select customer_id, max({v}) as m, count(visit_id) as c;",
            [(1, 20, 2), (2, 40, 1), (3, 140, 0), (4, 120, 1), (5, 60, 0)],
        ),
        (
            "where amount > 6 select max({v}) as m, count(visit_id) as c;",
            [(140, 3)],
        ),
        (
            "where amount > 6 select sum({v}) as m, count(visit_id) as c;",
            [(200, 3)],
        ),
        (
            "where price > 2 select sum({v}) as m, count(visit_id) as c;",
            [(200, 3)],
        ),
        (
            "where price > 2 select customer_id, sum({v}) as m, count(visit_id) as c;",
            [(1, 20, 2), (2, 40, 1), (3, 140, 0)],
        ),
        (
            "where amount > 6 select customer_id, max({v}) as m, count(visit_id) as c;",
            [(1, 20, 2), (2, 40, 1), (3, 140, 0)],
        ),
    ],
)
def test_a_dimension_value_beside_facts_that_miss_members(
    select: str, expected: list, spelling: str
):
    sql, rows = answer(TWO_FACTS, "score * 2", spelling, select)
    assert sorted(rows) == expected, sql


SNOWFLAKE = """
key customer_id int;
key region_id int;
key visit_id int;
property customer_id.score int;
property region_id.pop int;
property visit_id.length int;
datasource customers (customer_id, score, region_id: ~region_id) grain (customer_id)
query '''select * from (values (4,10,2), (5,70,3))
    t(customer_id, score, region_id)''';
datasource regions (region_id, pop) grain (region_id)
query '''select * from (values (2,6), (3,5)) t(region_id, pop)''';
datasource visits (visit_id, customer_id: ~customer_id, length) grain (visit_id)
query '''select * from (values (3,4,1), (6,4,1))
    t(visit_id, customer_id, length)''';
"""


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize("value", ["case when score > 6 then score end", "score * 1"])
@pytest.mark.parametrize(
    "select, expected",
    [
        (
            "where pop > 2 select region_id, sum({v}) as m, count(visit_id) as c;",
            {(2, 10, 2), (3, 70, 0)},
        ),
        (
            "select length, sum({v}) as m, count(region_id) as c;",
            {(1, 10, 1), (None, 70, 1)},
        ),
    ],
)
def test_a_value_two_dimensions_from_the_fact(
    select: str, expected: set, value: str, spelling: str
):
    sql, rows = answer(SNOWFLAKE, value, spelling, select)
    assert set(rows) == expected, sql


TWO_FACTS_NAME_THE_PRODUCT = """
key order_id int;
key visit_id int;
key customer_id int;
key product_id int;
property customer_id.tier string;
property product_id.price int;
datasource customers (customer_id, tier) grain (customer_id)
query '''select * from (values (1,'b'), (5,'b')) t(customer_id, tier)''';
datasource products (product_id, price) grain (product_id)
query '''select * from (values (2,9), (4,4)) t(product_id, price)''';
datasource orders (order_id, customer_id: ~customer_id, product_id) grain (order_id)
query '''select * from (values (4,5,4), (5,5,2))
    t(order_id, customer_id, product_id)''';
datasource visits (visit_id, customer_id: ~customer_id, product_id: ~product_id)
grain (visit_id)
query '''select * from (values (5,1,2)) t(visit_id, customer_id, product_id)''';
"""


@pytest.mark.parametrize(
    "outputs, expected",
    [
        ("count(visit_id) as v, count(order_id) as o", [("b", 1, 2)]),
        ("count(visit_id) as v", [("b", 1)]),
    ],
)
def test_a_product_with_no_visit_is_no_tier(outputs: str, expected: list):
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(TWO_FACTS_NAME_THE_PRODUCT)
    rows = fetch_rows(executor, f"where price > 2 select tier, {outputs};")
    assert [tuple(r) for r in rows] == expected


REPEAT_BLIND = """
key order_id int;
key product_id int;
property product_id.price int;
datasource products (product_id, price) grain (product_id)
query '''select * from (values (1,2), (2,9), (3,9)) t(product_id, price)''';
datasource orders (order_id, product_id: ~?product_id) grain (order_id)
query '''select * from (values (1,1), (2,2), (3,2), (4,null)) t(order_id, product_id)''';
"""


@pytest.mark.parametrize("spelling", SPELLINGS)
def test_a_max_repeats_cannot_change_reads_one_stream(spelling: str):
    value = "case when price > 6 then price end"
    select = "select price, max({v}) as m, count(order_id) as c;"
    sql, rows = answer(REPEAT_BLIND, value, spelling, select)
    assert set(rows) == {(2, None, 1), (9, 9, 2), (None, None, 1)}, sql
    assert sql.count("JOIN") == 2, sql


NULL_KEYS = """
key line_id int;
key supplier_id int;
property line_id.qty int;
property supplier_id.weight int;
property supplier_id.kind string;
datasource lines (line_id, supplier_id: {binding}supplier_id, qty) grain (line_id)
query '''select * from (values (1,7,5), (2,7,5), (3,8,5), (4,7,2){null_lines})
    t(line_id, supplier_id, qty)''';
datasource suppliers (supplier_id, weight, kind) grain (supplier_id)
query '''select * from (values (7,10,'e'), (8,20,'f'))
    t(supplier_id, weight, kind)''';
"""
NO_NULL_LINE = NULL_KEYS.format(binding="?", null_lines="")
NULL_LINES = NULL_KEYS.format(binding="?", null_lines=", (5,null,5), (6,null,5)")
PARTIAL_NULL_LINES = NULL_KEYS.format(
    binding="~?", null_lines=", (5,null,5), (6,null,5)"
)


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize(
    "value, outputs, no_null, nulls",
    [
        ("coalesce(weight, 1) * 2", "sum({v}) as m", [(60,)], [(64,)]),
        ("case when weight > 10 then 3 else 1 end", "sum({v}) as m", [(4,)], [(6,)]),
        (
            "coalesce(weight, 1)",
            "sum({v}) as m, sum(weight) as w",
            [(30, 30)],
            [(32, 30)],
        ),
        ("coalesce(weight, 1)", "qty, count({v}) as n", [(5, 2)], [(5, 4)]),
        (
            "coalesce(weight, 1)",
            "supplier_id, sum({v}) as m",
            [(7, 10), (8, 20)],
            [(7, 10), (8, 20), (None, 2)],
        ),
        ("coalesce(weight, 1)", "count_distinct({v}) as n", [(2,)], [(3,)]),
    ],
)
@pytest.mark.parametrize(
    "model", [NO_NULL_LINE, NULL_LINES, PARTIAL_NULL_LINES], ids=["none", "nulls", "~"]
)
def test_a_value_on_a_nullable_key_counts_once_per_member_and_per_null_row(
    model: str, value: str, outputs: str, no_null: list, nulls: list, spelling: str
):
    sql, rows = answer(model, value, spelling, f"where qty = 5 select {outputs};")
    assert set(rows) == set(no_null if model == NO_NULL_LINE else nulls), sql
    assert len(rows) == len(set(rows)), sql


@pytest.mark.parametrize("spelling", ["inline", "named"])
@pytest.mark.parametrize(
    "value, agg, expected, kept_apart",
    [
        ("case when supplier_id is not null then 1 else 0 end", "sum", 2, False),
        ("case when weight * 2 > 20 then 1 else 0 end", "sum", 1, False),
        ("coalesce(weight, 0)", "sum", 30, False),
        ("case when weight > 10 then 1 else 0 end", "count", 4, True),
        ("case when weight is null then 1 else 0 end", "sum", 2, True),
        ("case when weight > 10 or qty = 5 then 1 else 0 end", "count", 5, False),
    ],
)
def test_null_rows_are_kept_apart_only_where_they_add_to_the_aggregate(
    value: str, agg: str, expected: int, kept_apart: bool, spelling: str
):
    select = f"where qty = 5 select {agg}({{v}}) as m;"
    sql, rows = answer(NULL_LINES, value, spelling, select)
    assert rows == [(expected,)], sql
    assert ('"supplier_id" is null THEN' in sql) == kept_apart, sql


@pytest.mark.xfail(
    strict=True, reason="one stream holds both keys, so a NULL supplier is read once"
)
@pytest.mark.parametrize("spelling", SPELLINGS)
def test_values_on_two_nullable_keys_each_count_their_null_rows(spelling: str):
    model = NULL_LINES + """
key part_id int;
property part_id.price int;
datasource line_parts (line_id, part_id: ?part_id) grain (line_id)
query '''select * from (values (1,1), (2,1), (3,null), (4,1), (5,null), (6,null))
    t(line_id, part_id)''';
datasource parts (part_id, price) grain (part_id)
query '''select 1 as part_id, 5 as price''';
"""
    select = (
        "where qty = 5 select part_id, sum({v}) as m,"
        " sum(coalesce(weight, 0) + coalesce(price, 0)) as c;"
    )
    sql, rows = answer(model, "coalesce(weight, 1)", spelling, select)
    assert set(rows) == {(1, 10, 15), (None, 22, 20)}, sql
