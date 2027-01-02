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


# supplier 7 has lines passing `qty = 5` and one failing it, 9 only one failing
FILTERED_MODEL = """
key line_id int;
key supplier_id int;
property line_id.qty int;
property supplier_id.weight int;
datasource lines (line_id, supplier_id, qty) grain (line_id)
query '''select * from (values (1,7,5), (2,7,5), (3,7,2), (4,8,5), (5,9,2))
    t(line_id, supplier_id, qty)''';
datasource suppliers (supplier_id, weight) grain (supplier_id)
query '''select * from (values (7,10), (8,20), (9,40)) t(supplier_id, weight)''';
"""


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize(
    "outputs, expected",
    [
        ("sum({v} ? qty = 5) as m", [(60,)]),
        ("avg({v} ? qty = 5) as m", [(30,)]),
        ("count({v} ? qty = 5) as m", [(2,)]),
        ("count(coalesce({v} ? qty = 5, 0)) as m", [(3,)]),
        (
            "supplier_id, sum({v} ? qty = 5) as m",
            [(7, 20), (8, 40), (9, None)],
        ),
    ],
)
def test_a_filtered_value_is_one_per_key_of_the_value(
    outputs: str, expected: list, spelling: str
):
    # parenthesised: `weight * 2 ? c` is `weight * (2 ? c)`, a value per line
    select = f"select {outputs};"
    sql, rows = answer(FILTERED_MODEL, "(weight * 2)", spelling, select)
    assert sorted(rows) == expected, sql


def test_a_filtered_constant_is_one_per_row_its_condition_tests():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(FILTERED_MODEL)
    rows = fetch_rows(executor, "select sum(weight * 2 ? qty = 5) as m;")
    assert [tuple(r) for r in rows] == [(80,)]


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
NULL_LINES = [
    NULL_KEYS.format(binding=binding, null_lines=", (5,null,5), (6,null,5)")
    for binding in ["?", "~?"]
]
SUPPLIER_VALUES = [
    ("coalesce(weight, 1) * 2", "sum({v}) as m", [(60,)]),
    ("case when weight > 10 then 3 else 1 end", "sum({v}) as m", [(4,)]),
    ("coalesce(weight, 1)", "sum({v}) as m, sum(weight) as w", [(30, 30)]),
    ("coalesce(weight, 1)", "supplier_id, sum({v}) as m", [(7, 10), (8, 20)]),
    ("coalesce(weight, 1)", "count_distinct({v}) as n", [(2,)]),
]


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize("value, outputs, expected", SUPPLIER_VALUES)
def test_a_value_on_a_nullable_binding_counts_once(
    value: str, outputs: str, expected: list, spelling: str
):
    select = f"where qty = 5 select {outputs};"
    sql, rows = answer(NO_NULL_LINE, value, spelling, select)
    assert sorted(rows) == expected, sql


NULL_LINE_TOTALS = [
    *(case for case in SUPPLIER_VALUES if "supplier_id" not in case[1]),
    ("coalesce(weight, 1)", "min({v}) as m", [(10,)]),
    ("coalesce(weight, 1)", "min({v}) as m, sum(qty) as q", [(10, 25)]),
    ("coalesce(weight, 1)", "sum({v}) as m, count(line_id) as n", [(30, 5)]),
]


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize("model", NULL_LINES, ids=["?", "~?"])
@pytest.mark.parametrize("value, outputs, expected", NULL_LINE_TOTALS)
def test_a_line_naming_no_supplier_makes_no_supplier_value(
    value: str, outputs: str, expected: list, model: str, spelling: str
):
    select = f"where qty = 5 select {outputs};"
    sql, rows = answer(model, value, spelling, select)
    assert rows == expected, sql


@pytest.mark.parametrize("model", NULL_LINES, ids=["?", "~?"])
def test_a_filtered_value_of_no_supplier_is_no_value(model: str):
    select = "select sum({v} ? qty = 5) as m;"
    sql, rows = answer(model, "coalesce(weight, 1)", "named", select)
    assert rows == [(30,)], sql


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize("model", NULL_LINES, ids=["?", "~?"])
@pytest.mark.parametrize(
    "outputs, expected",
    [
        ("supplier_id, sum({v}) as m", {(7, 10), (8, 20), (None, None)}),
        ("supplier_id, count({v}) as n", {(7, 1), (8, 1), (None, 0)}),
    ],
)
def test_the_group_of_no_supplier_has_no_supplier_value(
    outputs: str, expected: set, model: str, spelling: str
):
    select = f"where qty = 5 select {outputs};"
    _, rows = answer(model, "coalesce(weight, 1)", spelling, select)
    assert set(rows) == expected


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize("model", NULL_LINES, ids=["?", "~?"])
def test_lines_naming_no_supplier_share_one_value_beside_another_key(
    model: str, spelling: str
):
    select = "where qty = 5 select qty, count({v}) as n;"
    sql, rows = answer(model, "coalesce(weight, 1)", spelling, select)
    assert rows == [(5, 3)], sql
