"""An aggregate reads a dimension value once per dimension row in its group,
whether the value is spelled inline or named (`auto w2 <- weight * 2`)."""

import pytest

from tests.helpers.rows import fetch_rows
from trilogy import Dialects

# `~` declares a supplier may have no line, so only that model holds one (9)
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
    """The value is read off the suppliers alone: no line joins to them."""
    select = "where supplier_id > 0 select sum({v}) as m, sum(qty) as c;"
    sql, rows = answer(model, "weight * 2", spelling, select)
    assert rows == [(expected, 17)], sql
    assert sql.count('as "suppliers"') == 1
    if model == PARTIAL:
        assert sql.count('as "lines"') == 1, sql


@pytest.mark.parametrize("spelling", SPELLINGS)
@pytest.mark.parametrize("value, total", [("weight", 30), ("weight * 2", 60)])
def test_a_dimension_value_beside_a_fact_count(value: str, total: int, spelling: str):
    """No WHERE: the group is a dimension property, the count the lines'."""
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
    """The lines are at the sum's input grain already: one scan, no dedup."""
    select = "select *rollup((select order_id, sum({v}) as m), order_id);"
    sql, rows = answer(COMPLETE, "qty * 2", spelling, select)
    assert set(rows) == {(1, 20), (2, 10), (3, 4), (None, 34)}, sql
    assert sql.count("SELECT") == 2, sql
