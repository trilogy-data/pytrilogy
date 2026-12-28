"""A value over `by *` totals beside a per-group one, under a WHERE that keeps
no row: the total's row is still there, wherever the plan computes the value."""

from itertools import product

import pytest

from trilogy import Dialects

TREES = """select * from (values (1, 'A', 'x', 3), (2, 'A', 'y', null),
(3, 'B', 'x', 5), (4, 'B', 'x', 7)) as t(id, city, tag, height)"""
MODEL = f"""
key id int;
property id.city string;
property id.tag string;
property id.height int;
datasource trees (id: id, city: city, tag: tag, height: height) grain (id)
query '''{TREES}''';
"""
SUMMARY = f"""
auto trees_n <- count(id);
auto low <- min(height);
datasource by_city (city: city, trees_n: trees_n, low: low) grain (city)
query '''select city, count(id) as trees_n, min(height) as low from ({TREES}) group by 1''';
"""

EMPTY = ("min(height) by * > 3", "height > 100")
KEPT = "min(height) by * > 1"
KEYS = ("city", "city, tag", "id", "id, city")
# beside the keys, and what it is on the padded row
GROUPED = (("count(id) by city", 0), ("sum(height) by city", None))
OVER_TOTALS = (
    ("count(id) by *", 0),
    ("count(id) by * + 1", 1),
    ("count(id) by * * count(id) by *", 0),
    ("sum(height) by * is null", True),
)


FUN = """
property <*>.fun int;
root datasource funs (fun: fun) query '''select 47 as fun''';
"""


def run(query: str, summary: bool = False) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL + FUN + (SUMMARY if summary else ""))
    rows = executor.execute_text(query)[-1].fetchall()
    return sorted((tuple(r) for r in rows), key=str)


@pytest.mark.parametrize("summary", (False, True))
@pytest.mark.parametrize(
    "where,keys,grouped,over", list(product(EMPTY, KEYS, GROUPED, OVER_TOTALS))
)
def test_the_total_keeps_its_row(where, keys, grouped, over, summary):
    query = f"where {where} select {keys}, {grouped[0]} as g, {over[0]} as v;"
    padded = (*(None for _ in keys.split(",")), grouped[1], over[1])
    assert run(query, summary) == [padded]


def test_a_value_over_a_group_and_a_total():
    query = f"""where {EMPTY[0]} select city, tag,
    count(id) by city / count(id) by * as share, count(id) by * * count(id) by * as v;"""
    assert run(query) == [(None, None, None, 0)]


@pytest.mark.parametrize("summary", (False, True))
@pytest.mark.parametrize(
    "over,expected",
    (("count(id) by *", 4), ("count(id) by * + 1", 5)),
)
def test_kept_rows_are_not_padded(over, expected, summary):
    query = f"where {KEPT} select city, tag, count(id) by city as g, {over} as v;"
    assert run(query, summary) == [
        ("A", "x", 2, expected),
        ("A", "y", 2, expected),
        ("B", "x", 2, expected),
    ]


@pytest.mark.parametrize("body", (False, True))
@pytest.mark.parametrize(
    "value,kept,padded",
    (
        ("count(id) by * + 1", 3, 1),
        ("count(id) by * * count(id) by *", 4, 0),
        ("case when count(id) by * = 0 then 1 else 2 end", 2, 1),
        ("sum(1) by *", 1, None),
        ("sum(1) by * is null", False, True),
    ),
)
def test_a_stored_scalar_gates_a_value_over_a_total(value, kept, padded, body):
    select = f"and height > 4 select id, {value} as v;"
    form = "with r as where {} {} select r.id, r.v;" if body else "where {} {}"
    assert run(form.format("fun > 40", select)) == [(3, kept), (4, kept)]
    assert run(form.format("fun > 50", select)) == [(None, padded)]
