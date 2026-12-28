"""A total of one-row values reads the row its WHERE keeps, or none."""

import pytest

from trilogy import Dialects

MODEL = """
key city int;
property city.pop int;
key tree int;
property tree.x int;
property <*>.fun int;
property <*>.other int;

datasource cities (city: city, pop: pop) grain (city)
query '''select 1 as city, 10 as pop union all select 2, 3 union all select 3, 20''';

datasource trees (tree: tree, city: ~city, x: ?x) grain (tree)
query '''select 1 as tree, 1 as city, 50 as x union all select 2, 1, 7
union all select 3, 2, 9''';

datasource scalars (fun: fun, other: other)
query '''select 47 as fun, 9 as other''';
"""


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where x > 8 select count(1) as n;", (1,)),
        ("where x > 100 select count(1) as n;", (0,)),
        ("where x > 100 select sum(1) as n;", (None,)),
        ("where pop > 15 select count(1) as n;", (1,)),
        ("where pop > 15 select count(1) as n, count(tree) as t;", (1, 0)),
        ("where fun > 40 select count(1) as n;", (1,)),
        ("where fun > 50 select count(1) as n;", (0,)),
        ("where fun > 40 select sum(fun) as v, count(tree) as t;", (47, 3)),
        ("where fun > 50 select sum(fun) as v, count(tree) as t;", (None, 0)),
        ("where x > 100 select sum(fun) as v;", (None,)),
        ("where max(x) by * > 9 select count(1) as n, max(x) by * as m;", (1, 50)),
        ("where max(x) by * > 99 select count(1) as n, max(x) by * as m;", (0, None)),
        ("where count(x) by * < 5 and fun > 50 select count(tree) as n;", (0,)),
        ("where count(x) by * < 5 and fun > 40 select count(tree) as n;", (3,)),
        ("where other > x or fun > max(x) by * select count(fun) as n;", (1,)),
        ("where other > x + 90 or fun > max(x) by * select count(fun) as n;", (0,)),
    ],
)
def test_a_total_of_one_row_values_joins_the_rows_kept(query, expected) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    assert executor.execute_text(query)[-1].fetchall() == [expected]


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where fun > 5 or x > 1 select max(fun) by * as v;", (47,)),
        ("where fun > 5 or x > 1 select count(1) as n, max(x) as m;", (1, None)),
        ("where fun > 50 or x > 1 select max(fun) by * as v;", (None,)),
        ("where x > 1 select count(1) as n;", (0,)),
    ],
)
def test_over_no_trees_a_where_may_still_be_true(query, expected) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.replace("union all select 3, 2, 9", "limit 0"))
    assert executor.execute_text(query)[-1].fetchall() == [expected]


def test_a_gate_drops_the_row_of_a_stored_total() -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL + """
auto x_per_city <- sum(x) by city;
datasource per_city (city: city, s: x_per_city) grain (city)
query '''select 1 as city, 57 as s union all select 2, 9''';
""")
    query = "where fun > 50 select city, sum(x) by * as s, avg(x) by * as a;"
    assert executor.execute_text(query)[-1].fetchall() == [(None, None, None)]
