"""Population semantics (formal/Trilogy/Population.lean): WHERE decides the
input rows, a scalar is filled in, an aggregate reads its argument's grain."""

import pytest

from trilogy import Dialects


def _model(query: str) -> str:
    return f"""
key id int;
property id.x int;
const one <- 1;
property <*>.fun int;
property <*>.through int;
datasource t (id: id, x: x) grain (id)
query '''{query}''';
root datasource f (fun: fun, through: through)
query '''select 47 as fun, 99 as through''';
"""


def _rows(rows: str) -> str:
    return _model(f"select * from (values {rows}) as t(id, x)")


EMPTY = _model("select 1 as id, 1 as x where 1 = 0")
NULL_X = _model("select 1 as id, cast(null as int) as x")
X47 = _rows("(1, 47)")
X12 = _rows("(1, 1), (2, 2)")
FIVE = _rows("(1, 101), (2, 102), (3, 103), (4, 104), (5, 105)")

TOWNS = """
key city int;
property city.pop int;
key tree int;
property tree.x int;
property tree.height int;
datasource c (city: city, pop: pop) grain (city)
query '''select * from (values (1, 10), (2, 1), (3, 20)) as t(city, pop)''';
datasource tr (tree: tree, x: x, height: height, city: ~city) grain (tree)
query '''select * from (values (1, 200, 7, 1), (2, 5, 8, 1),
    (3, 300, cast(null as int), 2)) as t(tree, x, height, city)''';
"""


def _run(model: str, query: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    rows = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    return sorted(rows, key=str)


SINGLE_GRAIN = [
    ("where x is null select 1 as c;", [], [(1,)], []),
    ("where x is not null select 1 as c;", [], [], [(1,)]),
    ("where coalesce(x, 0) = 0 select 1 as c;", [], [(1,)], []),
    ("where true or x is null select 1 as c;", [(1,)], [(1,)], [(1,)]),
]


@pytest.mark.parametrize("query,empty,null,present", SINGLE_GRAIN)
def test_where_over_one_record(query, empty, null, present):
    assert _run(EMPTY, query) == empty
    assert _run(NULL_X, query) == null
    assert _run(X47, query) == present


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where true select 1 as c;", [(1,)]),
        ("where x = x select 1 as c;", []),
        ("where true or x > 100 select 1 as c;", [(1,)]),
        ("where false or x > 100 select 1 as c;", []),
        ("where x > 100 or x < 50 select 1 as c;", []),
        ("where not (false and x > 1) select 1 as c;", [(1,)]),
        ("where (1 = 1 or x is null) and x > 3 select 1 as c;", []),
        ("where true or x > 100 select count(x) as n;", [(0,)]),
        ("select 1 as c;", [(1,)]),
        ("select x, 1 as c;", [(None, 1)]),
        ("where x > 100 select 1 as c;", []),
        ("where x > 100 select 1 as c, count(x) as n;", [(1, 0)]),
        ("select x, one;", [(None, 1)]),
        ("select x, through;", [(None, 99)]),
        ("select x, count(x) by * as n;", [(None, 0)]),
        ("where x > 100 select x, through;", []),
    ],
)
def test_no_records(query, expected):
    assert _run(EMPTY, query) == expected


@pytest.mark.parametrize(
    "select,qualifying,none",
    [
        ("count(1) as n", [(1,)], [(0,)]),
        ("sum(1) as n", [(1,)], [(None,)]),
        ("count(x) as n", [(5,)], [(0,)]),
        ("1 as c, count(x) as n", [(1, 5)], [(1, 0)]),
        ("count(fun) as n", [(1,)], [(0,)]),
        ("sum(fun) as n", [(47,)], [(None,)]),
    ],
)
def test_aggregate_reads_its_arguments_grain(select, qualifying, none):
    assert _run(FIVE, f"where x > 100 select {select};") == qualifying
    assert _run(FIVE, f"where x > 1000 select {select};") == none


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where fun > 50 select fun, count(fun) as n;", [(47, 0)]),
        ("where fun > 50 select through, count(id) as n;", [(99, 0)]),
        ("where fun > 50 select count(id) as n;", [(0,)]),
        ("where fun > 40 and x > 1 select count(id) as n;", [(1,)]),
        ("where fun > 50 and x > 1 select count(id) as n, sum(1) as s;", [(0, None)]),
        ("where x > 1000 select through, count(x) as n;", [(99, 0)]),
        ("where x > 100 select count(x) + 1 as n;", [(1,)]),
        ("where x > 100 select sum(1) + 1 as n;", [(None,)]),
        ("where 47 > 50 select 47 as f, count(id) as n;", [(47, 0)]),
        ("where fun > 50 select fun;", []),
        ("where x > 100 select x, count(x) by * as n;", [(None, 0)]),
        ("where x > 100 select x, 1 as c, count(x) by * as n;", [(None, 1, 0)]),
        ("where x > 1 select id, count(id) by * as n;", [(2, 1)]),
        ("where x > 100 select x;", []),
    ],
)
def test_scalars_beside_filtered_rows(query, expected):
    assert _run(X12, query) == expected


CONSTANT_VALUES = {
    "literal": "auto value <- 47;",
    "const": "const value <- 47;",
    "stored": "auto value <- fun;",
}


@pytest.mark.parametrize("value", CONSTANT_VALUES.values(), ids=CONSTANT_VALUES)
@pytest.mark.parametrize(
    "where,expected", [("x > 1", [(1, 47)]), ("x > 100", [(0, None)])]
)
def test_storage_independence(value, where, expected):
    query = f"where {where} select count(value) as n, sum(value) as s;"
    assert _run(X12 + value, query) == expected


TOTAL = "auto total <- count(id) by *;"
STORED_TOTAL = TOTAL + """
datasource totals (total: total) query '''select 2 as total''';
"""


@pytest.mark.parametrize("total", [TOTAL, STORED_TOTAL], ids=["computed", "stored"])
@pytest.mark.parametrize(
    "query,expected",
    [
        ("select total;", [(2,)]),
        ("where x > 1 select total;", [(1,)]),
        ("where x > 100 select total;", [(0,)]),
    ],
)
def test_total_reads_its_population(total, query, expected):
    assert _run(X12 + total, query) == expected


@pytest.mark.parametrize(
    "query,expected",
    [
        ("select city, count(tree) as n;", [(1, 2), (2, 1), (3, 0)]),
        ("where pop > 5 select city, count(tree) as n;", [(1, 2), (3, 0)]),
        ("where pop > 5 select city, sum(height) as s;", [(1, 15), (3, None)]),
        (
            "where pop > 5 select city, coalesce(sum(height), 0) as s;",
            [(1, 15), (3, 0)],
        ),
        ("where x > 100 select city, count(tree) as n;", [(1, 1), (2, 1)]),
        (
            "where x > 100 or pop > 5 select city, count(tree) as n;",
            [(1, 2), (2, 1), (3, 0)],
        ),
        ("where pop > 100 select city, count(tree) as n;", []),
        ("where pop > 100 select city, count(tree) by * as n;", [(None, 0)]),
        ("where pop > 5 select city, count(tree) by * as n;", [(1, 2), (3, 2)]),
        ("where x > 100 select count(city) as n;", [(2,)]),
        ("where x > 100 or pop > 5 select count(tree) as n;", [(3,)]),
        ("where x > 1000 and pop > 5 select 1 as c, count(tree) as n;", [(1, 0)]),
    ],
)
def test_multi_grain(query, expected):
    assert _run(TOWNS, query) == sorted(expected, key=str)


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where fun > 50 select (count(id)) as n;", [(0,)]),
        ("where fun > 50 select count(id) > 0 as b;", [(False,)]),
        ("where (fun > 50 and x > 1) select count(id) as n;", [(0,)]),
        ("where (fun > 40 and x > 1) select count(id) as n;", [(1,)]),
        ("where coalesce(null, 1) = 1 or x > 100 select 1 as c;", [(1,)]),
        ("where 'a' = 'b' or x > 1 select count(id) as n;", [(1,)]),
    ],
)
def test_totals_gated_through_expressions(query, expected):
    assert _run(X12, query) == expected


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where max(x) by * > 1000 select tree, count(tree) by * as n;", [(None, 0)]),
        (
            "where max(x) by * > 100 select tree, count(tree) by * as n;",
            [(1, 3), (2, 3), (3, 3)],
        ),
        ("where avg(x) by * is null select tree, max(x) by * as m;", [(None, None)]),
        (
            "where count(tree) by * > 5 select tree, count(tree) by * * 2 as n;",
            [(None, 0)],
        ),
        (
            (
                "where max(x) by * > 1000 select tree, count(tree) by * as n,"
                " max(x) by * as m;"
            ),
            [(None, 0, None)],
        ),
        (
            "where max(x) by city > 1000 select tree, count(tree) by * as n;",
            [(None, 0)],
        ),
        ("where max(x) by city > 250 select tree, count(tree) by * as n;", [(3, 1)]),
    ],
)
def test_keyed_total_under_aggregate_where(query, expected):
    assert _run(TOWNS, query) == sorted(expected, key=str)


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            (
                "with r as select max(pop) as m where pop > 1000;"
                " select r.m, sum(r.m) by * as t where r.m is not null;"
            ),
            [(None, None)],
        ),
        (
            (
                "with r as select count(city) by * as n where pop > 1000;"
                " with s as select r.n, avg(r.n) as a where max(r.n) by * > 3;"
                " select s.n, s.a;"
            ),
            [],
        ),
        (
            (
                "with r as select city, max(pop) by * as t where pop > 1000;"
                " select r.city, r.t where r.t is null;"
            ),
            [(None, None)],
        ),
    ],
)
def test_a_rowset_body_pads_on_its_own(query, expected):
    assert _run(TOWNS, query) == expected


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            (
                "with r as select city, count(city) as n, avg(pop) by * as a"
                " where city = 9; select r.n;"
            ),
            [(0,)],
        ),
        (
            (
                "with r as select city, count(city) as n, avg(pop) by * as a"
                " where city = 9; select r.n, r.a;"
            ),
            [(0, None)],
        ),
        (
            (
                "with r as select city, count(tree) as n, avg(pop) by * as a"
                " where pop > 1000; select r.n;"
            ),
            [(0,)],
        ),
    ],
)
def test_a_count_beside_its_bodys_total_counts_nothing(query, expected):
    assert _run(TOWNS, query) == expected


NO_TOWNS = TOWNS.replace("as t(city, pop)", "as t(city, pop) where 1 = 0").replace(
    "as t(tree, x, height, city)", "as t(tree, x, height, city) where 1 = 0"
)


@pytest.mark.parametrize(
    "truth",
    [
        "1 = 1",
        "1 in (1, 2)",
        "2 between 1 and 3",
        "one = 1",
        "upper('a') = 'A'",
        "1 + 1 = 2",
        "1 is not null",
        "not (1 = 2)",
        "case when 1 = 1 then true else false end",
    ],
)
@pytest.mark.parametrize(
    "select,expected",
    [("1 as c", [(1,)]), ("fun", [(47,)]), ("x, 1 as c", [(None, 1)])],
)
def test_a_truth_of_no_record_is_the_engines_to_tell(truth, select, expected):
    assert _run(EMPTY, f"where {truth} or x > 100 select {select};") == expected
    assert _run(EMPTY, f"where not ({truth}) or x > 100 select {select};") == []
    assert _run(EMPTY, f"where {truth} and x > 100 select {select};") == []


@pytest.mark.parametrize(
    "where,expected",
    [
        ("coalesce(1, x) = 1", [(1,)]),
        ("coalesce(null, 1, x) = 1", [(1,)]),
        ("not (coalesce(1, x) = 2)", [(1,)]),
        ("coalesce(null, x) = 1", []),
        ("coalesce(x, 1) = 1", []),
        ("not (coalesce(null, x) = 2)", []),
        ("not (x > 1)", []),
        ("fun > 40 or x > 100", [(1,)]),
        ("true then where 1 = 1 or x > 1", [(1,)]),
    ],
)
def test_a_part_unknown_of_no_record_is_no_answer(where, expected):
    assert _run(EMPTY, f"where {where} select 1 as c;") == expected


def test_a_truth_beside_a_rowset_column():
    query = "with r as select x, id; where 1 = 1 or r.x > 1 select 1 as c;"
    assert _run(EMPTY, query) == [(1,)]


def test_a_truth_beside_an_empty_parent():
    query = "where 1 in (1, 2) or pop > 15 select tree, 1 as c;"
    assert _run(NO_TOWNS, query) == [(None, 1)]


def test_a_condition_on_a_record_plans_no_anchor():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(EMPTY)
    sql = executor.generate_sql("where x > 100 select 1 as c;")[-1]
    assert "FULL JOIN" not in sql
