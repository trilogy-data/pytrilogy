"""A select beside a `by *` total whose WHERE keeps nothing is one row, every
value of it over no rows, in the select and in a rowset body alike."""

import re

import pytest

from trilogy import Dialects

TREES = """(1, 200, 7, 1), (2, 5, 8, 1), (3, 300, cast(null as int), 2)"""


def _model(where: str = "") -> str:
    return f"""
key city int;
property city.pop int;
key tree int;
property tree.x int;
property tree.height int;
const one <- 1;
property <*>.fs int;
property <*>.gs int;
datasource c (city: city, pop: pop) grain (city)
query '''select * from (values (1, 10), (2, 1), (3, 20)) as t(city, pop)''';
datasource tr (tree: tree, x: x, height: height, city: ~city) grain (tree)
query '''select * from (values {TREES}) as t(tree, x, height, city) {where}''';
root datasource sc (fs: fs, gs: gs) query '''select 47 as fs, 5 as gs''';
"""


POPULATED = _model()
NO_TREES = _model("where 1 = 0")

CASES = [
    (NO_TREES, "count(tree) by * > 5", "city", ["count(city) by *"], (0,)),
    (POPULATED, "count(tree) by * > 5", "pop", ["avg(pop) by *", "one"], (None, 1)),
    (POPULATED, "count(tree) by * > 5", "tree", ["(count(tree) by *) + fs"], (47,)),
    (
        NO_TREES,
        "count(tree) by * > 2",
        "pop",
        ["sum(x) by *", "fs + 1"],
        (None, 48),
    ),
    (POPULATED, "1 = 0", "pop", ["(count(tree) by *) + fs"], (47,)),
    (POPULATED, "1 = 0", "pop", ["max(height) by *", "one"], (None, 1)),
    (POPULATED, "fs < gs", "pop", ["one", "count(city) by *"], (1, 0)),
    (
        POPULATED,
        "fs > 50",
        "pop",
        ["count(tree) = 0", "(count(tree) by *) + 1", "max(height) by *"],
        (True, 1, None),
    ),
    (
        POPULATED,
        "x > 1000 and count(tree) by * > 2",
        "city",
        ["one + 1", "count_distinct(city) by *", "(count(tree) by *) + fs"],
        (2, 0, 47),
    ),
    (
        NO_TREES,
        "count(tree) by * > 2",
        "tree",
        ["count(city) by *", "count(tree) = 0"],
        (0, True),
    ),
]


def _rows(model: str, query: str, stored: bool = False) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    if stored:
        for n, body in enumerate(re.findall(r"query '''(.*?)'''", model, re.DOTALL)):
            executor.execute_raw_sql(f"create table stored_{n} as {body}")
            model = model.replace(f"query '''{body}'''", f"address stored_{n}")
    executor.parse_text(model)
    return [tuple(row) for row in executor.execute_text(query)[-1].fetchall()]


@pytest.mark.parametrize("stored", [False, True], ids=["query", "table"])
@pytest.mark.parametrize("body", [False, True], ids=["select", "body"])
@pytest.mark.parametrize("model,where,key,values,expected", CASES)
def test_every_value_is_on_the_padded_row(
    model, where, key, values, expected, body, stored
):
    columns = ", ".join(f"{v} as v{i}" for i, v in enumerate(values))
    query = f"where {where} select {key}, {columns};"
    if body:
        read = ", ".join(f"r.v{i}" for i in range(len(values)))
        query = f"rowset r <- {query} select r.{key}, {read};"
    assert _rows(model, query, stored) == [(None, *expected)]


def test_a_value_beside_a_total_of_kept_rows():
    query = (
        "where city = 3 select tree, avg(pop) by * as p, (count(tree) by *) + fs as t;"
    )
    assert _rows(POPULATED, query) == [(None, 20.0, 47)]


def test_a_renamed_constant_in_a_rowset():
    query = "rowset r <- select city, one as c; select r.c;"
    assert set(_rows(POPULATED, query)) == {(1,)}


def test_a_failed_gate_lets_no_row_through():
    query = "where fs < gs select pop, avg(pop) by * as p, one as c;"
    assert _rows(POPULATED, query) == [(None, None, 1)]


@pytest.mark.parametrize(
    "where,rows",
    [
        ("fs > 40", [(1, 505, 47), (2, 505, 47), (3, 505, 47)]),
        ("fs > 50", [(None, None, 47)]),
        ("fs < gs", [(None, None, 47)]),
    ],
)
def test_a_stored_table_gates_a_total(where: str, rows: list[tuple]):
    query = f"where {where} select city, sum(x) by * as total, fs;"
    assert sorted(_rows(POPULATED, query, stored=True)) == rows


NO_ROWS = NO_TREES.replace("as t(city, pop)", "as t(city, pop) where 1 = 0")
GATED = "count(tree) by * > 5"


@pytest.mark.parametrize("stored", [False, True], ids=["query", "table"])
@pytest.mark.parametrize("body", [False, True], ids=["select", "body"])
@pytest.mark.parametrize(
    "model,where,keys,values,rows",
    [
        # every total is beside the padded row, whichever holds the gate
        (
            POPULATED,
            GATED,
            ["tree"],
            ["count_distinct(city) by *", "(count(tree) by *) + fs"],
            {(None, 0, 47)},
        ),
        (
            POPULATED,
            GATED,
            ["tree", "city"],
            ["count(city) by *", "coalesce(sum(x) by *, 0)"],
            {(None, None, 0, 0)},
        ),
        (
            POPULATED,
            GATED,
            ["city", "pop"],
            ["sum(x ? height > 7) by *", "(sum(x) by *) + sum(x)"],
            {(None, None, None, None)},
        ),
        (
            NO_TREES,
            "count(tree) by * > 2",
            ["city", "pop"],
            ["fs + 1", "(count(tree) by *) + fs", "count(city) by *"],
            {(None, None, 48, 47, 0)},
        ),
        (
            NO_TREES,
            "fs > gs",
            ["tree"],
            ["count(city) by *", "(count(tree) by *) + fs"],
            {(None, 3, 47)},
        ),
        # and beside a kept row the other side of a join lacks
        (
            POPULATED,
            "pop in (10, 20)",
            ["tree", "city"],
            ["(max(x) by *) - x", "sum(x) by *", "count_distinct(city) by *"],
            {(1, 1, 0, 205, 2), (2, 1, 195, 205, 2), (None, 3, None, 205, 2)},
        ),
        (
            NO_ROWS,
            None,
            ["city", "pop"],
            ["(sum(x) by *) + sum(x)", "coalesce(sum(x) by *, 0)"],
            {(None, None, None, 0)},
        ),
        (
            POPULATED,
            None,
            ["city", "pop"],
            ["(sum(x) by *) + sum(x)", "coalesce(sum(x) by *, 0)"],
            {(1, 10, 710, 505), (2, 1, 805, 505), (3, 20, None, 505)},
        ),
    ],
)
def test_every_total_is_on_every_row(model, where, keys, values, rows, body, stored):
    named = [*keys, *(f"{v} as v{i}" for i, v in enumerate(values))]
    query = f"select {', '.join(named)};"
    if where:
        query = f"where {where} {query}"
    if body:
        read = [f"r.{c}" for c in [*keys, *(f"v{i}" for i in range(len(values)))]]
        query = f"rowset r <- {query} select {', '.join(read)};"
    got = _rows(model, query, stored)
    assert len(got) == len(rows)
    assert set(got) == rows


@pytest.mark.parametrize("beside", ["", ", (sum(x) by *) as total"])
@pytest.mark.parametrize(
    "value,expected",
    [("count(city)", 2), ("count_distinct(city)", 2), ("max(city)", 3)],
)
def test_a_total_of_a_key_does_not_change_with_its_siblings(
    value: str, expected: int, beside: str
):
    query = (
        f"where pop in (10, 20) select city, sum(x) as s, {value} by * as n{beside};"
    )
    got = {(row[0], row[2]) for row in _rows(POPULATED, query)}
    assert got == {(1, expected), (3, expected)}


@pytest.mark.parametrize("beside,row", [("", (None,)), ("x, ", (None, 5))])
def test_a_written_out_row_has_a_null_key_unless_shown_columns_decide_it(
    beside: str, row: tuple
):
    query = (
        f"where avg(x) by * is null select {beside}coalesce(x, 5) as k, "
        "count(tree) by * + 1 as n, count_distinct(city) by * as m;"
    )
    assert _rows(POPULATED, query) == [(*row, 1, 0)]


def test_a_written_out_row_reads_each_scalar_where_it_is_shown():
    query = (
        "where pop > 5 and fs > 50 select tree, city, "
        "count(city) by * as n, fs + 1 as f, x as v;"
    )
    assert _rows(POPULATED, query) == [(None, None, 0, 48, None)]


def test_a_renamed_constant_keeps_the_key():
    query = "where fs > 40 select city, one as c;"
    assert sorted(_rows(POPULATED, query)) == [(1, 1), (2, 1), (3, 1)]
