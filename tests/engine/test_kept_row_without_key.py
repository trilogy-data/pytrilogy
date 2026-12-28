"""A WHERE may keep a row with none of the select's keys, a city with no trees:
with no key kept, the select's scalars still have that row
(`formal/Trilogy/Population.lean`, `padded`). The padded row has no rank."""

from itertools import product

import pytest

from trilogy import Dialects

MODEL = """
key region int;
property region.climate int;
key city int;
property city.pop int;
key tree int;
property tree.x int;
property <*>.fun int;
root datasource f (fun: fun) query '''select 47 as fun''';
datasource regions (region: region, climate: climate) grain (region)
query '''select * from (values (7, 70), (8, 80)) as t(region, climate)''';
datasource cities (city: city, pop: pop, region: {region}region) grain (city)
query '''select * from (values (1, 10, 7), (2, 1, 7), (3, 20, 8)) as t(city, pop, region)''';
datasource trees (tree: tree, x: x, city: {city}city) grain (tree)
query '''select * from (values (1, 200, 1), (2, 5, 1), (3, 300, 2)) as t(tree, x, city)''';
"""

NO_TREES = ("pop > 15", "city = 3", "city in (3, 4)", "pop > 15 or tree.x > 1000")
SOME_TREES = "pop > 5"
NOTHING = ("pop > 100", "pop > 15 and tree.x > 1", "pop > 15 and fun > 50")

# columns, how to read them off a rowset, and their values on the kept row
SCALARS = (
    ("tree, 1 as c", "r.tree, r.c", (None, 1)),
    ("tree, fun", "r.tree, r.fun", (None, 47)),
    ("tree, fun + 1 as c", "r.tree, r.c", (None, 48)),
    ("tree.x, 1 as c", "r.x, r.c", (None, 1)),
    ("tree, count(tree.x) as n, 1 as c", "r.tree, r.n, r.c", (None, 0, 1)),
    ("tree, coalesce(tree.x, 0) as n, fun", "r.tree, r.n, r.fun", (None, 0, 47)),
)
TOTALS = (
    ("tree, count(1) by * as n", "r.tree, r.n", (None, 1)),
    ("tree, count(fun) by * as n", "r.tree, r.n", (None, 1)),
)


def run(query: str, city: str = "~", region: str = "") -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(city=city, region=region))
    rows = executor.execute_text(query)[-1].fetchall()
    return sorted((tuple(r) for r in rows), key=str)


def select(where: str, columns: str, read: str, body: bool) -> str:
    if body:
        return f"with r as where {where} select {columns}; select {read};"
    return f"where {where} select {columns};"


@pytest.mark.parametrize("body", (False, True))
@pytest.mark.parametrize("where,case", tuple(product(NO_TREES, SCALARS + TOTALS)))
def test_a_kept_row_without_a_key_is_one_row(where, case, body):
    columns, read, expected = case
    assert run(select(where, columns, read, body)) == [expected]


@pytest.mark.parametrize("body", (False, True))
@pytest.mark.parametrize("where,case", tuple(product(NOTHING, SCALARS)))
def test_no_kept_row_is_no_row(where, case, body):
    columns, read, _ = case
    assert run(select(where, columns, read, body)) == []


@pytest.mark.parametrize("body", (False, True))
def test_a_kept_key_drops_the_row_without_one(body):
    query = select(SOME_TREES, "tree, 1 as c", "r.tree, r.c", body)
    assert run(query) == [(1, 1), (2, 1)]


def test_keys_alone_have_no_row_without_one():
    assert run("where pop > 15 select tree, tree.x;") == []


@pytest.mark.parametrize("where", ("climate > 75", "climate > 75 and pop > 15"))
def test_a_key_two_sources_up(where):
    assert run(f"where {where} select tree, 1 as c;") == [(None, 1)]


def test_a_region_with_no_city():
    query = "where climate > 75 select city, 1 as c;"
    assert run(query, region="~") == [(3, 1)]


def test_a_complete_key_plans_no_kept_row():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(city="", region=""))
    assert (
        "RIGHT OUTER"
        not in executor.generate_sql("where pop > 15 select tree, 1 as c;")[-1]
    )


def test_a_frozen_environment_plans_one():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(city="~", region=""))
    _, parsed = executor.environment.parse("where pop > 15 select tree, 1 as c;")
    executor.environment.freeze()
    planned = executor.generator.generate_queries(executor.environment, parsed)
    rows = executor.execute_raw_sql(executor.generator.compile_statement(planned[-1]))
    assert [tuple(r) for r in rows.fetchall()] == [(None, 1)]


RANKS = ("rank(tree)", "row_number(tree)", "dense_rank(tree)")
ORDERS = ("tree.x desc", "s desc", "tree.x + s desc")


@pytest.mark.parametrize("where", ("pop > 100", "fun > 50", "fun > 50 and pop > 5"))
@pytest.mark.parametrize("rank,order", tuple(product(RANKS, ORDERS)))
def test_the_row_padded_beside_a_total_has_no_rank(rank, order, where):
    named = f"auto s <- count(tree) by *; auto w <- {rank} over (order by {order});"
    assert run(f"{named} where {where} select tree, s, w;") == [(None, 0, None)]
    body = f"{named} with r as where {where} select tree, s, w; select r.tree, r.w;"
    assert run(body) == [(None, None)]


@pytest.mark.parametrize(
    "value,expected", (("w + 1", None), ("coalesce(w, 9)", 9), ("w is null", True))
)
def test_a_value_over_the_missing_rank(value, expected):
    query = f"""auto s <- count(tree) by *;
    auto w <- rank(tree) over (order by tree.x + s desc);
    where pop > 100 select tree, s, {value} as v;"""
    assert run(query) == [(None, 0, expected)]


def test_a_window_count_over_no_rows_is_zero():
    query = """auto s <- count(tree) by *;
    auto w <- count(tree) over (order by tree.x + s desc);
    where pop > 100 select tree, s, w;"""
    assert run(query) == [(None, 0, 0)]


@pytest.mark.parametrize("scalar", ("1", "fun"))
def test_the_row_padded_over_an_empty_source_has_no_rank(scalar):
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text("""key id int; property id.x int; property <*>.fun int;
    root datasource f (fun: fun) query '''select 47 as fun''';
    datasource t (id: id, x: x) grain (id) query '''select 1 as id, 2 as x where false''';
    auto w <- rank(id) over (order by x desc);""")
    rows = executor.execute_text(f"select id, {scalar} as c, w;")[-1].fetchall()
    assert [(r[0], r[2]) for r in rows] == [(None, None)]


def test_kept_rows_keep_their_rank():
    query = """auto s <- count(tree) by *;
    auto w <- rank(tree) over (order by tree.x + s desc);
    where pop > 5 select tree, s, w;"""
    assert run(query) == [(1, 2, 1), (2, 2, 2)]


@pytest.mark.parametrize(
    "city,address",
    [
        ("address city_t", "address tree_t"),
        ("query '''select * from city_t'''", "query '''select * from tree_t'''"),
    ],
)
@pytest.mark.parametrize("where,rows", [("1", [(1, 1), (2, 1)]), ("3", [(None, 1)])])
def test_the_kept_row_reads_an_inlined_table(
    city: str, address: str, where: str, rows: list[tuple]
):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_raw_sql("""create table city_t as
        select * from (values (1, 10), (2, 1), (3, 20)) as t(city, pop)""")
    executor.execute_raw_sql("""create table tree_t as
        select * from (values (1, 1), (2, 1), (3, 2)) as t(tree, city)""")
    executor.parse_text(f"""key city int; property city.pop int; key tree int;
        datasource c (city: city, pop: pop) grain (city) {city};
        datasource tr (tree: tree, city: ~city) grain (tree) {address};""")
    result = executor.execute_text(f"where city = {where} select tree, 1 as c;")
    assert sorted(tuple(r) for r in result[-1].fetchall()) == rows
