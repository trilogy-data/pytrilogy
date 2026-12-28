"""A total counts rows the select does not show: `select tree, count(city) by *`
counts the city with no trees and has no row for it
(`formal/Trilogy/Population.lean`, `padded`)."""

from itertools import combinations, product

import pytest

from trilogy import Dialects

MODEL = """
key region int;
property region.climate int;
key city int;
property city.pop int;
key tree int;
property tree.x int;
datasource regions (region: region, climate: climate) grain (region)
query '''select * from (values (7, 70), (8, 80), (9, 90)) as t(region, climate)''';
datasource cities (city: city, pop: pop, region: ~region) grain (city)
query '''select * from (values (1, 10, 7), (2, 1, 7), (3, 20, 8)) as t(city, pop, region)''';
datasource trees (tree: tree, x: x, city: ~city) grain (tree)
query '''select * from (values (1, 200, 1), (2, 5, 1), (3, 300, 2)) as t(tree, x, city)''';
"""

# WHERE -> its trees, and count(city), sum(pop), count(region) over what it keeps
TREES = {1: (200, 1), 2: (5, 1), 3: (300, 2)}
KEPT = {
    "": ((1, 2, 3), 3, 31, 3),
    "where pop > 5": ((1, 2), 2, 30, 2),
    "where climate > 1": ((1, 2, 3), 3, 31, 3),
    "where tree.x > 100 or pop > 15": ((1, 3), 3, 31, 2),
    # a WHERE's aggregate by city holds no city without trees: the total does
    "where count(tree) by city < 2": ((3,), 2, 21, 3),
}
TOTALS = (
    "count(city) by * as n",
    "sum(pop) by * as n",
    "count(region) by * as n",
)


def run(select: str, read: str, body: bool) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    query = f"with r as {select} select {read};" if body else select
    rows = executor.execute_text(query)[-1].fetchall()
    return sorted((tuple(r) for r in rows), key=str)


@pytest.mark.parametrize("body", (False, True))
@pytest.mark.parametrize("where,total", tuple(product(KEPT, range(3))))
def test_a_total_adds_no_row(where, total, body):
    trees, *totals = KEPT[where]
    select = f"{where} select tree, tree.x, {TOTALS[total]};"
    assert run(select, "r.tree, r.x, r.n", body) == [
        (t, TREES[t][0], totals[total]) for t in trees
    ]


@pytest.mark.parametrize("body", (False, True))
@pytest.mark.parametrize("where,total", tuple(product(KEPT, range(3))))
def test_a_shown_city_keeps_its_row(where, total, body):
    trees, *totals = KEPT[where]
    select = f"{where} select tree, city, {TOTALS[total]};"
    assert run(select, "r.tree, r.city, r.n", body) == [
        *((t, TREES[t][1], totals[total]) for t in trees),
        (None, 3, totals[total]),
    ]


@pytest.mark.parametrize("where", ("where climate > 1", "where pop > 5"))
def test_a_value_over_a_total_adds_no_row(where):
    trees, cities, *_ = KEPT[where]
    select = f"{where} select tree, count(city) by * + 1 as n;"
    assert run(select, "", False) == [(t, cities + 1) for t in trees]


@pytest.mark.parametrize(
    "climate,expected", ((75, (None, 3, 1)), (85, (None, None, 0)))
)
def test_no_tree_kept(climate, expected):
    select = f"where climate > {climate} select tree, city, count(city) by * as n;"
    assert run(select, "", False) == [expected]


def test_a_total_over_a_rowset_reads_all_its_rows():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    rows = executor.execute_text("""with r as select tree, city;
        select r.tree, count(r.city) by * as n;""")[-1].fetchall()
    assert {1, 2, 3} <= {tree for tree, _ in rows}
    assert {n for _, n in rows} == {3}


@pytest.mark.parametrize(
    "total,expected", (("count(city)", 1), ("sum(pop)", 20), ("max(climate)", 90))
)
def test_a_gate_only_a_treeless_city_passes(total, expected):
    select = f"where count(tree) by city = 0 select tree, {total} by * as n;"
    assert run(select, "", False) == [(None, expected)]


GATES = (
    "climate > 75",
    "tree.x > 100",
    "pop > 5",
    "count(tree) by city < 2",
    "sum(tree.x) by city > 250",
)
AGGREGATES = ("count(city)", "count(region)", "sum(tree.x)", "max(climate)")


@pytest.mark.parametrize("gate", GATES)
@pytest.mark.parametrize("totals", tuple(combinations(AGGREGATES, 2)))
def test_a_total_beside_another_is_itself(gate, totals):
    """The WHERE reaches both, through the cities neither may name."""
    where = f"where {gate} select"
    alone = [run(f"{where} {t} by * as n;", "", False)[0][0] for t in totals]
    first, second = totals
    beside = f"{where} {first} by * as n, {second} by * as m;"
    assert run(beside, "", False) == [tuple(alone)]


def test_a_filter_reaches_a_total_two_joins_away():
    select = "where climate > 75 select sum(tree.x) by * as n, max(climate) by * as m;"
    assert run(select, "", False) == [(None, 90)]
