"""A total and the rows beside it read what both need once."""

import pytest

from trilogy import Dialects, Executor

MODEL = """
key species string;
property species.form string;
key tree_id int;
property tree_id.tall bool;
property tree_id.height int;

datasource enrichment (species: species, form: ?form)
grain (species)
query '''select 'oak' as species, 'broadleaf' as form
union all select 'pine', 'conifer' union all select 'fern', null''';

datasource trees (tree_id: tree_id, species: species, tall: ?tall, height: ?height)
grain (tree_id)
query '''select 1 as tree_id, 'oak' as species, true as tall, 9 as height
union all select 2, 'oak', false, 3 union all select 3, 'oak', true, 7
union all select 4, 'pine', true, 8''';
"""

SUMMARY = """
auto trees_per_species <- count(tree_id) by species;
datasource tree_counts (species: species, n: trees_per_species)
grain (species)
query '''select species, count(*) as n from (select 'oak' as species
union all select 'oak' union all select 'oak' union all select 'pine')
group by species''';
"""


def run(query: str, model: str = MODEL) -> tuple[str, list[tuple]]:
    executor: Executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    sql = executor.generate_sql(query)[-1]
    rows = [tuple(r) for r in executor.execute_raw_sql(sql).fetchall()]
    return sql, sorted(rows, key=str)


def keyed_joins(sql: str) -> int:
    return sum("JOIN" in line and "1=1" not in line for line in sql.splitlines())


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "where form = 'broadleaf' select tall, count(tree_id) by * as n;",
            [(False, 3), (True, 3)],
        ),
        (
            "where form = 'broadleaf' select tall, max(height) as h, count(tree_id) by * as n;",
            [(False, 3, 3), (True, 9, 3)],
        ),
        (
            "where form = 'palm' select tall, count(tree_id) by * as n;",
            [(None, 0)],
        ),
        (
            "where form = 'broadleaf' select tall, count(tree_id) by * as n having n > 5;",
            [],
        ),
    ],
)
def test_a_filter_join_is_built_once(query: str, expected: list[tuple]):
    sql, rows = run(query)
    assert rows == expected
    assert keyed_joins(sql) == 1, sql


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            (
                "where max(height) by * - count(tree_id) by species = 6 "
                "select tall, max(height) as h, count(tree_id) by * as n;"
            ),
            [(False, 3, 3), (True, 9, 3)],
        ),
        (
            (
                "where max(height) by * - count(tree_id) by species = 6 "
                "select count(tree_id) by * as n;"
            ),
            [(3,)],
        ),
        (
            (
                "where max(height) by * - count(tree_id) by species = 60 "
                "select tall, max(height) as h, count(tree_id) by * as n;"
            ),
            [(None, None, 0)],
        ),
    ],
)
def test_a_where_comparing_a_total_with_rows_is_built_once(
    query: str, expected: list[tuple]
):
    sql, rows = run(query)
    assert rows == expected
    assert keyed_joins(sql) == 1, sql


def test_a_gate_beside_that_where_still_gates_the_total():
    _, rows = run(
        "where max(height) by * - count(tree_id) by species = 6 "
        "and count(tree_id) by * >= 5 "
        "select species, max(height) as h, min(height) by * as m;"
    )
    assert rows == [(None, None, None)]


@pytest.mark.parametrize(
    "value,expected,padded",
    [
        ("height * sum(height) by species", [171, 57, 133, 64], None),
        ("6 * count(tree_id) / count(tree_id) by species", [2, 2, 2, 6], None),
        ("count(tree_id) * count(tree_id) by species", [3, 3, 3, 1], 0),
    ],
)
def test_a_value_over_two_aggregates_beside_a_total(
    value: str, expected: list[int], padded: int | None
):
    select = f"select tree_id, {value} as v, max(height) by * as m;"
    sql, rows = run(select)
    assert rows == [(i, v, 9) for i, v in enumerate(expected, 1)]
    assert keyed_joins(sql) == 1, sql
    assert run(f"where height > 100 {select}")[1] == [(None, padded, None)]


def test_a_negated_null_test_costs_what_the_plain_one_does():
    query = """
with r as select form, species, sum(height) as v where tall;
rowset t <- select form, count(tree_id) as w where height > 5;
select r.v, t.w, min(r.v) by r.v as p union join r.form = t.form where {};"""
    negated, plain = (
        run(query.format(test))
        for test in ("not (t.form is null)", "t.form is not null")
    )
    assert negated[1] == plain[1] == [(16, 2, 16), (8, 1, 8)]
    assert keyed_joins(negated[0]) == keyed_joins(plain[0])


def test_a_total_a_summary_answers_reads_it():
    sql, rows = run("select tall, count(tree_id) by * as n;", MODEL + SUMMARY)
    assert rows == [(False, 4), (True, 4)]
    assert "tree_counts" in sql, sql


TOWNS = """
key city int;
property city.pop int;
key tree int;
property tree.x int;

datasource cities (city: city, pop: ?pop)
grain (city)
query '''select 1 as city, 10 as pop union all select 2, 3 union all select 3, 20''';

datasource trees (tree: tree, city: ~city, x: ?x)
grain (tree)
query '''select 1 as tree, 1 as city, 5 as x union all select 2, 1, 200
union all select 3, 2, 300''';
"""


@pytest.mark.parametrize(
    "query,expected",
    [
        ("select tree, count(city) by * as n;", [(1, 3), (2, 3), (3, 3)]),
        (
            "where pop > 5 select tree, count(city) by * as n;",
            [(1, 2), (2, 2)],
        ),
        (
            "where pop > 5 select tree, count(tree) by * as m, count(city) by * as n;",
            [(1, 2, 2), (2, 2, 2)],
        ),
        ("where pop > 5 select tree, max(pop) by * as n;", [(1, 20), (2, 20)]),
        ("where pop > 15 select tree, count(city) by * as n;", [(None, 1)]),
        (
            "where pop > 5 select tree, pop, count(city) by * as n;",
            [(1, 10, 2), (2, 10, 2), (None, 20, 2)],
        ),
    ],
)
def test_a_total_counts_what_the_rows_do_not_show(query: str, expected: list[tuple]):
    assert run(query, TOWNS)[1] == expected


def test_totals_read_off_one_grouping_join_once():
    _, rows = run(
        "select min(height) by * * count_distinct(tall) as a, "
        "min(height) by * + max(count(tree_id) by species, form) as b, "
        "count_distinct(tall) as c "
        "where min(height) by species, tall <= count(tree_id) by * "
        "or species in (species ? coalesce(form, 'none') = 'none');"
    )
    assert rows == [(3, 4, 1)]


@pytest.mark.parametrize("gate,expected", [("> 1", [(1,)]), ("> 99", [(None,)])])
def test_an_aggregate_of_gated_groups_tests_the_gate_once(
    gate: str, expected: list[tuple]
):
    sql, rows = run(
        "select max(count(tree_id) by species, tall) as v "
        f"where sum(height) by * {gate} and height between 2 and 8;"
    )
    assert rows == expected
    assert keyed_joins(sql) == 0, sql


PARTIAL_KEY = """
key city int;
property city.pop int;
key tree int;
property tree.x int;
datasource cities (city: city, pop: pop) grain (city)
query '''select * from (values (1, 10), (2, 1), (3, 20)) as t(city, pop)''';
datasource trees (tree: tree, x: x, city: {binding}city) grain (tree)
query '''select * from (values (1, 200, 1), (2, 5, 1), (3, 300, 2)) as t(tree, x, city)''';
"""


@pytest.mark.parametrize("binding", ["~", ""])
@pytest.mark.parametrize(
    "query,expected",
    [
        ("where n > pop select city, count(tree) by * as n;", [(2, 1)]),
        (
            "where (count(tree) by *) > pop select city, count(tree) by * as n;",
            [(2, 1)],
        ),
        (
            "where (max(x) by *) > pop * 100 select city, sum(x) by * as s;",
            [(2, 300)],
        ),
        (
            "where (count(tree) by *) > pop select city, count(tree) by * as n, sum(x) by * as s;",
            [(2, 1, 300)],
        ),
    ],
)
def test_a_total_reads_the_rows_a_mixed_condition_keeps(
    binding: str, query: str, expected: list[tuple]
):
    _, rows = run(query, PARTIAL_KEY.format(binding=binding))
    assert rows == expected
