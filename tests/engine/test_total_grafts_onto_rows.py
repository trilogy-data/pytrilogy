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
