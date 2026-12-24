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
