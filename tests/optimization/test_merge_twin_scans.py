"""Two scans of one table under one WHERE read the same rows once, and a scan
under a WHERE reads an unfiltered twin rather than the table again.

The planner names a scan before predicate pushdown moves the WHERE onto it,
so a scan filtered at plan time survived beside its pushdown-filtered twin
(expressions 362641, 364578: the trees read twice under `tag = 'x'`)."""

import pytest

from tests.discovery.test_oracle_sweep_laws import executor, normalize
from trilogy.constants import CONFIG

QUERY = (
    "select tree_id, count_distinct(tag) / count(tree_id) by city as v0,"
    " sum(height * 2) / count(tree_id) by tree_form as v1,"
    " sum(height) / count(tree_id) as v2 where tag = 'x';"
)
ROWS = [
    ("a1", 1 / 3, 3, 3),
    ("a3", 1 / 3, 5, 5),
    ("a4", 1 / 3, None, None),
    ("b2", 1, 4, 2),
]


def _scans(sql: str) -> int:
    return sql.count('as "trees"')


def test_twin_scans_read_the_table_once():
    ex = executor("base")
    sql = ex.generate_sql(QUERY)[-1]
    assert _scans(sql) == 1, sql
    assert normalize(ex.execute_raw_sql(sql).fetchall()) == normalize(ROWS)


def test_twin_scans_without_the_rule_read_it_twice():
    ex = executor("base")
    CONFIG.optimizations.merge_twin_scans = False
    try:
        sql = ex.generate_sql(QUERY)[-1]
    finally:
        CONFIG.optimizations.merge_twin_scans = True
    assert _scans(sql) == 2
    assert normalize(ex.execute_raw_sql(sql).fetchall()) == normalize(ROWS)


GROUPED = (
    "select tree_form, max(height) by * / count(tree_id) by tree_form as v0,"
    " min(height) as v1 where city = 'B';"
)


def test_grouped_scan_groups_its_row_twin():
    ex = executor("base")
    sql = ex.generate_sql(GROUPED)[-1]
    assert _scans(sql) == 1, sql
    assert normalize(ex.execute_raw_sql(sql).fetchall()) == normalize(
        [("broadleaf", 7, 7), ("linden", 7, 2)]
    )


def test_grouped_total_counts_repeated_rows():
    ex = executor("base")
    sql = ex.generate_sql(
        "select tree_form, count(tree_id) by * as n, max(height) as m"
        " where species in ('Acer', 'Ulmus');"
    )[-1]
    assert _scans(sql) == 1, sql
    assert normalize(ex.execute_raw_sql(sql).fetchall()) == normalize(
        [("broadleaf", 4, 7), (None, 4, None)]
    )


def test_summary_resum_keeps_its_partial_source():
    ex = executor("summary")
    sql = ex.generate_sql(
        "select city, species, tree_form, max(height) by city as v0 where city = 'A';"
    )[-1]
    assert normalize(ex.execute_raw_sql(sql).fetchall()) == normalize(
        [
            ("A", "Acer", "broadleaf", 5),
            ("A", "Quercus", "broadleaf", 5),
            ("A", "Ulmus", None, 5),
        ]
    )


FILTERED = [
    (
        (
            "select tree_id, height where city = 'A' and count(tree_id) by species > 1"
            " and max(height) by city < 6;"
        ),
        [("a1", 3), ("a2", None)],
    ),
    # expressions 650115, reduced
    (
        (
            "select city, min(height) as v0 where city = 'B'"
            " and avg(height) by species != 0 and count(tree_id) by city = 2;"
        ),
        [("B", 2)],
    ),
    # expressions 777104, reduced: the twin carries the table's NULL heights
    (
        (
            "select tree_id, height where height is not null"
            " and count_distinct(tag) by city >= count(tree_id) by city, species;"
        ),
        [("a1", 3), ("a3", 5), ("b1", 7), ("b2", 2)],
    ),
    # rowsets 2102, reduced: a WHERE reading a set made the scan a plain CTE
    # (its set feeder a parent), so the HAVING's set re-read the table
    (
        (
            "select tag, min(height) as v0 where city in (city ? sum(height) by"
            " city > 5) having tag in (tag ? max(height) by city > 4);"
        ),
        [("x", 2), ("y", 7)],
    ),
    (
        (
            "with r as select tag, min(height) as v0 where not (city in (city ?"
            " sum(height) by city <= 8)) having tag in (tag ? max(height) by city"
            " > 4); select r.tag, r.v0;"
        ),
        [("y", 7), ("x", 2)],
    ),
]


@pytest.mark.parametrize("query, expected", FILTERED)
def test_filtered_scan_reads_its_unfiltered_twin(query: str, expected: list[tuple]):
    ex = executor("base")
    sql = ex.generate_sql(query)[-1]
    assert _scans(sql) == 1, sql
    assert normalize(ex.execute_raw_sql(sql).fetchall()) == normalize(expected)


HAVING = [
    # filters 0.3.534 lead: the grouped scan's HAVING kept it off its row twin
    (
        (
            "select tree_form, height ? tree_id in (tree_id ? max(height) by city,"
            " species is not null) as f where height between 2 and 5;"
        ),
        [("broadleaf", 5), ("broadleaf", 3), ("linden", 2)],
    ),
]


@pytest.mark.parametrize("query, expected", HAVING)
def test_grouped_scan_keeps_its_having_over_its_row_twin(
    query: str, expected: list[tuple]
):
    ex = executor("base")
    sql = ex.generate_sql(query)[-1]
    assert _scans(sql) == 1, sql
    assert normalize(ex.execute_raw_sql(sql).fetchall()) == normalize(expected)


ROWSET_OVER_GROUP = (
    "with r as select city, row_number() over (partition by city) as v0, "
    "max(max(height) by city, species, tree_form) as v1, count max(height) by "
    "city order by min(height) by city asc nulls last, city asc nulls first as v2 "
    "where city in (city ? max(height) by city, species - count_distinct(tag) by "
    "city > 3) having v2 != 1;\n"
    "with t as select city, count(tree_id) as w0, sum(height) as w1 where height > 2;\n"
    "select r.v1, t.w0, min(t.w1) as p0 subset join r.city = t.city "
    "where r.v1 is not null;"
)


def test_a_rowset_folded_into_a_grouped_scan_reads_its_twin_rows():
    ex = executor("base")
    sql = ex.generate_sql(ROWSET_OVER_GROUP)[-1]
    assert _scans(sql) == 1, sql
    assert ex.execute_raw_sql(sql).fetchall() == []
