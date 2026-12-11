"""The five shapes `UpgradeOuterFromKeySetEquivalence` last narrowed, typed by
the planner alone (seam 92 of docs/query_gen_simplification_audit_2026_10.md)."""

import re

import pytest

from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects

OR_GATE = (
    "select city, tree_form, city ? city in (city ? count(tree_id) by city - "
    "min(height) by city, species = 3) as v0, sum(height) by city as v1 "
    "where sum(height) by city, species = 2 or sum(height) by city, species <= 8 "
    "order by v1 desc nulls first, v0 desc nulls first, city desc nulls first, "
    "tree_form asc nulls first limit 3;"
)

UNION_CUT_LEFT = (
    "with r as select city, height > 2 as big, max(height) as v0 where city = 'A';\n"
    "with t as select city, sum(height) as w0;\n"
    "select t.city, r.v0, t.w0, min(t.w0) by t.city as p0, max(t.w0) as p1 "
    "union join r.city = t.city where r.big = true;"
)

UNION_CUT_RIGHT = (
    "with r as select species, sum(height) as v0;\n"
    "rowset t <- select species, sum(height) as w0 where city = 'A';\n"
    "select r.species, r.v0, t.w0, count(t.w0) as c union join "
    "r.species = t.species where max(r.v0) by r.species < 8;"
)

SUBSET_CUT = (
    "with r as select city, case when tree_form = 'broadleaf' then 'b' else 'o' "
    "end as fc, height ? tree_id in (tree_id ? tag = 'x') as v0 "
    "where species in ('Acer', 'Ulmus') having v0 < 2;\n"
    "with t as select city, sum(height) as w0 where city = 'B';\n"
    "select t.w0, t.city, r.fc, max(t.w0) as p0 subset join r.city = t.city "
    "where r.v0 is not null;"
)

SUMMARY_GROUPS = (
    "select city, tree_form, min(height) as v0, min(min(height) by city, species, "
    "tree_form) / (max(height) - min(height)) as v1, count_distinct(tag) by city "
    "/ (max(height) - min(height)) as v2 where city in (city ? city = 'B');"
)


def _joins_and_rows(model: str, query: str) -> tuple[list[str], list[tuple]]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    sql = executor.generate_sql(query)[-1]
    joins = re.findall(r"(INNER|LEFT OUTER|RIGHT OUTER|FULL) JOIN", sql)
    rows = [tuple(r) for r in executor.execute_raw_sql(sql).fetchall()]
    return joins, sorted(rows, key=repr)


def test_a_disjunction_of_null_rejecting_gates_covers_its_totals():
    joins, rows = _joins_and_rows(BASE, OR_GATE)
    assert joins == ["INNER"] * 6
    assert rows == [
        ("A", "broadleaf", None, 8),
        ("B", "broadleaf", None, 9),
        ("B", "linden", None, 9),
    ]


@pytest.mark.parametrize("model", ["", SUMMARY])
def test_a_union_join_the_where_cuts_to_its_covered_side_joins_inner(model: str):
    joins, rows = _joins_and_rows(BASE + model, UNION_CUT_LEFT)
    assert joins.count("INNER") == 2, joins
    assert rows == [("A", 5, 8, 8, 8)]


def test_a_covered_right_beside_the_stream_holding_its_partners_joins_inner():
    joins, rows = _joins_and_rows(BASE, UNION_CUT_RIGHT)
    assert joins == ["LEFT OUTER", "RIGHT OUTER", "RIGHT OUTER", "INNER", "LEFT OUTER"]
    assert rows == [("Quercus", 5, 5, 1), ("Tilia", 2, None, 0)]


def test_a_subset_join_the_where_cuts_to_its_subset_side_joins_inner():
    joins, rows = _joins_and_rows(BASE, SUBSET_CUT)
    assert joins == ["INNER", "INNER", "INNER", "RIGHT OUTER", "INNER"]
    assert rows == []


def test_a_summary_table_holds_its_fact_tables_groups():
    joins, rows = _joins_and_rows(BASE + SUMMARY, SUMMARY_GROUPS)
    assert joins == ["INNER"] * 5
    assert rows == [("B", "broadleaf", 7, None, None), ("B", "linden", 2, None, None)]
