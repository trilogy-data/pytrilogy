"""The two statements `narrow_directional_join_types` narrows that no other
pass does (seam 93 of docs/query_gen_simplification_audit_2026_10.md)."""

import re

from tests.discovery.test_rollup_resolution_laws import BASE
from trilogy import Dialects

UNION_UNDER_A_GATE = (
    "with r as select city, species, tree_form, min(sum(height) by city, species, "
    "tree_form) over (order by sum(height) by city, species, tree_form desc nulls "
    "last, city desc nulls last, tree_form asc nulls last, species desc nulls last) "
    "as v0 where tree_id in (tree_id ? min(height) by * > 6) having species in "
    "(species ? tree_form is null) order by v0 * -1 asc nulls first, v0 asc nulls "
    "first, city asc nulls first, tree_form desc nulls last, species desc nulls "
    "last limit 2;\n"
    "with t as select species, sum(height) as w0;\n"
    "select r.tree_form, t.w0, sum(t.w0) as p0 union join r.species = t.species "
    "where min(t.w0) by t.species <= 6 and r.species = 'Tilia' having p0 >= 1;"
)

TOTAL_GATE = (
    "select tree_id, max(height ? (count_distinct(tag) by species - count(tree_id) "
    "by * < 0 and species in ('Acer', 'Ulmus'))) as v0, count(tree_id ? sum(height) "
    "by * is not null) as v1, tall as v2 where count(tree_id) by * = 10;"
)


def _joins_and_rows(query: str) -> tuple[list[str], list[tuple]]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(BASE)
    sql = executor.generate_sql(query)[-1]
    joins = re.findall(r"(INNER|LEFT OUTER|RIGHT OUTER|FULL) JOIN", sql)
    return joins, [tuple(r) for r in executor.execute_raw_sql(sql).fetchall()]


def test_a_gate_over_one_union_side_joins_that_side_inner():
    joins, rows = _joins_and_rows(UNION_UNDER_A_GATE)
    assert joins == ["INNER"] * 3 + ["RIGHT OUTER"]
    assert rows == [(None, 2, 2)]


def test_a_total_gate_joins_its_totals_inner():
    joins, rows = _joins_and_rows(TOTAL_GATE)
    assert joins == ["INNER"] * 8
    assert rows == []
