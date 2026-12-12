"""A WHERE on a `subset join`'s superset side applies upstream, on the superset
rowset itself, as it does on a raw table's scan: the joined rows are the
superset's, so filtering them there keeps the same rows."""

from tests.discovery.test_oracle_sweep_laws import executor


def _plan(query: str) -> tuple[str, list[tuple]]:
    ex = executor("base")
    sql = ex.generate_sql(query)[-1]
    return sql, [tuple(r) for r in ex.execute_raw_sql(sql).fetchall()]


def _final_select(sql: str) -> str:
    return sql[sql.rindex(")\nSELECT") :]


def test_superset_filter_is_the_rowsets_having():
    sql, rows = _plan("""
with r as select tree_form, tree_id, max(height) as v0, count(tree_id) as v1 where species != 'Acer';
rowset t <- select tree_form, max(height) as w0;
select r.v1, t.w0, avg(t.w0) as p0 subset join r.tree_form = t.tree_form
where t.w0 is not null order by t.w0 asc;
""")
    assert rows == [(1, 2, 2), (1, 7, 7)]
    assert 'HAVING\n    "t_w0" is not null' in sql
    assert "JOIN" not in _final_select(sql)


def test_subset_side_rows_without_an_anchor_drop():
    sql, rows = _plan("""
rowset r <- select city, city ? max(height) by * is not null as v0 where tree_id in (tree_id ? coalesce(tree_form, 'none') = 'broadleaf' and height is not null);
rowset t <- select city, max(height) as w0, sum(height) as w1 where height > 2;
select t.w0, r.city, r.v0, rank r.v0 over t.w0 order by max(t.w1) by t.w0, r.city, r.v0 asc nulls last as p0, sum(t.w1) as p1
subset join r.city = t.city where sum(t.w0) by * > 5 order by t.w0;
""")
    assert rows == [(5, "A", "A", 1, 8), (7, "B", "B", 1, 7)]
    assert "FULL JOIN" not in sql


def test_superset_filter_over_a_renamed_key_shares_the_scan():
    sql, rows = _plan("""
with r as select tag, max(min(height) by tag) over (order by min(height) by tag desc nulls last) as v0, sum(height ? city in (city ? avg(height) by city, species is not null)) as v1 order by coalesce(v0, -1) desc nulls first, v1 desc nulls last, tag asc nulls last, v0 asc nulls first limit 2;
with t as select tag, species, count(tree_id) as w0 where city = 'B';
select t.species, r.v1 subset join r.tag = t.tag where t.species is null;
""")
    assert rows == []
    assert sql.count('as "trees"') == 1


CHAIN = """
rowset r <- select city, count(tree_id) as v0 where species = 'Tilia';
rowset t <- select city, max(height) as w0 where {t_where};
rowset u <- select city, count(tree_id) as x0;
select u.city, u.x0, t.w0, r.v0
subset join r.city = t.city
subset join t.city = u.city
where {where} order by u.city;
"""


def test_filter_on_a_superset_that_is_a_subset_holds_on_its_padding():
    sql, rows = _plan(CHAIN.format(t_where="city = 'A'", where="t.w0 is null"))
    assert rows == [("B", 2, None, 1)]
    assert "HAVING" not in sql


def test_filter_on_a_superset_that_is_a_subset_rejects_its_padding():
    _, rows = _plan(CHAIN.format(t_where="height > 2", where="t.w0 < 6"))
    assert rows == [("A", 4, 5, None)]


def test_filter_on_the_outermost_superset_is_its_having():
    sql, rows = _plan(CHAIN.format(t_where="city = 'A'", where="u.x0 > 2"))
    assert rows == [("A", 4, 5, None)]
    assert 'HAVING\n    count("trees"."tree_id") > 2' in sql
    assert "WHERE" not in _final_select(sql)
