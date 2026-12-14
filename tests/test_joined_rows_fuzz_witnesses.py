"""Scoped-join queries outside the oracle sweep's generator: each broke under
a rule the joined-rows host had made unnecessary."""

from tests.discovery.test_oracle_sweep_laws import executor


def _rows(query: str) -> list[tuple]:
    ex = executor("base")
    sql = ex.generate_sql(query)[-1]
    return sorted((tuple(r) for r in ex.execute_raw_sql(sql).fetchall()), key=repr)


def test_subset_where_on_the_superset_side_pads_no_row_at_final():
    assert _rows("""
rowset r <- select tag, city, tag ? max(height) by * is not null as v2, max(height) as v0 where height > 2;
rowset t <- select tag, count(tree_id) as w0;
select r.tag, r.city, t.w0, r.v2, rank r.tag over r.tag order by r.v0 asc nulls last as p0
subset join r.tag = t.tag where coalesce(t.w0, 0) = 0 or t.tag = 'A';
""") == []


def test_window_beside_a_total_over_filtered_key_rowsets_renders():
    assert _rows("""
with r as select tag, city, max(height) as v0, species ? species in (species ? height between 3 and 7) as v2 where city = 'A';
rowset t <- select tag, count(tree_id) ? tree_form is null as w3, sum(height) as w0 where city = 'A';
select r.tag, r.v0, t.w3, t.tag, sum(t.w3) by * as p0, rank r.city over r.tag order by r.city asc nulls last as p1
union join t.tag = r.tag where coalesce(t.w0, 0) = 0 or t.tag = 'A';
""") == [("y", None, None, "y", None, 1)]


def test_window_over_one_side_carries_the_other_sides_join_key():
    assert _rows("""
with r as select tag, tag ? max(height) by * is not null as v2, max(height) as v0;
rowset t <- select tag, tree_id, sum(height) by tag as w1, count(tree_id) ? tree_form is null as w3 where city = 'A';
select r.tag, t.w3, row_number t.w3 order by count(t.w1) by t.tree_id, t.w1 desc as p0
subset join t.tag = r.tag where t.w1 is null and min(t.w1) by r.v0 is null;
""") == [("y", None, 1)]
