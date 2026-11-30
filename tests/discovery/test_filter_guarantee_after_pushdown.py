"""A filter's CASE is elided where its predicate holds on every row
(`execute.filter_case_elided`). Predicate pushdown can move a CTE's own WHERE
into a parent's HAVING, wholly or atom by atom, or into a grandparent's that
a projection passes through; the guarantee is the same after the move. With
`MergeIrrelevantGroupBy` off, the planned set's distinct over the per-key
group stays, and that group collapsed the filter (`MAX(CASE ...)`) once its
WHERE had moved, a collapse decided by pushdown rather than by the plan
(seam 49)."""

import pytest

from tests.discovery.test_oracle_compositions_laws import shape4
from tests.discovery.test_oracle_filters_laws import shape6
from tests.discovery.test_oracle_sweep_laws import executor, normalize
from trilogy.constants import CONFIG


@pytest.mark.parametrize(
    "shape, seed",
    [
        # `count(tree_id) by city < 3`: the whole WHERE moves to the count's HAVING
        (shape4, 10082),
        # `min(height) by tree_form > count(tree_id) by species and max(height)
        # by city, tree_form is not null`: one atom moves, the other stays
        (shape4, 22386),
        # `avg(height) by city, species < 3`: the HAVING is a grandparent's,
        # through a projection joining it INNER
        (shape6, 9743),
    ],
)
def test_a_guarantee_moved_by_pushdown_keeps_the_case_elided(shape, seed, monkeypatch):
    monkeypatch.setattr(CONFIG.optimizations, "merge_irrelevant_group_by", False)
    query, expected = shape(seed)
    sql = executor("base").generate_sql(query)[-1]
    assert "max(CASE" not in sql, sql
    assert normalize(executor("base").execute_raw_sql(sql).fetchall()) == normalize(
        expected
    )
