"""Reduced shapes of the open seeds 0.3.588 closed, each wrong on main.

- `windows` 34305 (`Windows.shared_producer_widened_fans_out`): a filter
  looked `v0` up off the node computing it and widened that node in place
  to `tree_id`; FINAL read the same node as one row per `(city, species)`,
  and every Acer tree of city A came back twice. 20332 without its HAVING:
  the final lookup on `(city, tree_form)` read the widened node per tree.
- `windows` 40037 (`Windows.stored_order_window_counts_ungated_rows`): a rank
  ordered by an aggregate a summary stores numbers the summary's rows, which
  no group gates; it ranked groups the WHERE rejected.
- `joins` 31210 and 72242 (`Rowsets.window_over_select_aggregate_claims_no_partition`):
  a window over a select-grain aggregate is one value per the select's
  rows, never per its partition. `city -> v0` dropped `v0` off a dedup that
  still grouped by it. The same claim put a `by t.city` count in the
  `(t.city, r.v0)` group: 20114's shape, where main's `min` was right only as
  `t.city` fixes its argument.
- `joins` 57199 (`Rowsets.grainless_rowset_column_is_no_constant`): a
  filtered key of a rowset is a component of its grain and carries none of
  its own; read as a constant, the rows under a rank were not deduped to
  the select's grain and the rank counted repeats.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3,
x), a2 (A, Acer, NULL, y), a3 (A, Quercus, 5, x), a4 (A, Ulmus, NULL, x), b1
(B, Acer, 7, y), b2 (B, Tilia, 2, x); Acer and Quercus are broadleaf, Tilia
linden, Ulmus has no form."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

LIMITED_WINDOW = (
    "with r as select city, height > 2 as big, count(min(height)) over "
    "(partition by city order by sum(height) asc nulls first) as v0; "
    "with t as select city, tree_id, sum(height) as w0 where height > 2; "
)

RUNNING_WINDOW = (
    "with r as select city, tree_form, sum count(tree_id) over city order by "
    "sum(height) desc nulls first as v0; with t as select city, max(height) as w0; "
)

CASES = [
    (
        RUNNING_WINDOW + "select t.city, r.v0, t.w0, min(t.w0) as p0, "
        "count(r.tree_form) by t.city as p1 union join r.city = t.city;",
        [("A", 1, 5, 5, 1), ("A", 4, 5, 5, 1), ("B", 1, 7, 7, 2), ("B", 2, 7, 7, 2)],
    ),
    (
        (
            "select tree_id, sum(height) by city, tree_form + count(tree_id) by "
            "species as v0, count(tree_id ? city in (city ? city = 'A')) as v1, "
            "sum(height ? tree_id in (tree_id ? height < 8)) as v2;"
        ),
        [
            ("a1", 11, 1, 3),
            ("a2", 11, 1, None),
            ("a3", 9, 1, 5),
            ("a4", None, 1, None),
            ("b1", 10, 0, 7),
            ("b2", 3, 0, 2),
        ],
    ),
    (
        (
            "select tree_id, sum(height ? count_distinct(tag) by species < "
            "count(tree_id) by city, species and city = 'A') as v0, sum(height) by "
            "tree_form / (max(height) by city - 5) as v1, count(tree_id ? tree_form in (tree_form ? avg(height) by city "
            "> 0 and tag = 'x')) as v2 where city in (city ? count_distinct(tag) "
            "by tree_form < 5);"
        ),
        [
            ("a1", None, None, 1),
            ("a2", None, None, 1),
            ("a3", None, None, 1),
            ("a4", None, None, 1),
            ("b1", None, 7.5, 1),
            ("b2", None, 1, 1),
        ],
    ),
    (
        (
            "select city, species, sum(count(tree_id)) over () as v1, dense_rank() "
            "over (order by max(height) desc nulls last) as v2 where count(tree_id) "
            "by * != 6 or species = 'Tilia';"
        ),
        [("B", "Tilia", 1, 1)],
    ),
    (
        (
            "select city, species, tree_form, count_distinct(tag) as v0, "
            "sum(count(tree_id)) over () as v1, dense_rank() over (order by "
            "max(height) by city, species, tree_form desc nulls last) as v2 where "
            "count(tree_id) by * != 6 or not (tree_form in (tree_form ? city = 'A'));"
        ),
        [("B", "Tilia", "linden", 1, 1, 1)],
    ),
    (
        LIMITED_WINDOW + "select r.city, r.v0, t.tree_id, count(t.tree_id) as p0, "
        "rank t.tree_id over r.city order by max(r.v0) by r.city, r.v0, t.tree_id "
        "desc nulls last as p1 subset join r.city = t.city;",
        [
            ("A", 0, "a1", 1, 3),
            ("A", 0, "a3", 1, 3),
            ("A", 1, "a1", 1, 1),
            ("A", 1, "a3", 1, 1),
            ("B", 1, "b1", 1, 2),
            ("B", 2, "b1", 1, 1),
        ],
    ),
    (
        (
            "with r as select city, height > 2 as big, max sum(height) over city "
            "order by min(height) desc nulls first as v0; with t as select city, "
            "max(height) as w0 where city = 'B'; select t.city, r.v0, t.w0, rank "
            "t.w0 over t.city order by max(t.w0) by t.city, r.v0, t.w0 desc nulls "
            "last as p0 subset join t.city = r.city where min(r.v0) by t.city != 5;"
        ),
        [("A", 8, None, 1), ("A", None, None, 1), ("B", 7, 7, 1)],
    ),
    (
        (
            "with r as select species, tree_form, city ? avg(height) by * <= 10 as "
            "v0; with t as select species, tree_id, max(height) as w0; select "
            "r.tree_form, t.tree_id, rank t.tree_id over r.tree_form order by "
            "max(t.w0) by r.tree_form, t.tree_id desc nulls last as p0 union join "
            "r.species = t.species;"
        ),
        [
            ("broadleaf", "a1", 3),
            ("broadleaf", "a2", 4),
            ("broadleaf", "a3", 2),
            ("broadleaf", "b1", 1),
            ("linden", "b2", 1),
            (None, "a4", 1),
        ],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_open_seed_shape(model: str, query: str, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
