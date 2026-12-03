"""The reduced shapes of the rowsets family (0.3.559).

`formal/Trilogy/Rowsets.lean` states each law: a rowset holds the rows its
select returns, `limit` included (`limit_dropped_counts_all`); `count(r.k)`
counts distinct keys (`count_key_counted_rows`); a WHERE aggregate reads every
row of `r` (`where_aggregate_read_kept_rows`); a select of columns is their
distinct tuples (`projection_kept_repeats`); a NULL key is one group
(`null_group_split`); a window column is keyed by the rows
(`window_column_read_as_total`).

Rows checked by hand against `test_oracle_sweep_laws.ROWS` (heights 3, NULL,
5, NULL, 7, 2)."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

CASES = [
    # a `limit` with no `order by` was dropped: 4
    ("with r as select species limit 1; select count(r.species) as c;", [(1,)]),
    # `count(r.k)` grouped by `r.k` counted Acer's two tags
    (
        "with r as select species, tag; select r.species, count(r.species) as c;",
        [("Acer", 1), ("Quercus", 1), ("Tilia", 1), ("Ulmus", 1)],
    ),
    # the `by *` gate read only the rows `r.n < 3` kept: []
    (
        (
            "with r as select species, count(tree_id) as n; select r.species where"
            " max(r.n) by * > 2 and r.n < 3;"
        ),
        [("Quercus",), ("Tilia",), ("Ulmus",)],
    ),
    # (1, 1) repeated once per row of `r` sharing it
    (
        (
            "with r as select city, species, count(tree_id) as v0, count_distinct(tag)"
            " as v1; select r.v0, r.v1, max(r.v0) by r.v0 as o0;"
        ),
        [(1, 1, 1), (2, 2, 2)],
    ),
    # the window read as one total: each row counted 2
    (
        (
            "with r as select city, case when tree_form = 'broadleaf' then 'b' else 'o'"
            " end as fc, sum(max(height)) over (order by fc asc nulls first, city asc"
            " nulls last) as v0; select r.v0, count(r.city) as o0;"
        ),
        [(12, 2), (14, 1), (5, 1)],
    ),
    # Ulmus and Tilia, both NULL, read as two groups of 1
    (
        (
            "with r as select city, species, max(height ? height between 3 and 7) as v1;"
            " select r.v1, count(r.species) as o0;"
        ),
        [(3, 1), (5, 1), (7, 1), (None, 2)],
    ),
    # 2995, reduced: `(A, x)`, `(A, y)` and `(B, x)` share n = 1, one tuple
    (
        (
            "with r as select city, tag, count(tree_id) as n; select r.n where"
            " r.tag is null or max(r.n) by * != 0;"
        ),
        [(1,), (3,)],
    ),
    # a plain read keeps every row of `r` (TPC-DS q46)
    (
        (
            "with r as select city, species, max(height) as h; select r.city,"
            " r.species, r.h;"
        ),
        [
            ("A", "Acer", 3),
            ("A", "Quercus", 5),
            ("A", "Ulmus", None),
            ("B", "Acer", 7),
            ("B", "Tilia", 2),
        ],
    ),
    # the set feeder of `v0` recursed through the rowset boundary
    (
        (
            "with r as select city, species ? species in (species ? height > 3) as v0;"
            " select r.city where r.v0 = 'Acer';"
        ),
        [("A",), ("B",)],
    ),
]


def run(model: str, query: str) -> list:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    return normalize(exec.execute_raw_sql(sql).fetchall())


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", CASES)
def test_rowset_shape(model: str, query: str, expected: list):
    assert run(model, query) == normalize(expected)


@pytest.mark.parametrize("model", ["base", "summary"])
def test_limited_membership_plans(model: str):
    """A limited rowset with a set-filtered column feeds a membership: it
    recursed through the set feeder; one species of `r` passes."""
    rows = run(
        model,
        "with r as select species, species ? species in (species ? height > 3) as v0"
        " limit 1; select species where species in r.species;",
    )
    assert len(rows) == 1
