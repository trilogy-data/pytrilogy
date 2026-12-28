"""The reduced shapes of the nested rowsets family (0.3.563).

`formal/Trilogy/Rowsets.lean`: a column of `s`'s identity is no value of its
sibling columns (`identity_column_keyed_by_siblings`). `r.v0`, a count `r`
keys by `(city, species)`, read into `s` beside `r.city` alone was keyed by
`s.city`, so `s`'s rows claimed to be one per city: a select of `s.city`
under a WHERE kept a row per `v0`, a sum grouped by `s.city` split by `v0`,
and a `by *` total was read per row. A group by a `by *` column of `r` is one
group, and none when `r` holds no row (`total_key_over_no_rows`): `s`'s count
was rendered with no guard and returned 0. A body with no keys is one row, so
its boundary claims no grain (a rank column's raised).

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: `r` is (A, Acer,
2), (A, Quercus, 1), (A, Ulmus, 1), (B, Acer, 1), (B, Tilia, 1), so `s` is
(2, A), (1, A), (1, B)."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

R = "with r as select city, species, count(tree_id) as v0;\n"
S = R + "with s as select r.v0, r.city;\n"

CASES = [
    # A twice, once per `v0`
    (S + "select s.city where s.city = 'A';", [("A",)]),
    # (A, 1), (A, 2)
    (S + "select s.city, sum(s.v0) as t where s.city = 'A';", [("A", 3)]),
    (S + "select s.city, sum(s.v0) as t;", [("A", 3), ("B", 1)]),
    (S + "select count(s.city) as n, count(s.v0) as m;", [(2, 3)]),
    (
        S + "select s.city, max(s.v0) by * as m where s.v0 = 1;",
        [("A", 1), ("B", 1)],
    ),
    # the total read per `v0`: only 2 passed
    (
        R + "with s as select r.v0;\nselect s.v0 where max(s.v0) by * > 1;",
        [(1,), (2,)],
    ),
    (
        R + "rowset s <- select r.v0, r.city;\nselect species, count(tree_id) as n"
        " where city in s.city and city = 'B';",
        [("Acer", 1), ("Tilia", 1)],
    ),
    # grouped by a total over no rows: one row of 0
    (
        (
            "with r as select species, count(tree_id) by * as v0 where height > 100;"
            "\nwith s as select r.v0, count(r.species) as o0;\nselect s.o0;"
        ),
        [(0,)],
    ),
    (
        (
            "with r as select species, count(tree_id) by * as v0 where height >= 5;"
            "\nwith s as select r.v0, count(r.species) as o0;\nselect s.o0;"
        ),
        [(2,)],
    ),
    # the one-row body claimed its rank's grain: raised
    (
        (
            "with r as select sum(height) as v0;\nwith s as select r.v0, rank r.v0"
            " order by max(r.v0) by r.v0 desc as o0;\nselect sum(s.v0) as p0;"
        ),
        [(17,)],
    ),
]


def run(model: str, query: str) -> list:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    return normalize(exec.execute_raw_sql(sql).fetchall())


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", CASES)
def test_nested_rowset_shape(model: str, query: str, expected: list):
    assert run(model, query) == normalize(expected)
