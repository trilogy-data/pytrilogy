"""Reduced shapes of the bugs 0.3.596 closed, each wrong on main.

A rowset's column read across a join that pads it is NULL on the rows it
pads (`Rowsets.padded_constant_is_value_or_null`): a constant of `r` is no
constant of the joined rows, so ORDER BY must keep it (325328). A window over
the joined rows keeps their rows, so it claims their grain, not the shown
tuples': a `t` key is NULL on the rows `r` alone holds and fixes none of them
(`Rowsets.padded_key_fixes_no_row`, 336500).

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3),
a2 (A, Acer, NULL), a3 (A, Quercus, 5), a4 (A, Ulmus, NULL), b1 (B, Acer, 7),
b2 (B, Tilia, 2)."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

ACER = (
    "with r as select species, {v0} as v0 where species = 'Acer'; "
    "with t as select species, tree_id; "
)
COUNTS = (
    "with r as select species, count(tree_id) as v0; "
    "with t as select species, tree_id, max(height) as w0 where height > 2; "
)

ORDERED = [
    (
        ACER.format(v0="1 + 10")
        + "select t.tree_id, r.v0 union join r.species = t.species "
        "order by r.v0 asc nulls first, t.tree_id asc limit 2;",
        [("a3", None), ("a4", None)],
    ),
    (
        ACER.format(v0="11")
        + "select t.tree_id, r.v0 union join r.species = t.species "
        "order by r.v0 desc nulls last, t.tree_id desc limit 1;",
        [("b1", 11)],
    ),
    (
        ACER.format(v0="11")
        + "select t.tree_id, r.v0 + 1 as w union join r.species = t.species "
        "order by w asc nulls first, t.tree_id limit 2;",
        [("a3", None), ("a4", None)],
    ),
    (
        ACER.format(v0="11")
        + "select t.tree_id, r.v0 subset join r.species = t.species "
        "order by r.v0 asc nulls first, t.tree_id asc limit 2;",
        [("a3", None), ("a4", None)],
    ),
    (
        (
            "with r as select city, species, 1 + 10 as v0 where (count(tree_id) by * = 5 "
            "or species in ('Acer', 'Ulmus')); "
            "with t as select species, tree_id, sum(height) as w0; "
            "select r.v0, t.w0, count(t.tree_id) as p0, count(r.city) as p1 "
            "union join r.species = t.species having p1 != 1 order by r.v0 asc nulls "
            "first, t.w0 desc nulls first, p0 asc nulls first, p1 desc nulls first limit 3;"
        ),
        [(None, 5, 1, 0), (None, 2, 1, 0), (11, None, 2, 2)],
    ),
]

DEDUPED = [
    (
        COUNTS + "select t.tree_id, r.v0, rank r.v0 over t.tree_id order by r.v0 as "
        "p1, sum(t.w0) by * as p0 union join r.species = t.species;",
        [("a1", 3, 1, 15), ("a3", 1, 1, 15), ("b1", 3, 1, 15), (None, 1, 1, 15)],
    ),
    (
        COUNTS + "select t.tree_id, r.v0, sum(t.w0) by * as p0, rank r.v0 over "
        "t.tree_id order by max(r.v0) by t.tree_id, r.v0 asc nulls last as p1 "
        "union join r.species = t.species having p0 > 10;",
        [("a1", 3, 15, 1), ("a3", 1, 15, 1), ("b1", 3, 15, 1), (None, 1, 15, 1)],
    ),
]


def rows_of(dialect: Dialects, model: str, query: str) -> tuple[list, str]:
    exec = dialect.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    return exec.execute_raw_sql(sql).fetchall(), sql


@pytest.mark.parametrize("query,expected", ORDERED)
@pytest.mark.parametrize("dialect", [Dialects.DUCK_DB, Dialects.SQLITE])
def test_padded_constant_orders_rows(dialect: Dialects, query: str, expected: list):
    rows, sql = rows_of(dialect, "base", query)
    assert rows == expected, sql


@pytest.mark.parametrize("query,expected", DEDUPED)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_window_beside_total_dedups_padded_rows(model: str, query: str, expected: list):
    rows, sql = rows_of(Dialects.DUCK_DB, model, query)
    assert normalize(rows) == normalize(expected), sql


def test_window_over_a_joined_key_shares_its_sibling_cte():
    """`r.tree_id` and `t.tree_id` are one joined key: the window keeps the
    grain its sibling `max(r.v0)` reports, so both read one CTE (83372)."""
    query = (
        "with r as select tree_id, count(tree_id) as v0, sum(height) as v1 "
        "where species != 'Acer'; with t as select tree_id, sum(height) as w0; "
        "select t.tree_id, r.v1, t.w0, rank t.w0 over t.tree_id order by "
        "max(r.v0) by t.tree_id, r.v1, t.w0 asc nulls last as p0, max(r.v0) as p1 "
        "subset join r.tree_id = t.tree_id where sum(r.v0) by r.tree_id > 0;"
    )
    rows, sql = rows_of(Dialects.DUCK_DB, "base", query)
    assert normalize(rows) == normalize(
        [("a3", 5, 5, 1, 1), ("a4", None, None, 1, 1), ("b2", 2, 2, 1, 1)]
    ), sql
    assert sql.count("JOIN") == 1, sql


@pytest.mark.parametrize("model", ["base", "summary"])
def test_window_keeps_its_rowsets_rows_under_a_group(model: str):
    """`s` is at (species, tree_form), but its window is computed over `r`'s
    rows, one per city: `count(s.species)` must count Acer once (nested 111)."""
    query = (
        "rowset r <- select species, tree_form, city ? city in (city ? "
        "coalesce(tree_form, 'none') = 'none' or tag = 'x') as v0, count(tree_id ? "
        "city in (city ? height between 3 and 7)) as v1; "
        "with s as select r.species, r.tree_form, count(r.species) as o0, rank "
        "r.tree_form over r.species order by max(r.v0) by r.species, r.tree_form "
        "desc nulls last as o1; select s.o1, s.tree_form, count(s.species) as p0;"
    )
    rows, sql = rows_of(Dialects.DUCK_DB, model, query)
    assert normalize(rows) == normalize(
        [(1, "broadleaf", 2), (1, "linden", 1), (1, None, 1)]
    ), sql
