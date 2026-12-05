"""The reduced shapes of the joined rowsets family (0.3.564).

`formal/Trilogy/Rowsets.lean`: two rowsets under a query-scoped join read
their full join, a NULL key pairing a NULL. A WHERE on one side's columns
keeps no row that side pads (`where_filters_a_union_join`): filtered below an
aggregate and full-joined back to the other rowset, the rejected keys came
back padded (`filtered_side_padded_back`). `r.k = v` reads the joined row's
key, a row of `t` alone included (`key_reads_either_side`); the join was
narrowed to INNER on it. A `by *` total and the rows shown both read the
WHERE-kept rows (`total_and_rows_read_kept_rows`); hosted on the total's
input alone, every joined row was shown. A WHERE aggregate reads every row
(`where_aggregate_reads_every_row`); its input took the WHERE's row atom. A
`subset join`'s superset keys stay (`subset_join_keeps_superset_keys`); read
partial off the subset side's handle, a value of `r` was joined back INNER.

0.3.565: a column of `r` holding a `by *` total is a column of `r`'s rows,
NULL on a row of `t` alone (`total_column_padded`); claimed one row, it was
joined to `t` on nothing, a keyless join. The columns shown are one joined
row's (`shown_columns_are_one_rows`); read off an aggregate grouped by one of
them beside the other's rowset, they were paired on nothing, or on a column
that fixes neither group's (`shared_key_that_fixes_nothing`). A group with a
lookup to some holder keeps its columns; one hosting the WHERE alone does
not.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

SPECIES = (
    "with r as select species, min(height) as v0;\n"
    "with t as select species, sum(height) as w1;\n"
)
CITY = (
    "with r as select city, count(tree_id) as v0;\n"
    "with t as select city, tag, max(height) as w0;\n"
)
TAG = (
    "with r as select tag, sum(height) as v0 where tag = 'x';\n"
    "with t as select tag, count(tree_id) as w0;\n"
)

CASES = [
    # every species back, padded
    (
        SPECIES + "select t.species, r.v0, sum(t.w1) as p0 union join "
        "r.species = t.species where t.w1 < 2;",
        [],
    ),
    (
        SPECIES + "select t.species, r.v0, sum(t.w1) as p0 union join "
        "r.species = t.species where t.w1 < 3;",
        [("Tilia", 2, 2)],
    ),
    # city B's rows too
    (
        CITY + "select r.v0, t.tag, max(t.w0) by * as p0 union join "
        "t.city = r.city where r.city = 'A';",
        [(4, "x", 5), (4, "y", 5)],
    ),
    (
        CITY + "select r.v0, t.tag, sum(r.v0) by * as p0 union join "
        "t.city = r.city where r.city = 'A';",
        [(4, "x", 4), (4, "y", 4)],
    ),
    # dropped: the join was INNER on `r.tag`
    (
        TAG + "select r.tag, r.v0, t.w0 union join r.tag = t.tag where r.tag = 'y';",
        [("y", None, 2)],
    ),
    # a presence test of `r`'s own key (the intersection idiom)
    (
        TAG + "select r.tag, r.v0, t.w0 union join r.tag = t.tag where r.tag is null;",
        [("y", None, 2)],
    ),
    # the total read no row
    (
        (
            "with r as select tag, sum(height) as v0 where height > 2;\n"
            "with t as select tag, tree_form, count(tree_id) as w0 "
            "where species != 'Acer';\n"
            "select t.w0, r.v0 union join r.tag = t.tag "
            "where t.w0 is null and sum(t.w0) by * < 8;"
        ),
        [(None, 7)],
    ),
    # Quercus and Ulmus dropped
    (
        (
            "with r as select species, count(tree_id) as v0 where city = 'B';\n"
            "with t as select species, city, count(tree_id) as w0;\n"
            "select r.species, t.w0, r.v0, count(t.city) as p0 "
            "subset join r.species = t.species;"
        ),
        [
            ("Acer", 1, 1, 1),
            ("Acer", 2, 1, 1),
            ("Quercus", 1, None, 1),
            ("Tilia", 1, 1, 1),
            ("Ulmus", 1, None, 1),
        ],
    ),
    # NULL on the forms `r` lacks: raised a keyless join
    (
        (
            "with r as select tree_form, count(species) by * as v0 "
            "where tree_form = 'linden';\n"
            "with t as select tree_form, max(height) as w0;\n"
            "select r.v0, t.tree_form union join r.tree_form = t.tree_form;"
        ),
        [(1, "linden"), (None, "broadleaf"), (None, None)],
    ),
    (
        (
            "with r as select tree_form, max(height) by * as v0 "
            "where tree_form = 'linden';\n"
            "with t as select tree_form, max(height) as w0;\n"
            "select r.v0, t.tree_form, t.w0 union join r.tree_form = t.tree_form;"
        ),
        [(2, "linden", 2), (None, "broadleaf", 7), (None, None, None)],
    ),
    # `t.w0` read off the aggregate's groups: raised a keyless join
    (
        (
            "with r as select tag, count(tree_id) as v0;\n"
            "with t as select tag, count(tree_id) as w0;\n"
            "select t.w0, r.v0, min(r.v0) by t.w0 as p0 subset join r.tag = t.tag;"
        ),
        [(4, 4, 4), (2, 2, 2)],
    ),
    (
        (
            "with r as select tag, count(tree_id) as v0 where city = 'A';\n"
            "with t as select tag, count(tree_id) as w0;\n"
            "select t.w0, r.v0, max(r.v0) by t.w0 as p0 union join r.tag = t.tag;"
        ),
        [(4, 3, 3), (2, 1, 1)],
    ),
    # paired on `tag`, which fixes neither `v0` nor `w0`: six rows on main
    (
        (
            "with r as select city, tag, count(tree_id) as v0;\n"
            "with t as select city, max(height) as w0;\n"
            "select r.tag, r.v0, t.w0, min(r.v0) by t.w0, r.tag as p0 "
            "union join r.city = t.city;"
        ),
        [("x", 3, 5, 3), ("y", 1, 5, 1), ("x", 1, 7, 1), ("y", 1, 7, 1)],
    ),
    # each aggregate is a lookup off `t`, not off each other: a NULL-group row
    (
        (
            "with r as select tree_id, sum(height) as v0;\n"
            "with t as select tree_id, count(tree_id) as w0, max(height) as w1 "
            "where tag = 'x';\n"
            "select t.tree_id, t.w0, r.v0, max(r.v0) as p0, avg(t.w1) by t.w0 as p1 "
            "subset join t.tree_id = r.tree_id;"
        ),
        [
            ("a1", 1, 3, 3, 10 / 3),
            ("a2", None, None, None, None),
            ("a3", 1, 5, 5, 10 / 3),
            ("a4", 1, None, None, 10 / 3),
            ("b1", None, 7, 7, None),
            ("b2", 1, 2, 2, 10 / 3),
        ],
    ),
    # `r.tag` read off the WHERE aggregate's groups: a rejected tag came back
    (
        (
            "with r as select tag, max(height) as v0 where species != 'Acer';\n"
            "with t as select tag, tree_id, sum(height) as w0 where tag = 'x';\n"
            "select t.tree_id, r.tag, r.v0, min(r.v0) as p0 subset join "
            "t.tag = r.tag where sum(r.v0) by r.tag >= 10;"
        ),
        [],
    ),
]


def run(model: str, query: str) -> list:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    return sorted(normalize(exec.execute_raw_sql(sql).fetchall()), key=repr)


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", CASES)
def test_joined_rowset_shape(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)
