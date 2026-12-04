"""The reduced shapes of the rowsets family (0.3.559-0.3.562).

`formal/Trilogy/Rowsets.lean` states each law: a rowset holds the rows its
select returns, `limit` included (`limit_dropped_counts_all`); `count(r.k)`
counts distinct keys (`count_key_counted_rows`); a WHERE aggregate reads every
row of `r` (`where_aggregate_read_kept_rows`); a select of columns is their
distinct tuples (`projection_kept_repeats`); a NULL key is one group
(`null_group_split`); a window column is keyed by the rows
(`window_column_read_as_total`); a HAVING's set reads the rows the body's WHERE
kept (`having_set_read_every_row`, 0.3.560), and the HAVING does not restate
that WHERE (`where_applied_once`); a value beside a bare aggregate is keyed by
the rows (`mixed_value_read_at_its_by`), and a select of a key is distinct
(`key_projection_kept_rows`). 0.3.561: a total re-aggregated from a one-row
value is that value (`rollup_of_one_row`); a value over a bare aggregate is
keyed by the select (`bare_value_keyed_by_select`); a WHERE's gates pair on the
rowset's rows (`gates_pair_on_rows`); a HAVING filters the rows read back
(`having_keeps_rows`); a filter keeps its alias. 0.3.562: a constant column
read back is one row per distinct value (`constant_column_kept_repeats`), and
none when the body keeps none (`constant_read_without_rows`).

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
    # the HAVING's set read every row: a3's x passed Acer's (A, x)
    (
        (
            "with r as select city, tag where species = 'Acer' having tag in (tag ?"
            " height > 4); select r.city, r.tag;"
        ),
        [("A", "y"), ("B", "y")],
    ),
    # only a4 passes the WHERE, with no height: the set is empty
    (
        (
            "with r as select city, tag where tree_form is null having tag in (tag ?"
            " height > 1); select r.city;"
        ),
        [],
    ),
    # the HAVING restated the WHERE's `by *` total where only `v0` was held
    (
        (
            "with r as select tree_form, rank() over (order by tree_form) as v0 where"
            " min(height) by * > 0 having tree_form in (tree_form ? height > 4);"
            " select r.v0;"
        ),
        [(1,)],
    ),
    # 3013: `v0` claimed `fc`'s grain beside a bare count: (16, b) counted 2
    (
        (
            "with r as select city, case when tree_form = 'broadleaf' then 'b' else 'o'"
            " end as fc, sum(height) by fc + count_distinct(tag) as v0 where species"
            " != 'Tilia'; select r.v0, r.fc, count(r.city) as o0;"
        ),
        [(17, "b", 1), (16, "b", 1), (None, "o", 1)],
    ),
    # the bare aggregate as a concept of its own
    (
        (
            "auto n <- count_distinct(tag); with r as select city, case when"
            " tree_form = 'broadleaf' then 'b' else 'o' end as fc, sum(height) by fc"
            " + n as v0 where species != 'Tilia'; select r.v0, r.fc, count(r.city)"
            " as o0;"
        ),
        [(17, "b", 1), (16, "b", 1), (None, "o", 1)],
    ),
    # 11907: the body's merge claimed `city`, so `r.city` was never deduped
    (
        (
            "with r as select city, species, city ? sum(height) by city > 2 as v0"
            " where tag in (tag ? height > 2); select r.city;"
        ),
        [("A",), ("B",)],
    ),
    # 4394: the `by *` total, planned as a rollup of the `by x` value over a
    # one-row parent, read a column that parent lacks (invalid SQL)
    (
        "auto x <- max(height) by *; select min(x) by * as o0, min(x) by x as o1;",
        [(7, 7)],
    ),
    (
        (
            "with r as select max(height) as v0; select min(r.v0) by * as o0,"
            " min(r.v0) by r.v0 as o1;"
        ),
        [(7, 7)],
    ),
    # 19359: a folded aggregate showed `sum(height)` its child hid, read off a
    # scan pruned of `height` (invalid SQL); six rows of 6
    (
        (
            "with r as select tall, species ? tree_form in (tree_form ? city = 'A')"
            " as v0, sum(height) as v1, count(tree_id) by * as v2; select sum(r.v2)"
            " as o0;"
        ),
        [(36,)],
    ),
    # 13593: `max(height) - max(height) by species` claimed `species`
    # determined it, so Acer's two values counted 2 each
    (
        (
            "with r as select species, tag, max(height) - max(height) by species as"
            " v0; select r.species, r.v0, count(r.tag) as o0;"
        ),
        [("Acer", -4, 1), ("Acer", 0, 1), ("Quercus", 0, 1), ("Tilia", 0, 1)]
        + [("Ulmus", None, 1)],
    ),
    # 19402: the two gates joined on nothing: B passed beside Quercus, a pair
    # `r` does not hold
    (
        (
            "with r as select city, species, max(height) as h; select r.city where"
            " max(r.h) by r.species = 5 and count(r.species) by r.city = 2;"
        ),
        [],
    ),
    # 13499: a join hoist dropped the side an ORDER BY of the body read (raised)
    (
        (
            "with r as select height > 2 as big, species ? not (tree_form in"
            " (tree_form ? count(tree_id) by city, species > 0)) as v0, sum(height)"
            " by * as v2 having v0 is null order by big asc nulls last limit 2;"
            " select sum(r.v2) as o0;"
        ),
        [(34,)],
    ),
    # 9747: a filter under the body's own WHERE kept its alias (undefined)
    (
        (
            "with r as select city, species ? species != 'Tilia' as v0 where species"
            " != 'Tilia'; select r.v0;"
        ),
        [("Acer",), ("Quercus",), ("Ulmus",)],
    ),
    # 43144: the HAVING kept no row, the constant was read with no FROM: 0
    ("with r as select 2 - 2 as v0 having v0 > 5; select r.v0;", []),
    ("with r as select 2 - 2 as v0 having v0 > 5 limit 2; select r.v0;", []),
    # 1648: a total over a rowset whose parent holds the rollup reads it as usual
    (
        (
            "with r as select count_distinct(tag) by * as v0, count(tree_id) as v1,"
            " sum(height * 2) as v2 order by v1 desc nulls last, v2 asc nulls first,"
            " v0 asc nulls last limit 3; select r.v0, max(r.v2) as o0, rank r.v0"
            " order by max(r.v2) by r.v0 asc nulls last as o1 having o0 != 3;"
        ),
        [(2, 34, 1)],
    ),
    # 28839: the HAVING's join was hoisted into the window's total: every species
    (
        (
            "with r as select species, species ? min(height) by species > 0 as v0,"
            " city as v1, avg(min(height)) over () as v2 having v0 is null; select"
            " r.species;"
        ),
        [("Ulmus",)],
    ),
    # a constant column read alone kept a row per tree: six 0s
    ("with r as select 0 as v0, city; select r.v0;", [(0,)]),
    ("with r as select 0 as v0, city where city = 'A'; select r.v0;", [(0,)]),
    ("with r as select 0 as v0, city where city = 'Z'; select r.v0;", []),
    # a scalar over it, folded into the body's group: six 1s
    ("with r as select 0 as v0, city; select r.v0 + 1 as w;", [(1,)]),
    (
        "with r as select 1 as v0, species where city = 'A'; select r.v0 * 2 as w;",
        [(2,)],
    ),
    # a body keeping no row read back as one: its WHERE pushed below a
    # grouped parent, or a `by *` gate joined onto it, and the FROM dropped
    ("with r as select 1 as v0 where city = 'Z'; select r.v0;", []),
    ("with r as select 1 as v0 where city = 'A'; select r.v0;", [(1,)]),
    ("with r as select 'k' as v0 where sum(height) by * > 100; select r.v0;", []),
    ("with r as select 1 as v0 where sum(height) by * > 10; select r.v0;", [(1,)]),
    # a constant ORDER BY rendered as `ORDER BY 0`, a column position
    (
        (
            "with r as select 0 as v0, count(tree_id) as v1 where sum(height) by *"
            " > 10 order by v0 asc limit 1; select r.v0, r.v1;"
        ),
        [(0, 6)],
    ),
    # 86962: a window over a select-grain aggregate claimed its partition's
    # grain (or its argument's single row), so `sum(r.v1)` by `(v1, city)`
    # summed each city: (0, A, 3), (1, A, 3), (2, A, 3)
    (
        (
            "with r as select city, species, count(max(height)) over (partition by"
            " city order by sum(height) desc nulls first) as v1; select r.v1,"
            " r.city, sum(r.v1) as o0;"
        ),
        [(0, "A", 0), (1, "A", 1), (2, "A", 2), (1, "B", 1), (2, "B", 2)],
    ),
    (
        (
            "with r as select city, species, max(height) as m, count(m) over"
            " (partition by city order by species) as v1; select r.v1, r.city,"
            " sum(r.v1) as o0;"
        ),
        [(1, "A", 1), (2, "A", 4), (1, "B", 1), (2, "B", 2)],
    ),
    # 73053: the dedup of `r.v0` folded into a group whose value is a product
    # of aggregates, moving its HAVING into a WHERE (invalid SQL on summary)
    (
        (
            "with r as select coalesce(tree_form, 'none') as form0, count(tree_id)"
            " by form0 * sum(height) as v0 where not (tree_form in (tree_form ?"
            " max(height) by city > 3)) having v0 >= 5; select r.v0;"
        ),
        [],
    ),
    # 90860: a summary scan whose stored `any_tall` binds `v2` read as a set
    # column and rebased onto its twin, losing that binding
    (
        (
            "with r as select city, species, min(coalesce(height, 0)) as v0,"
            " sum(height) / count(tree_id) as v1, bool_or(tall) as v2 where city"
            " = 'A' having v1 = 5 order by v0 desc nulls first, species asc nulls"
            " last, v1 asc nulls last, city asc nulls last, v2 desc nulls last"
            " limit 1; select species, count(tree_id) as o0 where species not in"
            " r.species;"
        ),
        [("Acer", 3), ("Tilia", 1), ("Ulmus", 1)],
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
