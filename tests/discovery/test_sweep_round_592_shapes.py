"""Reduced shapes of the bugs 0.3.592 closed, each failing on main.

- A set over a nullable value (`Filters.set_holds_kept_rows`): the set's
  filter reads the aggregate the membership's left side is, so its EXISTENCE
  edge was dropped and it was built as a CASE stream whose rejected rows added
  a NULL member, matched by identity with Ulmus's NULL max.
- `filters` 472860 (`Filters.set_passes_no_gate`): a filter read the gated
  host only through a set, so its rows were taken for the host's groups and
  its ungated rows paired back onto a window keyed by form alone.
- `filters` 508385 (`Filters.condition_twin_reads_other_rows`): an aggregate
  inside a set written in both the WHERE and the select keeps one address, so
  the select's copy read the WHERE's every-row value through the gate's join.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3,
x), a2 (A, Acer, NULL, y), a3 (A, Quercus, 5, x), a4 (A, Ulmus, NULL, x), b1
(B, Acer, 7, y), b2 (B, Tilia, 2, x). `max(height) by species` over every row
is Acer 7, Quercus 5, Ulmus NULL, Tilia 2. `count(tree_id) by city, species
>= 2` keeps a1 and a2 alone. `avg(height) by species` is Acer 5 over every
row, 7 over b1 alone."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

MAX = "max(height) by species"
GATE = "where count(tree_id) by city, species >= 2"
SET = "city ? city in (city ? count_distinct(tag) by city, tree_form = 2) as v0"
FORM_MIN = "min(min(height) by city, tree_form)"
AVG_SET = "tree_form in (tree_form ? avg(height) by species != 5)"
SPLIT = "(count(tree_id) by species <= 2 or city = 'B')"

CASES = [
    (
        f"select tree_id where city = 'A' and {MAX} in ({MAX} ? species = 'Acer');",
        [("a1",), ("a2",)],
    ),
    (
        f"select tree_id where city = 'A' and {MAX} not in ({MAX} ? species = 'Acer');",
        [("a3",), ("a4",)],
    ),
    (
        f"select tree_id where city = 'B' or {MAX} in ({MAX} ? species = 'Acer');",
        [("a1",), ("a2",), ("b1",), ("b2",)],
    ),
    (
        f"select tree_id where {MAX} in ({MAX} ? species != 'Acer');",
        [("a3",), ("a4",), ("b2",)],
    ),
    (
        f"select species, count(tree_id) as n where {MAX} in ({MAX} ? species = 'Ulmus');",
        [("Ulmus", 1)],
    ),
    (
        (
            f"select city, tree_form, {SET}, {FORM_MIN} over (partition by tree_form)"
            f" as v1 {GATE};"
        ),
        [("A", "broadleaf", "A", 3)],
    ),
    (
        (
            f"select city, tree_form, {SET}, min(min(height) by city, tree_form, v0) "
            f"over (partition by tree_form, v0) as v1 {GATE};"
        ),
        [("A", "broadleaf", "A", 3)],
    ),
    (
        f"select city, tree_form, {SET}, row_number city over tree_form as v1 {GATE};",
        [("A", "broadleaf", "A", 1)],
    ),
    (
        (
            f"select species, tree_form ? {AVG_SET} as v0 where {SPLIT} and not "
            f"({AVG_SET});"
        ),
        [("Acer", "broadleaf"), ("Quercus", "broadleaf"), ("Ulmus", None)],
    ),
    (
        (
            f"select city, species, tree_form, (min(height) by city, species) ? "
            f"{AVG_SET} as v0, max(height) as v1 where {SPLIT} and not ({AVG_SET});"
        ),
        [
            ("A", "Quercus", "broadleaf", 5, 5),
            ("A", "Ulmus", None, None, None),
            ("B", "Acer", "broadleaf", 7, 7),
        ],
    ),
    (
        (
            f"select city, species, tree_form, (min(height) by city, species) ? "
            f"{AVG_SET} as v0, max(height) as v1 where (count_distinct(tag) by city - "
            f"count_distinct(tag) by city, tree_form > 0 or count(tree_id) by species "
            f"<= 2) and not ({AVG_SET}) having v0 is null;"
        ),
        [("A", "Ulmus", None, None, None)],
    ),
    (
        (
            "select species, avg(height) by species as a where avg(height) by species "
            ">= 0 and (count(tree_id) by species <= 1 or city = 'B');"
        ),
        [("Acer", 7), ("Quercus", 5), ("Tilia", 2)],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_round_592_shape(model: str, query: str, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
