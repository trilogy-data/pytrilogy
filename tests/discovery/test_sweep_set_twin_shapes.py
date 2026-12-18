"""Reduced shapes of the seeds 0.3.591 closed, each failing on main.

- `joins` 259271 (`Filters.set_twin_feeds_no_value`, 466642's shape): a set
  the WHERE tests and the select reads again over the kept rows. The
  select-phase aggregate under the set took its WHERE-phase twin as its value,
  though that twin reaches it only through the set: wrong rows, or no column
  at all under a `by *` gate.
- `filters` 409042 (`Filters.elected_value_is_kept`): a filtered key FINAL
  elects one filter for lost its column where a sibling aggregate could have
  rendered it, and the plan raised.
- `filters` 534766 (`Filters.total_beside_a_set_gates_the_rows`): a `by *`
  total beside a membership in a WHERE OR was hosted only under a set's
  aggregate, and the statement's rows never met it.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3,
x), a2 (A, Acer, NULL, y), a3 (A, Quercus, 5, x), a4 (A, Ulmus, NULL, x), b1
(B, Acer, 7, y), b2 (B, Tilia, 2, x); Acer and Quercus are broadleaf, Tilia
linden, Ulmus has no form. `sum(height) by species` is Acer 10, Quercus 5;
over city A alone Acer 3, Quercus 5."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

TALL = "species ? sum(height) by species > 4"
FORMS = f"select tree_form, tag ? species in ({TALL}) as v1 where species in ({TALL})"
FORM_SET = (
    "select tree_form, species ? tree_form in (tree_form ? sum(height) by city, species"
)
NOTHING = "or tree_id in (tree_id ? height > 100)"
ACER = (
    "select tree_id, species ? species = 'Acer' as v0, tree_id ? tree_id in "
    "(tree_id ? count(tag) by species = {n}) as v1, count(tag) by species as v2;"
)

CASES = [
    (
        f"select {TALL} as s where species in s and count(tree_id) by * <= 30;",
        [("Acer",), ("Quercus",)],
    ),
    (
        f"select {TALL} as s where species in s and count(tree_id) by city >= 4;",
        [("Quercus",)],
    ),
    (
        f"select {TALL} as s where species in s and count(tree_id) by * <= 0;",
        [],
    ),
    (
        f"{FORMS} and count(tree_id) by * <= 30;",
        [("broadleaf", "x"), ("broadleaf", "y")],
    ),
    (
        f"{FORMS} and count(tree_id) by city >= 4;",
        [("broadleaf", None), ("broadleaf", "x")],
    ),
    (
        ACER.format(n=5),
        [
            ("a1", "Acer", None, 3),
            ("a2", "Acer", None, 3),
            ("a3", None, None, 1),
            ("a4", None, None, 1),
            ("b1", "Acer", None, 3),
            ("b2", None, None, 1),
        ],
    ),
    (
        ACER.format(n=3),
        [
            ("a1", "Acer", "a1", 3),
            ("a2", "Acer", "a2", 3),
            ("a3", None, None, 1),
            ("a4", None, None, 1),
            ("b1", "Acer", "b1", 3),
            ("b2", None, None, 1),
        ],
    ),
    (
        f"{FORM_SET} < 0) as v0 where count(tree_id) by * = 0 {NOTHING};",
        [],
    ),
    (
        f"{FORM_SET} > 4) as v0 where count(tree_id) by * = 6 {NOTHING};",
        [
            ("broadleaf", "Acer"),
            ("broadleaf", "Quercus"),
            ("linden", None),
            (None, None),
        ],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_set_twin_shape(model: str, query: str, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
