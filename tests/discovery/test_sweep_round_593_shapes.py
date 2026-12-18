"""Reduced shapes of the bugs 0.3.593 closed, each wrong on main.

- A filter over groups (`Filters.filter_over_groups_keys_them`, the reduction
  of `filters` 204389): a filtered column whose condition reads only an
  aggregate is built off that aggregate's groups, yet claimed the select's
  rows. The row stream holding a derived or renamed key paired with it on a
  key that identified neither side, no bridge was elected, and the value by
  that key was crossed with the filter on nothing.
- A renamed grain (`Rollup.renamed_grain_is_final`): `sum(height) by k` under
  `city as k`, re-summed off the summary at `city`, read as still partial
  and was summed again over the tree rows FINAL joined it to.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3,
x), a2 (A, Acer, NULL, y), a3 (A, Quercus, 5, x), a4 (A, Ulmus, NULL, x), b1
(B, Acer, 7, y), b2 (B, Tilia, 2, x); Acer and Quercus are broadleaf, Tilia
linden, Ulmus has no form. `min(height) by tree_form` is broadleaf 3, linden
2, NULL for no form."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

FORM = "tree_form ? min(height) by tree_form != 1 as v0"
SPECIES = "species ? min(height) by tree_form != 2 as v0"

CASES = [
    (
        f"select height > 2 as big, {FORM}, sum(height) by big as v1;",
        [
            (False, "linden", 2),
            (None, "broadleaf", None),
            (None, None, None),
            (True, "broadleaf", 15),
        ],
    ),
    (
        f"select tag as k, {FORM}, count(height) by k as v1;",
        [
            ("x", "broadleaf", 3),
            ("x", "linden", 3),
            ("x", None, 3),
            ("y", "broadleaf", 1),
        ],
    ),
    (
        (
            f"select height > 2 as big, {FORM}, "
            "(sum(height) by big) ? sum(height) by * >= 0 as v1;"
        ),
        [
            (False, "linden", 2),
            (None, "broadleaf", None),
            (None, None, None),
            (True, "broadleaf", 15),
        ],
    ),
    (
        f"select city as k, {SPECIES}, sum(height) by k as v1;",
        [
            ("A", "Acer", 8),
            ("A", "Quercus", 8),
            ("A", None, 8),
            ("B", "Acer", 9),
            ("B", None, 9),
        ],
    ),
    (
        f"select city as k, {SPECIES}, count(tree_id) by k as v1;",
        [
            ("A", "Acer", 4),
            ("A", "Quercus", 4),
            ("A", None, 4),
            ("B", "Acer", 2),
            ("B", None, 2),
        ],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_round_593_shape(model: str, query: str, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
