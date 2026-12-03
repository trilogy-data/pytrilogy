"""Reduced shapes of the `windows` family's 60,000-100,000 sweep, each wrong
on main (0.3.556).

- `formal/Trilogy/SelectGrain.lean` (`coarse_bridge_fans_out`,
  `unique_side_one_partner`): a value over aggregates at `species` and at
  `tree_form` (or `city, species`) stands at the finer grain. The rows at
  `tree_id` held only the coarser key, so FINAL bridged them to the value
  through the coarse aggregate and each tree met every species of its form
  (68068, 69734 and ten more). The rows now widen to the value's keys.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: heights by
species are Acer 3, NULL (A) and 7 (B), Quercus 5, Ulmus NULL, Tilia 2;
broadleaf is Acer and Quercus (15), linden Tilia (2)."""

import pytest

from tests.discovery.test_oracle_sweep_laws import executor, normalize

CASES = [
    (
        "select tree_id, sum(height) by species + sum(height) by tree_form as v0,"
        " count(tree_id) as v1;",
        [
            ("a1", 25, 1),
            ("a2", 25, 1),
            ("a3", 20, 1),
            ("a4", None, 1),
            ("b1", 25, 1),
            ("b2", 4, 1),
        ],
    ),
    # min by species over max by city, species less 5: (A, Quercus) divides
    # by zero
    (
        "select tree_id, min(height) by species / (max(height) by city, species"
        " - 5) as v0, max(height) as v1;",
        [
            ("a1", -1.5, 3),
            ("a2", -1.5, None),
            ("a3", None, 5),
            ("a4", None, None),
            ("b1", 1.5, 7),
            ("b2", -2 / 3, 2),
        ],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_sweep_windows_100k_shape(model: str, query: str, expected: list):
    sql = executor(model).generate_sql(query)[-1]
    rows = executor(model).execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
