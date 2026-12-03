"""Reduced shapes of the `windows` family's 60,000-100,000 sweep, each wrong
on main (0.3.556).

- `formal/Trilogy/SelectGrain.lean` (`coarse_bridge_fans_out`,
  `unique_side_one_partner`): a value over aggregates at `species` and at
  `tree_form` (or `city, species`) stands at the finer grain. The rows at
  `tree_id` held only the coarser key, so FINAL bridged them to the value
  through the coarse aggregate and each tree met every species of its form
  (68068, 69734 and ten more). The rows now widen to the value's keys.
- `formal/Trilogy/Windows.lean` (`running_max_null_first_row`): a running
  `max` over a nullable aggregate is NULL on a first row whose value is, and
  FINAL paired two sides on it with `=`, dropping the row (98766, 93708,
  95949). A window claims what its function can return NULL.
- `formal/Trilogy/SelectGrain.lean` (`coarse_bridge_fans_out`): beside a
  summary rolled to `tree_form`, the species scan paired on `species` alone,
  which the rolled side lacks (80344, a keyless join). A ROOT now also carries
  a sibling's key its own keys look up.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: heights by
species are Acer 3, NULL (A) and 7 (B), Quercus 5, Ulmus NULL, Tilia 2;
broadleaf is Acer and Quercus (15), linden Tilia (2)."""

import pytest

from tests.discovery.test_oracle_sweep_laws import executor, normalize

CASES = [
    (
        (
            "select tree_id, sum(height) by species + sum(height) by tree_form as v0,"
            " count(tree_id) as v1;"
        ),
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
        (
            "select tree_id, min(height) by species / (max(height) by city, species"
            " - 5) as v0, max(height) as v1;"
        ),
        [
            ("a1", -1.5, 3),
            ("a2", -1.5, None),
            ("a3", None, 5),
            ("a4", None, None),
            ("b1", 1.5, 7),
            ("b2", -2 / 3, 2),
        ],
    ),
    # (city, big) groups: A's NULL heights a2 and a4, A's a1 and a3, b1, b2;
    # ordered by min height, NULL first, the running max starts NULL
    (
        (
            "select city, height > 2 as big, min(height) by city, big / (max(height)"
            " by * - 5) as v0, max(max(height)) over (order by min(height) desc nulls"
            " first, city asc nulls first, big desc nulls first) as v1, sum(height)"
            " by city / (count(tree_id) - 1) as v2;"
        ),
        [
            ("A", None, None, None, 8.0),
            ("A", True, 1.5, 7, 8.0),
            ("B", True, 3.5, 7, None),
            ("B", False, 1.0, 7, None),
        ],
    ),
    (
        "select species, sum(height) by * + 1 as v0, max(height) by tree_form as v1;",
        [
            ("Acer", 18, 7),
            ("Quercus", 18, 7),
            ("Ulmus", 18, None),
            ("Tilia", 18, 2),
        ],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_sweep_windows_100k_shape(model: str, query: str, expected: list):
    sql = executor(model).generate_sql(query)[-1]
    rows = executor(model).execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
