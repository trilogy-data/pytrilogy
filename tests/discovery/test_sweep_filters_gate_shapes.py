"""Reduced shapes of the `filters` seeds 0.3.589 closed, each wrong on main.

- 683500, summary (`Filters.stored_gate_value_needs_no_pairing`): a WHERE of
  a set OR an aggregate the summary stores, beside a total. FINAL read
  `tree_id` off the scan holding the stored sum and asked for `species` to
  pair it on, so the gate was never re-applied there.
- 513155, 96629 (`Filters.window_numbers_rows_a_set_gate_rejects`): a window
  numbering rows under a gate that reads a set. The gate was hosted on the
  aggregate a filter reads, and the window numbered the scan's every row.
- 689177 (`Filters.claimed_key_is_no_column`,
  `Filters.split_keys_pair_on_the_row_stream`): a filter built off
  aggregates claims the select's grain and holds no `city`; and two filters
  holding a key each are paired only by the row stream beside them.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3,
x), a2 (A, Acer, NULL, y), a3 (A, Quercus, 5, x), a4 (A, Ulmus, NULL, x), b1
(B, Acer, 7, y), b2 (B, Tilia, 2, x); Acer and Quercus are broadleaf, Tilia
linden, Ulmus has no form."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

SET_OR_STORED = (
    "where (city in (city ? species = 'Ulmus') or "
    "sum(height) by city, species - max(height) by * = 2);"
)
FILTER_OVER_GROUPS = (
    "select city, species, tree_form, "
    "(max(height) by tree_form) ? min(height) by species > 0 as v0, "
)
ROW_NUMBER = "row_number() over (partition by species order by city desc nulls first)"

CASES = [
    (
        "select tree_id, count(tree_id) by * as v0 " + SET_OR_STORED,
        [("a1", 4), ("a2", 4), ("a3", 4), ("a4", 4)],
    ),
    (
        (
            "select tree_id, tree_id ? count(tree_id) by * <= count_distinct(tag) by * "
            "as v0 where (city in (city ? coalesce(tree_form, 'none') = 'none') or "
            "sum(height) by city, species - count(tree_id) by * = 2);"
        ),
        [("a1", None), ("a2", None), ("a3", None), ("a4", None)],
    ),
    (
        (
            "select tree_id, city ? min(height) by city != 9 as v0, row_number() over "
            "(partition by v0 order by tree_id desc nulls last) as v1 where "
            "(min(height) by city, species < 5 or species in (species ? tree_form is "
            "null));"
        ),
        [("a1", "A", 3), ("a2", "A", 2), ("a4", "A", 1), ("b2", "B", 1)],
    ),
    (
        FILTER_OVER_GROUPS + ROW_NUMBER + " as v2;",
        [
            ("A", "Acer", "broadleaf", 7, 2),
            ("A", "Quercus", "broadleaf", 7, 1),
            ("A", "Ulmus", None, None, 1),
            ("B", "Acer", "broadleaf", 7, 1),
            ("B", "Tilia", "linden", 2, 1),
        ],
    ),
    (
        FILTER_OVER_GROUPS
        + "(sum(height) by city) ? city = 'A' as v1, "
        + ROW_NUMBER
        + " as v2;",
        [
            ("A", "Acer", "broadleaf", 7, 8, 2),
            ("A", "Quercus", "broadleaf", 7, 8, 1),
            ("A", "Ulmus", None, None, 8, 1),
            ("B", "Acer", "broadleaf", 7, None, 1),
            ("B", "Tilia", "linden", 2, None, 1),
        ],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_filters_gate_shape(model: str, query: str, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
