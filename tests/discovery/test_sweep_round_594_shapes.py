"""Reduced shapes of the bug 0.3.594 closed, each wrong or raising on main.

A filtered total (`Filters.filtered_total_reads_one_row`): `t ? c` over a
`by *` total inherited the total's single row whatever `c` read, so it was
planned as one value of the statement. Inline, its CASE was grouped by the
total and showed `t` on rows `c` rejects; named, FINAL crossed both values
with every row; aggregated, it was read once.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3,
x), a2 (A, Acer, NULL, y), a3 (A, Quercus, 5, x), a4 (A, Ulmus, NULL, x), b1
(B, Acer, 7, y), b2 (B, Tilia, 2, x). Heights sum to 17 and peak at 7; tag x
peaks at 5, y at 7; four trees are tagged x."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

CASES = [
    (
        "select species, tag, (max(height) by *) ? tag = 'x' as f;",
        [
            ("Acer", "x", 7),
            ("Acer", "y", None),
            ("Quercus", "x", 7),
            ("Tilia", "x", 7),
            ("Ulmus", "x", 7),
        ],
    ),
    (
        "select species, tag, max(height) by * as m, m ? tag = 'x' as f;",
        [
            ("Acer", "x", 7, 7),
            ("Acer", "y", 7, None),
            ("Quercus", "x", 7, 7),
            ("Tilia", "x", 7, 7),
            ("Ulmus", "x", 7, 7),
        ],
    ),
    (
        "select species, (max(height) by *) ? species = 'Acer' as f;",
        [("Acer", 7), ("Quercus", None), ("Tilia", None), ("Ulmus", None)],
    ),
    (
        "select city, (max(height) by *) ? tag = 'x' as f, count(tree_id) as n;",
        [("A", 7, 3), ("A", None, 1), ("B", 7, 1), ("B", None, 1)],
    ),
    (
        "select tag, (max(height) by *) ? (max(height) by tag) > 5 as f;",
        [("x", None), ("y", 7)],
    ),
    ("select sum(((sum(height) by *) + 1) ? tag = 'x') as s;", [(72,)]),
    ("select city, sum((sum(height) by *) ? tag = 'x') as s;", [("A", 51), ("B", 17)]),
    ("select sum((1 + 1) ? tag = 'x') as s;", [(8,)]),
    ("select tag, 1 ? (max(height) by *) > 3 as f;", [("x", 1), ("y", 1)]),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_round_594_shape(model: str, query: str, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
