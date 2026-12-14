"""`ReuseParentLookup` reroutes a read to a holder that already outputs the
column; when an earlier `HideUnusedConcepts` pass hid it there, the reroute
must show it again, or the column is rendered off a CTE that never selects it
(spellings seeds 20221, 94759, 191703, 250720, 362302 on the nightly sweep).

Rows checked by hand against `test_oracle_sweep_laws.ROWS`."""

import pytest

from tests.discovery.test_oracle_sweep_laws import executor, normalize

CASES = [
    (
        (
            "select tree_id, tag as v0, sum(height ? (tree_form is null and city = 'B'))"
            " as v1, city as v2;"
        ),
        [
            ("a1", "x", None, "A"),
            ("a2", "y", None, "A"),
            ("a3", "x", None, "A"),
            ("a4", "x", None, "A"),
            ("b1", "y", None, "B"),
            ("b2", "x", None, "B"),
        ],
    ),
    (
        (
            "select tree_id, species, city as v0, tag as v1, sum(height ? (tree_form is"
            " null or city = 'A')) as v2 having v2 >= 0;"
        ),
        [("a1", "Acer", "A", "x", 3), ("a3", "Quercus", "A", "x", 5)],
    ),
    (
        (
            "select tree_id, species, count(tree_id ? (city in ('B') and tree_form ="
            " 'broadleaf')) as v0, height as v1, city as v2;"
        ),
        [
            ("a1", "Acer", 0, 3, "A"),
            ("a2", "Acer", 0, None, "A"),
            ("a3", "Quercus", 0, 5, "A"),
            ("a4", "Ulmus", 0, None, "A"),
            ("b1", "Acer", 1, 7, "B"),
            ("b2", "Tilia", 0, 2, "B"),
        ],
    ),
    (
        (
            "select tree_id, min(height ? sum(height) by city, species >= 1) as v0,"
            " min(height) by city, species as v1, tall as v2;"
        ),
        [
            ("a1", 3, 3, False),
            ("a2", None, 3, None),
            ("a3", 5, 5, True),
            ("a4", None, None, None),
            ("b1", 7, 7, True),
            ("b2", 2, 2, False),
        ],
    ),
    (
        (
            "select tree_id, species, max(height ? max(height) by species >= 2) as v0,"
            " min(height) by species as v1, avg(height) by city as v2 where height > 2"
            " and min(height) by species = 0;"
        ),
        [],
    ),
]


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query,expected", CASES)
def test_rerouted_read_is_shown(model: str, query: str, expected: list) -> None:
    rows = executor(model).execute_text(query)[-1].fetchall()
    assert normalize(rows) == normalize(expected)
