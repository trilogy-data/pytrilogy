"""A total in the WHERE reads the cities through a scan of its own. That scan is
not the select's rows, so a city with no trees still pads beside them."""

import pytest

from tests.discovery.test_oracle_sweep_laws import normalize
from trilogy import Dialects

MODEL = """
key city int;
property city.pop int;
key tree int;
property tree.x int;
datasource c (city, pop) grain (city)
query '''select * from (values (1, 10), (2, 1), (3, 20)) as t(city, pop)''';
datasource tr (tree, city: ~city, x) grain (tree)
query '''select * from (values (1, 1, 101), (2, 1, 102), (3, 2, 4)) as t(tree, city, x)''';
"""

TRUE_TOTALS = [
    "count(city) by * >= 3",
    "sum(pop) by * >= 31",
    "count(tree) by * >= 3",
    "count(city) by * + 1 >= 4",
]


@pytest.mark.parametrize("total", TRUE_TOTALS)
@pytest.mark.parametrize(
    "gate, outputs, expected",
    [
        ("(x > 100 or pop > 15)", "city", [(1,), (3,)]),
        ("(x > 100 or pop > 15)", "city, pop", [(1, 10), (3, 20)]),
        ("(x > 100 or pop > 15)", "city, tree", [(1, 1), (1, 2), (3, None)]),
        ("x is null", "city", [(3,)]),
        ("x is null", "city, pop", [(3, 20)]),
    ],
)
def test_where_total_keeps_padded_rows(
    total: str, gate: str, outputs: str, expected: list[tuple]
) -> None:
    engine = Dialects.DUCK_DB.default_executor()
    engine.parse_text(MODEL)
    rows = engine.execute_text(f"where {total} and {gate} select {outputs};")[-1]
    assert normalize(rows.fetchall()) == normalize(expected)
