"""`sum(group(seats) by id)` reads the flights alone whatever totals stand
beside it (#1407): an aircraft no flight reaches has no `id` to group under."""

from itertools import combinations

import pytest

from tests.helpers.rows import fetch_rows
from trilogy import Dialects

MODEL = """
key model int;
property model.mname string;
property model.seats int;
key tail string;
key carrier string;
key id int;
datasource models (model: {model}, mname, seats) grain (model)
query '''select * from (values (1, 'm1', 100), (2, 'm2', 200), (3, 'm3', 300))
    t(model, mname, seats)''';
datasource aircraft (tail, model: {aircraft}) grain (tail)
query '''select * from (values ('A', 1), ('B', 2), ('C', 2), ('D', 3))
    t(tail, model)''';
datasource carriers (carrier) grain (carrier)
query '''select * from (values ('P'), ('Q')) t(carrier)''';
datasource flights (id, tail: ~tail, carrier: ~carrier) grain (id)
query '''select * from (values (1, 'A', 'P'), (2, 'A', 'P')) t(id, tail, carrier)''';
"""

BESIDE = {
    "count(carrier)": 2,
    "count(mname)": 3,
    "count(id)": 2,
    "count(tail)": 4,
    "max(seats)": 300,
    "sum(group(seats) by tail)": 800,
}


@pytest.mark.parametrize("model", ["~model", "model"])
@pytest.mark.parametrize("aircraft", ["~?model", "~model", "model"])
@pytest.mark.parametrize("beside", [*combinations(BESIDE, 1), *combinations(BESIDE, 2)])
def test_a_per_flight_total_reads_the_flights_alone(
    model: str, aircraft: str, beside: tuple[str, ...]
) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(model=model, aircraft=aircraft))
    totals = "".join(f", {total} as t{i}" for i, total in enumerate(beside))
    rows = fetch_rows(executor, f"select sum(group(seats) by id) as s{totals};")
    assert [tuple(r) for r in rows] == [(200, *(BESIDE[t] for t in beside))]
