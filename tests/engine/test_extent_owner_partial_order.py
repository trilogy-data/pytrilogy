"""The extent owner is elected by a partial order (`_ExposerOrder`): two
aggregates by `tail_num`, neither reading the other, tie on what they read,
and the one reading the model domain (`max(seats)`) owns the padding. The
per-flight sum then pairs on solid keys, so a tail with no flights and a model
with no aircraft sum nothing, whether or not `max(seats)` is selected beside
it. Elected by how many exposers each read, the sum padded flights onto the
models and summed their seats under a NULL flight."""

import pytest

from trilogy import Dialects

MODEL = """
key model_code string;
property model_code.seats int;
datasource aircraft_model (model_code, seats) grain (model_code)
query '''SELECT * FROM (VALUES ('M0', 2), ('M1', 5)) t(model_code, seats)''';
key aircraft_id int;
unique property aircraft_id.tail_num string;
key id int;
datasource flight (id, tail_num: ~tail_num) grain (id)
query '''SELECT * FROM (VALUES (0, 'N0'), (1, 'N1'), (2, 'N0')) t(id, tail_num)''';
datasource aircraft_by_tail_num (aircraft_id, tail_num, model_code: ~model_code)
grain (tail_num)
query '''SELECT * FROM (VALUES (0, 'N0', 'M0'), (1, 'N1', 'M0'), (2, 'N2', 'M0'))
t(aircraft_id, tail_num, model_code)''';
datasource aircraft_by_aircraft_id (aircraft_id, tail_num, model_code: ~model_code)
grain (aircraft_id)
query '''SELECT * FROM (VALUES (0, 'N0', 'M0'), (1, 'N1', 'M0'), (2, 'N2', 'M0'))
t(aircraft_id, tail_num, model_code)''';
"""


def _executor():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    return executor


def _rows(query: str) -> list[tuple]:
    rows = _executor().execute_text(query)[-1].fetchall()
    return sorted((tuple(r) for r in rows), key=str)


@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "select tail_num, sum(group(seats) by id) as s, max(seats) as mx;",
            [("N0", 4, 2), ("N1", 2, 2), ("N2", None, 2), (None, None, 5)],
        ),
        (
            "select tail_num, max(seats) as mx, sum(group(seats) by id) as s;",
            [("N0", 2, 4), ("N1", 2, 2), ("N2", 2, None), (None, 5, None)],
        ),
        (
            (
                "select tail_num, count(id) as n, sum(group(seats) by id) as s,"
                " max(seats) as mx;"
            ),
            [
                ("N0", 2, 4, 2),
                ("N1", 1, 2, 2),
                ("N2", 0, None, 2),
                (None, 0, None, 5),
            ],
        ),
        (
            "select tail_num, sum(group(seats) by id) as s;",
            [("N0", 4), ("N1", 2), ("N2", None)],
        ),
    ],
)
def test_a_sum_beside_the_domain_reader_sums_no_padding(
    query: str, expected: list[tuple]
):
    assert _rows(query) == expected


def test_one_aggregate_pads_and_nothing_is_reunited():
    sql = _executor().generate_sql(
        "select tail_num, sum(group(seats) by id) as s, max(seats) as mx;"
    )[-1]
    assert "is not distinct from" not in sql
    assert "MATERIALIZED" not in sql
