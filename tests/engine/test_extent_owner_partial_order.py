"""Two aggregates by `tail_num`, neither reading the other, and the model's
rows. A model no aircraft flies (`{model_code}`) and its twin kept by a
completion share their spans, so the model domain owns both and only what
reads it pads (seam 65); before, a partial order (since deleted) elected
the aggregate reading the domain (`max(seats)`). The per-flight sum pairs on
solid keys, so a tail with no flights and a model with no aircraft sum
nothing, whether or not `max(seats)` is selected beside it. Elected by how
many exposers each read, the sum padded flights onto the models and summed
their seats under a NULL flight."""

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


def test_an_undemanded_span_reads_the_scan_the_sum_reads():
    """`model_code` is a span of a region nothing here demands, so the tails
    are read off the `~model_code` scan the per-flight sum already joins, not
    a second aircraft table that binds nothing the first lacks (seam 78)."""
    sql = _executor().generate_sql("select tail_num, sum(group(seats) by id) as s;")[-1]
    assert "aircraft_by_aircraft_id" not in sql
    assert sql.count("WITH") == 1 and sql.count(" as (") == 5


def test_a_sum_by_airport_sums_no_padding():
    """Dimension-chain seed 29, with an aircraft-less model and a flightless
    tail added: their rows carry no flight, so they sum nothing, as the same
    select without `max(seats)` shows. The per-flight group is extent-free for
    both spans, so its slice of the ROOT pads neither, though the ROOT, which
    feeds the owner, pads both."""
    import random
    import re

    from tests.discovery.test_dimension_chain_oracle_laws import _draw

    text, _ = _draw(random.Random(29))
    text = text.replace(
        " t(model_code, model_name, model_maker, seats) '''",
        " t(model_code, model_name, model_maker, seats)"
        " UNION ALL SELECT 'MX', 'A320', 'AIRBUS', 7 '''",
    )
    text = re.sub(
        r"(t\(aircraft_id, tail_num, model_code\)) '''",
        r"\1 UNION ALL SELECT 99, 'NX', 'M0' '''",
        text,
    )
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(text)
    rows = executor.execute_text(
        "select airport_name, tail_num, max(seats) as mx,"
        " sum(group(seats) by id) as s;"
    )[-1].fetchall()
    extension = sorted(
        (tuple(r) for r in rows if r[0] is None and r[1] in ("NX", None)), key=str
    )
    assert extension == [(None, "NX", 5, None), (None, None, 7, None)]


UNFLOWN_MODEL = """
key model_code string;
property model_code.model_name string;
property model_code.seats int;
datasource aircraft_model (model_code, model_name, seats) grain (model_code)
query '''SELECT * FROM (VALUES ('M0', 'A320', 9), ('M1', 'A320', 1), ('MX', 'A320', 7))
t(model_code, model_name, seats)''';
key aircraft_id int;
unique property aircraft_id.tail_num string;
key id int;
datasource flight (id, tail_num) grain (id)
query '''SELECT * FROM (VALUES (0, 'N0'), (1, 'N1'), (2, 'N1')) t(id, tail_num)''';
datasource aircraft (aircraft_id, tail_num, model_code: ~model_code) grain (aircraft_id)
query '''SELECT * FROM (VALUES (0, 'N0', 'M1'), (1, 'N1', 'M0'))
t(aircraft_id, tail_num, model_code)''';
"""


@pytest.mark.parametrize(
    "query, expected",
    [
        ("select model_name, sum(group(seats) by id) as s;", [("A320", 19)]),
        (
            "select model_code, sum(group(seats) by id) as s;",
            [("M0", 18), ("M1", 1), ("MX", None)],
        ),
        (
            "select model_name, count(id) as n, sum(group(seats) by id) as s;",
            [("A320", 3, 19)],
        ),
    ],
)
def test_a_per_flight_value_is_null_on_an_unflown_model(
    query: str, expected: list[tuple]
):
    """No group owns `model_code` (no group holds it), so each branch pads
    its own copy of MX. The per-flight group is keyed by `id`, absent on MX's
    row: grouped over the padding it made one NULL-flight group of MX's seats,
    which the sum paired back null-safely (26, and 7 for MX). It is
    extent-free for the region (`absent_spans`), so it reads the flights
    alone."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(UNFLOWN_MODEL)
    rows = executor.execute_text(query)[-1].fetchall()
    assert sorted((tuple(r) for r in rows), key=str) == expected
