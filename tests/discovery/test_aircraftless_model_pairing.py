"""A model no aircraft flies, beside the flights' own NULL groups. The aircraft bind
`model_code` `~?`, so one flown tail has no model and one flight has no tail:
those are value NULLs, while the unflown model's row has `tail_num` absent.
Each shows once, with its own count and `max(seats)`."""

import pytest

from tests.helpers.rows import fetch_rows
from trilogy import Dialects

MODEL = """
key model_code string;
property model_code.model_name string;
property model_code.model_maker string;
property model_code.seats int;
datasource aircraft_model (model_code, model_name, model_maker, seats)
grain (model_code)
query '''SELECT * FROM (VALUES ('M0', '737', 'BOEING', 6), ('M1', '737', 'AIRBUS', 1),
    ('M2', 'A320', 'BOEING', 4), ('MX', 'A320', 'AIRBUS', 7))
    t(model_code, model_name, model_maker, seats)''';
key aircraft_id int;
unique property aircraft_id.tail_num string;
key id int;
datasource flight (id, tail_num: {tail}tail_num) grain (id)
query '''SELECT * FROM (VALUES (0, 'N0'), (1, 'N1'), (2, 'N2'), (3, 'N3'), (4, null))
    t(id, tail_num)''';
"""

AIRCRAFT = """
datasource aircraft_by_{grain} (aircraft_id, tail_num, model_code: ~?model_code)
grain ({grain})
query '''SELECT * FROM (VALUES (0, 'N0', 'M0'), (1, 'N1', 'M2'), (2, 'N2', 'M1'),
    (3, 'N3', null)) t(aircraft_id, tail_num, model_code)''';
"""


def _rows(query: str, tail: str, grains: list[str]) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(
        MODEL.format(tail=tail) + "".join(AIRCRAFT.format(grain=g) for g in grains)
    )
    return sorted((tuple(r) for r in fetch_rows(executor, query)), key=repr)


def test_a_cover_keeps_the_flights_a_padded_lookup_key_drops():
    """FINAL right-joins the model table onto the `max(seats)` groups, so its
    `model_code` is NULL on the groups of the modelless tail and the tailless
    flight. The count joins after on `model_code`, which both sides carry:
    read off the model table, its INNER equality dropped those groups, and the
    narrowing reached the `max(seats)` input's own join to the model table."""
    assert _rows(
        "select model_name, tail_num, model_maker, count(id) as n, max(seats) as mx;",
        "?",
        ["tail_num", "aircraft_id"],
    ) == [
        ("737", "N0", "BOEING", 1, 6),
        ("737", "N2", "AIRBUS", 1, 1),
        ("A320", "N1", "BOEING", 1, 4),
        ("A320", None, "AIRBUS", 0, 7),
        (None, "N3", None, 1, None),
        (None, None, None, 1, None),
    ]


def test_an_extension_row_pairs_on_the_key_present_on_it():
    """FINAL pairs the count, the model attributes and `max(seats)` on
    `tail_num`, which determines `model_code` on every flight but is absent on
    the unflown model's row. Paired on it alone, the tailless flight took the
    model's attributes and the model's row showed twice."""
    assert _rows(
        "select tail_num, model_maker, model_name, count(id) as n, max(seats) as mx;",
        "~?",
        ["tail_num"],
    ) == [
        ("N0", "BOEING", "737", 1, 6),
        ("N1", "BOEING", "A320", 1, 4),
        ("N2", "AIRBUS", "737", 1, 1),
        ("N3", None, None, 1, None),
        (None, "AIRBUS", "A320", 0, 7),
        (None, None, None, 1, None),
    ]


@pytest.mark.parametrize("tail", ["?", "~?"])
def test_unflown_models_sharing_a_maker_are_one_row(tail: str):
    """Two unflown models of one maker show one row, with the `max(seats)` of
    both, beside the tailless flight's own NULL group."""
    twin = MODEL.replace("('MX',", "('MY', 'A330', 'AIRBUS', 9), ('MX',")
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(twin.format(tail=tail) + AIRCRAFT.format(grain="tail_num"))
    query = "select tail_num, model_maker, count(id) as n, max(seats) as mx;"
    rows = sorted((tuple(r) for r in fetch_rows(executor, query)), key=repr)
    assert rows == [
        ("N0", "BOEING", 1, 6),
        ("N1", "BOEING", 1, 4),
        ("N2", "AIRBUS", 1, 1),
        ("N3", None, 1, None),
        (None, "AIRBUS", 0, 9),
        (None, None, 1, None),
    ]
