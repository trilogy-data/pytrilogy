"""Extension rows the keyspace had no region for (seams 60 and 61 of
`docs/query_gen_simplification_audit_2026_10.md`). Each per-flight value reads
the flights alone: a tail or model no flight reaches is an extension row, with
no per-flight value (NULL) and no flights (count 0)."""

import pytest

from tests.helpers.rows import fetch_rows
from trilogy import Dialects

MODEL = """
key model_code string;
property model_code.model_maker string;
property model_code.seats int;
datasource aircraft_model (model_code: {model}model_code, model_maker, seats)
grain (model_code)
query '''SELECT * FROM (VALUES ('M0', 'BOEING', 5), ('M1', 'AIRBUS', 7){extra_model})
    t(model_code, model_maker, seats)''';
key aircraft_id int;
unique property aircraft_id.tail_num string;
key id int;
datasource flight (id, tail_num: {tail}tail_num) grain (id)
query '''SELECT * FROM (VALUES (0, 'N0'), (1, 'N0'), (2, 'N1')) t(id, tail_num)''';
datasource aircraft (aircraft_id, tail_num, model_code: {aircraft}model_code)
grain (aircraft_id)
query '''SELECT * FROM (VALUES (0, 'N0', 'M0'), (1, 'N1', 'M1'){extra_tail})
    t(aircraft_id, tail_num, model_code)''';
"""

UNFLOWN_TAIL = {"tail": "~", "extra_tail": ", (9, 'NX', 'M1')"}
PEER_MODELS = {"model": "~", "aircraft": "~", "extra_model": ", ('MX', 'EMBRAER', 3)"}

BY_TAIL = """
datasource aircraft_by_tail (aircraft_id, tail_num, model_code: ~model_code)
grain (tail_num)
query '''SELECT * FROM (VALUES (0, 'N0', 'M0'), (1, 'N1', 'M1'), (9, 'NX', 'M1'))
    t(aircraft_id, tail_num, model_code)''';
"""


def _rows(query: str, extra: str = "", **binding: str) -> list[tuple]:
    params = {
        "model": "",
        "tail": "",
        "aircraft": "",
        "extra_model": "",
        "extra_tail": "",
    }
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(**{**params, **binding}) + extra)
    return sorted((tuple(r) for r in fetch_rows(executor, query)), key=repr)


def test_an_unflown_tail_is_an_extension_row():
    """`tail_num` is a unique property, not an entity, so no source's grain
    named it and no region held the tail no flight names: the per-flight
    group read the aircraft's padded row as one NULL flight."""
    assert _rows(
        "select model_maker, sum(group(seats) by id) as s, count(id) as n;",
        **UNFLOWN_TAIL,
    ) == [("AIRBUS", 7, 1), ("BOEING", 10, 2)]
    assert _rows(
        "select tail_num, sum(group(seats) by id) as s, count(id) as n;",
        **UNFLOWN_TAIL,
    ) == [("N0", 10, 2), ("N1", 7, 1), ("NX", None, 0)]


@pytest.mark.parametrize("aircraft", ["~", "~?"])
def test_a_model_every_binding_holds_partially_is_an_extension_row(aircraft: str):
    """Both bindings of `model_code` are `~`: the domain is their rows
    together, so the model no aircraft names is a member and a region's row.
    The flights hold the tail whole, and the lookup through it is what
    carries a flight's model, so the region is kept out of theirs."""
    binding = {**PEER_MODELS, "aircraft": aircraft}
    assert _rows(
        "select model_maker, sum(group(seats) by id) as s, count(id) as n;",
        **binding,
    ) == [("AIRBUS", 7, 1), ("BOEING", 10, 2), ("EMBRAER", None, 0)]
    assert _rows("select tail_num, sum(group(seats) by id) as s;", **binding) == [
        ("N0", 10),
        ("N1", 7),
    ]


def test_a_witness_own_partial_binding_pads_its_region():
    """The tail-grain aircraft binds `~model_code` where the other aircraft
    source binds it whole. The region is read off the whole binding, but a
    join through the partial one pads the same rows."""
    assert _rows(
        "select model_maker, sum(group(seats) by id) as s, count(id) as n;",
        BY_TAIL,
        **UNFLOWN_TAIL,
    ) == [("AIRBUS", 7, 1), ("BOEING", 10, 2)]


def test_a_span_dimension_is_no_peer_fact():
    """Both bindings of `model_code` are `~`, the aircraft's nullable too. An
    extent-free merge of the model table and the aircraft keeps the aircraft:
    the model table is the span's dimension, not a peer fact, so the unflown
    tail reads no flight's seats."""
    rows = _rows(
        "select tail_num, model_maker, sum(group(seats) by id) as s;",
        **{**UNFLOWN_TAIL, "model": "~", "aircraft": "~?"},
    )
    assert [r for r in rows if r[0] != "NX"] == [
        ("N0", "BOEING", 10),
        ("N1", "AIRBUS", 7),
    ]
    assert all(r[2] is None for r in rows if r[0] == "NX")
