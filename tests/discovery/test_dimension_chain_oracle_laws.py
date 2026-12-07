"""Selects over a fact table and a chain of dimensions, against an oracle over
the raw rows. Each case draws a flight -> aircraft -> model model with carrier
and airport dimensions beside it, and varies what the planner reads, never
what the answer is: whether each binding is complete (`~`) or nullable (`?`),
whether aircraft is sourced at its `tail_num` grain, its `id` grain or both,
and whether count rollups sit beside the facts. Every dimension row is
referenced and every reference resolves, so the answer is the plain join.

The selects pair dimension attributes with a per-flight measure
(`sum(group(seats) by id)`), the shape whose join axis two planner regressions
lost (`test_aggregate_side_parity.py`). A NULL `tail_num` among the flights
exercises the NULL-key pairings (`test_null_key_groups.py`)."""

import random
import re
from collections import defaultdict
from collections.abc import Callable

import pytest

from tests.helpers.rows import fetch_rows
from tests.helpers.walk_order import WALKS, flip_walk_spelling
from trilogy import Dialects
from trilogy.constants import CONFIG

SEEDS = 600
NAMES = ["737", "A320", "E175"]
MAKERS = ["BOEING", "AIRBUS"]
ATTRS = ["model_name", "model_maker", "carrier_name", "airport_name", "tail_num"]
MEASURES = {
    "n": "count(id)",
    "s": "sum(group(seats) by id)",
    "mx": "max(seats)",
}


def _covering(rng: random.Random, n: int, pool: int) -> list[int]:
    picks = [i % pool for i in range(max(n, pool))]
    rng.shuffle(picks)
    return picks


def _lit(v) -> str:
    return "null" if v is None else f"'{v}'" if isinstance(v, str) else str(v)


def _values(rows: list[tuple], columns: str) -> str:
    body = ", ".join("(" + ", ".join(_lit(v) for v in row) + ")" for row in rows)
    return f"SELECT * FROM (VALUES {body}) t({columns})"


def _draw(rng: random.Random) -> tuple[str, list[dict]]:
    models = [
        (f"M{i}", rng.choice(NAMES), rng.choice(MAKERS), rng.randint(1, 9))
        for i in range(rng.randint(1, 3))
    ]
    model_nullable = rng.random() < 0.3
    aircraft = []
    for i, m in enumerate(_covering(rng, rng.randint(1, 4), len(models))):
        code = models[m][0]
        aircraft.append((i, f"N{i}", code))
    if model_nullable:
        aircraft.append((len(aircraft), f"N{len(aircraft)}", None))
    carriers = [(f"C{i}", f"carrier{i}") for i in range(rng.randint(1, 2))]
    airports = [(i, f"P{i}", f"airport{i}") for i in range(rng.randint(1, 2))]
    tail_nullable = rng.random() < 0.3
    n_flights = max(len(aircraft), len(carriers), len(airports)) + rng.randint(0, 3)
    tails = _covering(rng, n_flights, len(aircraft))
    cars = _covering(rng, len(tails), len(carriers))
    ports = _covering(rng, len(tails), len(airports))
    flights = [
        (i, aircraft[t][1], carriers[c][0], airports[p][1])
        for i, (t, c, p) in enumerate(zip(tails, cars, ports))
    ]
    if tail_nullable:
        flights.append((len(flights), None, carriers[0][0], airports[0][1]))

    def mod(nullable: bool) -> str:
        return ("~" if rng.random() < 0.5 else "") + ("?" if nullable else "")

    model_layouts = rng.choice(
        [["tail_num"], ["aircraft_id"], ["tail_num", "aircraft_id"]]
    )
    text = f"""
key model_code string;
property model_code.model_name string;
property model_code.model_maker string;
property model_code.seats int;
datasource aircraft_model (model_code: {"~" if rng.random() < 0.5 else ""}model_code,
    model_name, model_maker, seats) grain (model_code)
query '''{_values(models, 'model_code, model_name, model_maker, seats')} ''';
key aircraft_id int;
unique property aircraft_id.tail_num string;
key carrier_code string;
property carrier_code.carrier_name string;
datasource carrier (carrier_code, carrier_name) grain (carrier_code)
query '''{_values(carriers, 'carrier_code, carrier_name')} ''';
key airport_id int;
property airport_id.airport_code string;
property airport_id.airport_name string;
datasource airport (airport_id, airport_code, airport_name) grain (airport_id)
query '''{_values(airports, 'airport_id, airport_code, airport_name')} ''';
key id int;
datasource flight (id, tail_num: {mod(tail_nullable)}tail_num,
    carrier_code: {mod(False)}carrier_code, airport_code: {mod(False)}airport_code)
grain (id)
query '''{_values(flights, 'id, tail_num, carrier_code, airport_code')} ''';
"""
    for grain in model_layouts:
        text += f"""
datasource aircraft_by_{grain} (aircraft_id, tail_num, model_code: {mod(model_nullable)}model_code)
grain ({grain})
query '''{_values(aircraft, 'aircraft_id, tail_num, model_code')} ''';
"""
    if rng.random() < 0.5:
        counts: dict[str, int] = defaultdict(int)
        for _, _, carrier, _ in flights:
            counts[carrier] += 1
        text += f"""
datasource flight_count_by_carrier (carrier_code, n: count)
grain (carrier_code)
query '''{_values(sorted(counts.items()), 'carrier_code, n')} ''';
auto count <- count(id);
"""
    by_model = {m[0]: m for m in models}
    by_tail = {a[1]: a for a in aircraft}
    names = dict(carriers)
    ports_by_code = {a[1]: a[2] for a in airports}
    rows = []
    for fid, tail, carrier, port in flights:
        model = by_model.get(by_tail[tail][2]) if tail else None
        rows.append(
            {
                "id": fid,
                "tail_num": tail,
                "model_name": model[1] if model else None,
                "model_maker": model[2] if model else None,
                "seats": model[3] if model else None,
                "carrier_name": names[carrier],
                "airport_name": ports_by_code[port],
            }
        )
    return text, rows


def _oracle(rows: list[dict], attrs: list[str], measures: list[str]) -> list[tuple]:
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in rows:
        groups[tuple(r[a] for a in attrs)].append(r)
    out = []
    for key, members in groups.items():
        seats = [m["seats"] for m in members if m["seats"] is not None]
        values = {
            "n": len(members),
            "s": sum(seats) if seats else None,
            "mx": max(seats) if seats else None,
        }
        out.append((*key, *(values[m] for m in measures)))
    return out


def _sorted(rows: list[tuple]) -> list[tuple]:
    return sorted(rows, key=lambda r: tuple((v is None, str(v)) for v in r))


@pytest.mark.parametrize("seed", range(SEEDS))
def test_dimension_chain_select_matches_raw_rows(seed: int):
    _assert_matches_raw_rows(seed)


@pytest.mark.parametrize("walk", WALKS[1:])
@pytest.mark.parametrize("seed", [90])
def test_a_walk_keyed_off_a_pruned_left_keeps_its_widened_type(
    seed: int, monkeypatch: pytest.MonkeyPatch, walk: str
):
    """The flight with no tail counts under a NULL tail with no model: the
    model's join, typed INNER against the seats side walked first, is keyed
    off the count once that pair is pruned, so it stays the widened LEFT."""
    flip_walk_spelling(monkeypatch, walk)
    _assert_matches_raw_rows(seed)


def draw_select(seed: int) -> tuple[str, list[dict], list[str], list[str], str]:
    """The seed's model, raw rows, attributes, measures and select."""
    rng = random.Random(seed)
    text, rows = _draw(rng)
    attrs = rng.sample(ATTRS, rng.randint(1, 3))
    # a fact measure puts the select at the flights' grain; `max(seats)` alone
    # is read off the dimensions
    measures = [rng.choice(["n", "s"])] + (["mx"] if rng.random() < 0.4 else [])
    select = ", ".join([*attrs, *(f"{MEASURES[m]} as {m}" for m in measures)])
    return text, rows, attrs, measures, f"select {select};"


def _assert_matches_raw_rows(seed: int) -> None:
    text, rows, attrs, measures, query = draw_select(seed)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(text)
    got = [tuple(r) for r in fetch_rows(executor, query)]
    assert _sorted(got) == _sorted(_oracle(rows, attrs, measures)), (query, text)


UNFLOWN = """
key model_code string;
property model_code.model_maker string;
datasource aircraft_model (model_code: {model}model_code, model_maker)
grain (model_code)
query '''SELECT * FROM (VALUES ('M0', 'BOEING'), ('M9', 'EMBRAER'))
    t(model_code, model_maker)''';
key aircraft_id int;
unique property aircraft_id.tail_num string;
key id int;
datasource flight (id, tail_num: ?tail_num) grain (id)
query '''SELECT * FROM (VALUES (0, 'N0'), (1, null)) t(id, tail_num)''';
datasource aircraft (aircraft_id, tail_num, model_code) grain (aircraft_id)
query '''SELECT * FROM (VALUES (0, 'N0', 'M0'), (9, 'N9', 'M9'))
    t(aircraft_id, tail_num, model_code)''';
"""


@pytest.mark.parametrize("model", ["", "~"])
@pytest.mark.parametrize("upgrade", [True, False])
def test_a_model_only_an_unflown_aircraft_names_is_no_flights_row(
    model: str, upgrade: bool, monkeypatch: pytest.MonkeyPatch
):
    """The aircraft carry every model, so a `~` on the model table licenses no
    extension row: M9's only aircraft never flew, and the walk's RIGHT join to
    the flights already shed it. The answer is the plain join's, whether or
    not the optimizer narrows the lookup."""
    monkeypatch.setattr(
        CONFIG.optimizations, "upgrade_outer_key_set_equivalence", upgrade
    )
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(UNFLOWN.format(model=model))
    rows = fetch_rows(executor, "select model_maker, count(id) as n;")
    assert _sorted([tuple(r) for r in rows]) == [("BOEING", 1), (None, 1)]


AIRCRAFTLESS = """
key model_code string;
property model_code.model_name string;
datasource aircraft_model (model_code, model_name) grain (model_code)
query '''SELECT * FROM (VALUES ('M0', 'A320'), ('M1', '737'), ('MX', 'E175'),
    ('MY', 'E190')) t(model_code, model_name)''';
key aircraft_id int;
unique property aircraft_id.tail_num string;
datasource aircraft (aircraft_id, tail_num, model_code: ~model_code)
grain (tail_num)
query '''SELECT * FROM (VALUES (0, 'N0', 'M0'), (1, 'N1', 'M1'))
    t(aircraft_id, tail_num, model_code)''';
key id int;
datasource flight (id, tail_num: ~?tail_num) grain (id)
query '''SELECT * FROM (VALUES (0, 'N0'), (1, 'N0'), (2, 'N1'), (3, null))
    t(id, tail_num)''';
"""


UNFLOWN_TAIL = """
key model_code string;
property model_code.seats int;
datasource aircraft_model (model_code: ~model_code, seats) grain (model_code)
query '''SELECT * FROM (VALUES ('M0', 4)) t(model_code, seats)''';
key aircraft_id int;
unique property aircraft_id.tail_num string;
datasource aircraft (aircraft_id, tail_num, model_code) grain (aircraft_id)
query '''SELECT * FROM (VALUES (0, 'N0', 'M0'), (9, 'NX', 'M0'))
    t(aircraft_id, tail_num, model_code)''';
key id int;
datasource flight (id, tail_num: ~tail_num) grain (id)
query '''SELECT * FROM (VALUES (0, 'N0'), (1, 'N0')) t(id, tail_num)''';
"""


def test_a_per_flight_sum_by_tail_shows_the_tail_no_flight_names():
    """The aircraft are sourced at `aircraft_id`, so the flights' `~tail_num`
    spans a unique property of their grain: the lookup through it reaches
    the aircraft, and the select showing `tail_num` asks for the tail. The
    row stream owns the tail's row, and the sum folds that row stream as its
    input, so it builds the rows as the row stream does, aircraft kept."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(UNFLOWN_TAIL)
    rows = fetch_rows(executor, "select tail_num, sum(group(seats) by id) as s;")
    assert _sorted([tuple(r) for r in rows]) == [("N0", 8), ("NX", None)]


def test_a_count_by_tail_keeps_each_aircraftless_model_apart():
    """The count groups by `tail_num`, absent on a model no aircraft flies, so
    it also groups by the `model_code` the tail implies: each such model is its
    own row, paired back to its name, and the tailless flight stays its own."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(AIRCRAFTLESS)
    rows = fetch_rows(executor, "select model_name, tail_num, count(id) as n;")
    assert _sorted([tuple(r) for r in rows]) == [
        ("737", "N1", 1),
        ("A320", "N0", 2),
        ("E175", None, 0),
        ("E190", None, 0),
        (None, None, 1),
    ]


def _with_aircraftless_model(text: str) -> str:
    """The draw with a model no aircraft flies. Every aircraft source binds
    `model_code` `~`, which is now true of them, and the model table is
    complete, so the model is a member of the domain, not a row the table
    merely lacks. Draws whose aircraft bind it complete are the plain law's."""
    text = text.replace(
        "model_code: ~model_code,\n    model_name",
        "model_code: model_code,\n    model_name",
    )
    text = re.sub(
        r"model_code: ~?(\??)model_code\)", r"model_code: ~\1model_code)", text
    )
    return text.replace(
        " t(model_code, model_name, model_maker, seats) '''",
        " t(model_code, model_name, model_maker, seats)"
        " UNION ALL SELECT 'MX', 'A320', 'AIRBUS', 7 '''",
    )


# the model `_with_aircraftless_model` adds, as the select's attributes read it
AIRCRAFTLESS_MODEL = {"model_name": "A320", "model_maker": "AIRBUS"}


@pytest.mark.parametrize("seed", range(SEEDS))
def test_an_aircraftless_model_adds_no_flight_values(seed: int):
    """With a model no aircraft flies, every flight group keeps its own values:
    the per-flight sum and the count read the flights, never the model's
    extension row, whose per-flight value is NULL (no flight) and count 0. A
    key holding NULL may show the extension row beside the flights' own NULL
    group: padding and a value NULL never pair. A select showing a model
    attribute shows the model: the model table is complete, so it is a member
    of the domain, whichever path the flights reach their models by."""
    shown = _assert_flight_values(seed, _with_aircraftless_model)
    attrs = draw_select(seed)[2]
    if AIRCRAFTLESS_MODEL.keys() & set(attrs):
        assert tuple(AIRCRAFTLESS_MODEL.get(a) for a in attrs) in shown, (attrs, shown)


def _with_unflown_tail(text: str) -> str:
    """The draw with a tail no flight names. The flights bind `tail_num` `~`,
    now true of them, and every aircraft source holds the tail: a unique
    property of the aircraft, so the keyspace has no entity for it."""
    text = re.sub(r"tail_num: ~?(\??)tail_num,", r"tail_num: ~\1tail_num,", text)
    return text.replace(
        " t(aircraft_id, tail_num, model_code) '''",
        " t(aircraft_id, tail_num, model_code) UNION ALL SELECT 99, 'NX', 'M0' '''",
    )


@pytest.mark.parametrize("seed", range(SEEDS))
def test_an_unflown_tail_adds_no_flight_values(seed: int):
    """With a tail no flight names, the per-flight values are the flights':
    the aircraft's padded row is the tail's extension row, which no region
    named while regions were entered through a source's grain alone. A
    select showing `tail_num` shows the tail, whichever grain the aircraft
    are sourced at."""
    shown = _assert_flight_values(seed, _with_unflown_tail)
    attrs = draw_select(seed)[2]
    if "tail_num" in attrs:
        assert any(key[attrs.index("tail_num")] == "NX" for key in shown), shown


def _with_unaircrafted_model(text: str) -> str:
    """The draw's own bindings with a model no aircraft flies. Only draws
    whose aircraft sources all bind `model_code` `~` say it truly."""
    return text.replace(
        " t(model_code, model_name, model_maker, seats) '''",
        " t(model_code, model_name, model_maker, seats)"
        " UNION ALL SELECT 'MX', 'A320', 'AIRBUS', 7 '''",
    )


def _aircraft_bind_models_partially(seed: int) -> bool:
    text = _draw(random.Random(seed))[0]
    return not re.search(r"model_code: \??model_code\)", text)


@pytest.mark.parametrize(
    "seed", [s for s in range(SEEDS) if _aircraft_bind_models_partially(s)]
)
def test_an_unaircrafted_model_adds_no_flight_values(seed: int):
    """The model table keeps its own binding. Where it binds `model_code` whole
    the model is its region's row, and the per-flight values read the flights
    alone. Where it binds `~` too, no source holds the whole domain."""
    _assert_flight_values(seed, _with_unaircrafted_model)


def _assert_flight_values(seed: int, extend: Callable[[str], str]) -> set[tuple]:
    text, rows, attrs, measures, query = draw_select(seed)
    select = query.removeprefix("select ").removesuffix(";")
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(extend(text))
    got = [tuple(r) for r in fetch_rows(executor, query)]
    flights = {row[: len(attrs)]: row for row in _oracle(rows, attrs, measures)}
    shown: dict[tuple, list[dict]] = defaultdict(list)
    for row in got:
        key = row[: len(attrs)]
        shown[key].append(dict(zip(measures, row[len(attrs) :])))
    for key, values in shown.items():
        own = dict(zip(measures, flights[key][len(attrs) :])) if key in flights else {}
        alike = [v for v in values if key in flights and _same_flights(v, own)]
        # an extension row whose `n` and `s` read as the flights' own (a NULL
        # sum beside a NULL key) is told apart by `max(seats)`
        solid = [v for v in alike if v == own][:1] or alike[:1]
        rest = [v for v in values if not any(v is x for x in solid)]
        assert all(_is_extension(v) for v in rest), (select, key, values)
        assert len(solid) == (key in flights), (select, key, values)
        assert not (rest and solid) or None in key, (select, key, values)
        assert len(rest) <= 1, (select, key, values)
    assert flights.keys() <= shown.keys(), (select, got)
    return set(shown)


def _same_flights(values: dict, own: dict) -> bool:
    return all(values[m] == own[m] for m in ("n", "s") if m in values)


def _is_extension(values: dict) -> bool:
    return values.get("n", 0) == 0 and values.get("s") is None
