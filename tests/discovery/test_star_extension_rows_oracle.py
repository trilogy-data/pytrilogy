"""Selects over flights, two airport roles and an aircraft -> model chain,
against an oracle over the raw rows. Every dimension holds a member no fact
names, and the airport is keyed on its code or on a surrogate the fact never
carries (#1408): the answer is the same however it is declared."""

from collections import defaultdict
from collections.abc import Callable

import pytest

from tests.helpers.rows import fetch_rows
from trilogy import Dialects, Executor

Row = dict[str, object]

AIRPORTS = {
    "X": ("Xray", "c1"),
    "Y": ("Yank", "c1"),
    "Z": ("Zulu", "c2"),
    "W": ("Whis", None),
    "V": ("Vern", "c3"),
}
MODELS = {1: ("m1", 100), 2: ("m2", 200), 3: ("m3", 300)}
AIRCRAFT = {"A": (1, 2000), "B": (2, 2001), "C": (2, 2000)}
FLIGHTS = [
    (1, "X", "Y", "A", 5),
    (2, "X", "Z", "A", 7),
    (3, "Z", "X", "B", 1),
    (4, "X", "Y", "B", 2),
]
DECLARED = {
    "key": """key {r}_code string;
property {r}_code.{r}_name string; property {r}_code.{r}_city string;
datasource {r}_air ({r}_code, {r}_name, {r}_city: ?{r}_city) grain ({r}_code)""",
    "property": """key {r}_id int; property {r}_id.{r}_code string;
property {r}_id.{r}_name string; property {r}_id.{r}_city string;
datasource {r}_air ({r}_id, {r}_code, {r}_name, {r}_city: ?{r}_city) grain ({r}_id)""",
    "unique property": """key {r}_id int; unique property {r}_id.{r}_code string;
property {r}_id.{r}_name string; property {r}_id.{r}_city string;
datasource {r}_air ({r}_id, {r}_code, {r}_name, {r}_city: ?{r}_city) grain ({r}_id)""",
}


def _values(rows: list[tuple], columns: str) -> str:
    body = ", ".join(str(row).replace("None", "null") for row in rows)
    return f"query '''select * from (values {body}) t({columns})''';\n"


def _model(declared: str) -> str:
    airports = [(i, code, *named) for i, (code, named) in enumerate(AIRPORTS.items())]
    roles = "".join(
        DECLARED[declared].format(r=r)
        + "\n"
        + _values(airports, f"{r}_id, {r}_code, {r}_name, {r}_city")
        for r in "od"
    )
    return (
        roles
        + """key model int; property model.mname string; property model.seats int;
key tail string; property tail.year int;
key id int; property id.w int;
datasource models (model, mname, seats) grain (model)
"""
        + _values([(m, *v) for m, v in MODELS.items()], "model, mname, seats")
        + "datasource aircraft (tail, model: ~model, year) grain (tail)\n"
        + _values([(t, *v) for t, v in AIRCRAFT.items()], "tail, model, year")
        + "datasource flights (id, o_code: ~o_code, d_code: ~d_code, tail: ~tail, w)"
        + " grain (id)\n"
        + _values(FLIGHTS, "id, o_code, d_code, tail, w")
    )


def _airport(role: str, code: str) -> Row:
    name, city = AIRPORTS[code]
    return {f"{role}_code": code, f"{role}_name": name, f"{role}_city": city}


def _model_row(model: int) -> Row:
    return {"model": model, "mname": MODELS[model][0], "seats": MODELS[model][1]}


def _aircraft(tail: str) -> Row:
    model, year = AIRCRAFT[tail]
    return {"tail": tail, "year": year, **_model_row(model)}


def _universe() -> list[Row]:
    """The facts, then each member no row before it names."""
    rows = [
        {"id": i, "w": w, **_airport("o", o), **_airport("d", d), **_aircraft(t)}
        for i, o, d, t, w in FLIGHTS
    ]
    members: list[tuple[str, list[Row]]] = [
        ("o_code", [_airport("o", code) for code in AIRPORTS]),
        ("d_code", [_airport("d", code) for code in AIRPORTS]),
        ("tail", [_aircraft(tail) for tail in AIRCRAFT]),
        ("model", [_model_row(model) for model in MODELS]),
    ]
    for key, dimension in members:
        named = {row.get(key) for row in rows}
        rows += [member for member in dimension if member[key] not in named]
    return rows


# measure -> (the key it is over, the column it reads, how it folds)
MEASURES: dict[str, tuple[str, str, Callable[[list], object]]] = {
    "count(id)": ("id", "id", len),
    "sum(w)": ("id", "w", lambda v: sum(v) if v else None),
    "sum(group(seats) by id)": ("id", "seats", lambda v: sum(v) if v else None),
    "max(seats)": ("model", "seats", lambda v: max(v, default=None)),
    "count(tail)": ("tail", "tail", len),
    "count(model)": ("model", "model", len),
    "count(o_code)": ("o_code", "o_code", len),
    "count(d_code)": ("d_code", "d_code", len),
}
WHERES: dict[str, Callable[[Row], bool]] = {
    "": lambda r: True,
    "o_name = 'Yank'": lambda r: r.get("o_name") == "Yank",
    "o_code = 'X'": lambda r: r.get("o_code") == "X",
    "o_city = 'c1'": lambda r: r.get("o_city") == "c1",
    "mname = 'm2'": lambda r: r.get("mname") == "m2",
    "o_name = 'Xray' or mname = 'm3'": lambda r: r.get("o_name") == "Xray"
    or r.get("mname") == "m3",
}


def _measure(measure: str, rows: list[Row]) -> object:
    key, column, fold = MEASURES[measure]
    held = {r[key]: r[column] for r in rows if r.get(key) is not None}
    return fold(list(held.values()))


def _expected(dims: list[str], measures: list[str], where: str) -> list[tuple]:
    read = {*dims, *(MEASURES[m][0] for m in measures)}
    groups: dict[tuple, list[Row]] = defaultdict(list)
    for row in _universe():
        if WHERES[where](row) and read & row.keys():
            groups[tuple(row.get(d) for d in dims)].append(row)
    return [
        (*group, *(_measure(m, rows) for m in measures))
        for group, rows in groups.items()
    ]


CASES: list[tuple[str, str, str]] = [
    ("o_city, o_code, mname", "", ""),
    ("o_name, d_name, mname", "", ""),
    ("o_name", "count(id)", ""),
    ("d_code", "count(tail)", ""),
    ("d_city", "max(seats)", ""),
    ("o_name", "count(o_code), count(model)", ""),
    ("o_name, mname", "count(id), sum(w)", ""),
    ("mname, model", "count(d_code)", ""),
    ("tail, d_code", "sum(group(seats) by id)", ""),
    ("d_code, model, year, tail", "count(id)", ""),
    ("o_city, o_code, mname, tail", "count(id)", ""),
    ("d_city, d_code, mname, tail", "count(o_code)", ""),
    ("o_name", "count(id)", "o_name = 'Yank'"),
    ("d_name", "count(id)", "o_code = 'X'"),
    ("o_name, mname", "sum(group(seats) by id)", "o_city = 'c1'"),
    ("tail, d_name", "count(o_code)", "mname = 'm2'"),
    ("year, o_code", "", "o_name = 'Xray' or mname = 'm3'"),
    ("d_code, id", "sum(w), count(d_code)", "o_name = 'Xray' or mname = 'm3'"),
    ("d_name, mname", "count(o_code), count(id)", ""),
    ("d_name, o_code", "count(id), count(tail)", "o_name = 'Xray' or mname = 'm3'"),
    (
        "o_city, model, id",
        "count(o_code), count(tail), count(id)",
        "o_name = 'Xray' or mname = 'm3'",
    ),
]


@pytest.fixture(scope="module", params=list(DECLARED))
def flights(request: pytest.FixtureRequest) -> Executor:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(_model(request.param))
    return executor


@pytest.mark.parametrize("dims,measures,where", CASES)
def test_every_kept_member_is_a_row(
    flights: Executor, dims: str, measures: str, where: str
) -> None:
    measured = [m for m in measures.split(", ") if m]
    shown = [dims, *(f"{m} as m{i}" for i, m in enumerate(measured))]
    query = f"{f'where {where} ' if where else ''}select {', '.join(shown)};"
    rows = [tuple(r) for r in fetch_rows(flights, query)]
    assert sorted(rows, key=str) == sorted(
        _expected(dims.split(", "), measured, where), key=str
    )
