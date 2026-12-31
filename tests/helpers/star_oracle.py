"""Flights, two airport roles and an aircraft -> model chain, with an oracle
over the raw rows. Every dimension holds a member no fact names, and the airport
is keyed on its code or on a surrogate the fact never carries (#1408): the
answer is the same however it is declared."""

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass

from tests.helpers.rows import fetch_rows
from trilogy import Dialects, Executor

Row = dict[str, object]


@dataclass(frozen=True)
class Members:
    airports: dict[str, tuple[str, str | None]]
    models: dict[int, tuple[str, int]]
    aircraft: dict[str, tuple[int, int]]


ONE_UNMATCHED = Members(
    airports={
        "X": ("Xray", "c1"),
        "Y": ("Yank", "c1"),
        "Z": ("Zulu", "c2"),
        "W": ("Whis", None),
        "V": ("Vern", "c3"),
    },
    models={1: ("m1", 100), 2: ("m2", 200), 3: ("m3", 300)},
    aircraft={"A": (1, 2000), "B": (2, 2001), "C": (2, 2000)},
)
# several members no fact names, sharing a name, a city, a model or a year: a
# value they show is one group of all of them
SHARED_VALUES = Members(
    airports=ONE_UNMATCHED.airports
    | {"U": ("Vern", "c3"), "T": ("Whis", None), "R": ("Yank", "c1")},
    models=ONE_UNMATCHED.models | {4: ("m3", 300), 5: ("m3", 300), 6: ("m2", 200)},
    aircraft=ONE_UNMATCHED.aircraft | {"D": (2, 2001), "E": (1, 2000), "F": (5, 2002)},
)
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


def _model(declared: str, members: Members) -> str:
    airports = [
        (i, code, *named) for i, (code, named) in enumerate(members.airports.items())
    ]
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
        + _values([(m, *v) for m, v in members.models.items()], "model, mname, seats")
        + "datasource aircraft (tail, model: ~model, year) grain (tail)\n"
        + _values([(t, *v) for t, v in members.aircraft.items()], "tail, model, year")
        + "datasource flights (id, o_code: ~o_code, d_code: ~d_code, tail: ~tail, w)"
        + " grain (id)\n"
        + _values(FLIGHTS, "id, o_code, d_code, tail, w")
    )


def _airport(role: str, code: str, members: Members) -> Row:
    name, city = members.airports[code]
    return {f"{role}_code": code, f"{role}_name": name, f"{role}_city": city}


def _model_row(model: int, members: Members) -> Row:
    mname, seats = members.models[model]
    return {"model": model, "mname": mname, "seats": seats}


def _aircraft(tail: str, members: Members) -> Row:
    model, year = members.aircraft[tail]
    return {"tail": tail, "year": year, **_model_row(model, members)}


def _universe(members: Members) -> list[Row]:
    """The facts, then each member no row before it names."""
    rows = [
        {
            "id": i,
            "w": w,
            **_airport("o", o, members),
            **_airport("d", d, members),
            **_aircraft(t, members),
        }
        for i, o, d, t, w in FLIGHTS
    ]
    dimensions: list[tuple[str, list[Row]]] = [
        ("o_code", [_airport("o", code, members) for code in members.airports]),
        ("d_code", [_airport("d", code, members) for code in members.airports]),
        ("tail", [_aircraft(tail, members) for tail in members.aircraft]),
        ("model", [_model_row(model, members) for model in members.models]),
    ]
    for key, dimension in dimensions:
        named = {row.get(key) for row in rows}
        rows += [member for member in dimension if member[key] not in named]
    return rows


def _total(values: list) -> object:
    return sum(values) if values else None


def _largest(values: list) -> object:
    return max(values, default=None)


# measure -> (the key it is over, the column it reads, how it folds)
MEASURES: dict[str, tuple[str, str, Callable[[list], object]]] = {
    "count(id)": ("id", "id", len),
    "sum(w)": ("id", "w", _total),
    "max(w)": ("id", "w", _largest),
    "sum(group(seats) by id)": ("id", "seats", _total),
    "max(seats)": ("model", "seats", _largest),
    "count(tail)": ("tail", "tail", len),
    "count(model)": ("model", "model", len),
    "count(d_code)": ("d_code", "d_code", len),
    "count(o_code)": ("o_code", "o_code", len),
}
WHERES: dict[str, Callable[[Row], bool]] = {
    "": lambda r: True,
    "o_name = 'Yank'": lambda r: r.get("o_name") == "Yank",
    "o_name = 'Xray'": lambda r: r.get("o_name") == "Xray",
    "o_code = 'X'": lambda r: r.get("o_code") == "X",
    "o_code = 'Y'": lambda r: r.get("o_code") == "Y",
    "o_city = 'c1'": lambda r: r.get("o_city") == "c1",
    "o_city = 'c1' and o_name != 'Zulu'": lambda r: r.get("o_city") == "c1",
    "o_city is not null": lambda r: r.get("o_city") is not None,
    "mname = 'm2'": lambda r: r.get("mname") == "m2",
    "mname != 'm1'": lambda r: r.get("mname") not in (None, "m1"),
    "year = 2000": lambda r: r.get("year") == 2000,
    "o_city = 'c1' and d_name = 'Yank'": lambda r: r.get("o_city") == "c1"
    and r.get("d_name") == "Yank",
    "o_city = 'c1' and mname = 'm2'": lambda r: r.get("o_city") == "c1"
    and r.get("mname") == "m2",
    "id is not null": lambda r: "id" in r,
    "w > 1": lambda r: r.get("w", 0) > 1,  # type: ignore[operator]
    "o_city = 'c1' and w > 1": lambda r: r.get("o_city") == "c1"
    and r.get("w", 0) > 1,  # type: ignore[operator]
    "o_name = 'Xray' or mname = 'm3'": lambda r: r.get("o_name") == "Xray"
    or r.get("mname") == "m3",
    "o_name = 'Yank' or o_city = 'c2'": lambda r: r.get("o_name") == "Yank"
    or r.get("o_city") == "c2",
}
# one atom over two or three dimensions; apart from WHERES, which the seeds draw on
ACROSS: dict[str, Callable[[Row], bool]] = {
    "o_name = 'Xray' or mname = 'm3'": WHERES["o_name = 'Xray' or mname = 'm3'"],
    "o_city = 'c3' or d_name = 'Yank'": lambda r: r.get("o_city") == "c3"
    or r.get("d_name") == "Yank",
    "o_code = 'Y' or year = 2000": lambda r: r.get("o_code") == "Y"
    or r.get("year") == 2000,
    "d_code = 'W' or model = 3": lambda r: r.get("d_code") == "W"
    or r.get("model") == 3,
    "o_name = 'Vern' or d_name = 'Whis' or mname = 'm2'": lambda r: (
        r.get("o_name") == "Vern" or r.get("d_name") == "Whis" or r.get("mname") == "m2"
    ),
    "(o_name = 'Yank' or mname = 'm3') and o_city is not null": lambda r: (
        (r.get("o_name") == "Yank" or r.get("mname") == "m3")
        and r.get("o_city") is not None
    ),
}


def _measure(measure: str, rows: list[Row]) -> object:
    key, column, fold = MEASURES[measure]
    held = {r[key]: r[column] for r in rows if r.get(key) is not None}
    return fold(list(held.values()))


def _expected(
    dims: list[str], measures: list[str], where: str, members: Members
) -> list[tuple]:
    read = {*dims, *(MEASURES[m][0] for m in measures)}
    keeps = {**WHERES, **ACROSS}[where]
    groups: dict[tuple, list[Row]] = defaultdict(list)
    for row in _universe(members):
        if keeps(row) and read & row.keys():
            groups[tuple(row.get(d) for d in dims)].append(row)
    return [
        (*group, *(_measure(m, rows) for m in measures))
        for group, rows in groups.items()
    ]


def star_executor(declared: str, members: Members = ONE_UNMATCHED) -> Executor:
    executor = Dialects.DUCK_DB.default_executor()
    # DuckDB 2.0.1 reads a shared join's column off the wrong airport role (the
    # family of duckdb/duckdb#30706): these check the rows our SQL asks for
    executor.execute_raw_sql("set disabled_optimizers = 'common_subplan'")
    executor.parse_text(_model(declared, members))
    return executor


def assert_matches_oracle(
    executor: Executor,
    dims: list[str],
    measures: list[str],
    where: str,
    members: Members = ONE_UNMATCHED,
) -> None:
    shown = [*dims, *(f"{m} as m{i}" for i, m in enumerate(measures))]
    query = f"{f'where {where} ' if where else ''}select {', '.join(shown)};"
    rows = [tuple(r) for r in fetch_rows(executor, query)]
    expected = _expected(dims, measures, where, members)
    assert sorted(rows, key=str) == sorted(expected, key=str), query
