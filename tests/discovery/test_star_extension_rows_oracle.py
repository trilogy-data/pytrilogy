"""Named selects over the star of `star_oracle.py`, one for each way a join or
a region lost or split a row. `test_star_extension_rows_laws.py` runs the grid
and the random seeds they came from."""

import pytest

from tests.helpers.star_oracle import (
    DECLARED,
    SHARED_VALUES,
    assert_matches_oracle,
    star_executor,
)
from trilogy import Executor

ACROSS_ROLES = "o_name = 'Xray' or mname = 'm3'"
THREE_WAY = "o_name = 'Vern' or d_name = 'Whis' or mname = 'm2'"
WITHIN_ONE = "o_name = 'Yank' or o_city = 'c2'"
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
    ("o_name", "sum(group(seats) by id)", "o_name = 'Yank'"),
    ("d_code, d_name", "sum(group(seats) by id)", ""),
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
    (
        "d_code",
        "count(id), sum(group(seats) by id), sum(w)",
        "o_city = 'c1' and d_name = 'Yank'",
    ),
    (
        "o_code, o_name, d_code",
        "sum(group(seats) by id), count(o_code)",
        "o_city = 'c1' and d_name = 'Yank'",
    ),
    ("year", "count(o_code), count(d_code)", ""),
    ("d_name", "count(o_code), count(model)", ""),
    ("year", "count(tail)", "mname != 'm1'"),
    ("tail, o_name", "sum(w)", "o_code = 'Y' or year = 2000"),
    ("mname, tail", "count(tail)", "d_code = 'W' or model = 3"),
    ("mname, tail", "sum(w)", "d_code = 'W' or model = 3"),
    ("o_name, d_name", "", "o_city = 'c3' or d_name = 'Yank'"),
    ("o_code", "sum(group(seats) by id)", "o_city = 'c3' or d_name = 'Yank'"),
    ("d_name, o_name", "count(o_code), max(seats)", "o_name = 'Xray' or mname = 'm3'"),
    (
        "o_name, d_code",
        "count(model), count(o_code)",
        "o_name = 'Xray' or mname = 'm3'",
    ),
    ("d_name, d_code", "count(o_code), count(tail)", "o_name = 'Xray' or mname = 'm3'"),
    (
        "o_code, tail, d_code, year",
        "count(o_code), count(tail)",
        "o_name = 'Xray' or mname = 'm3'",
    ),
    (
        "tail, w, o_city, id",
        "count(d_code), sum(group(seats) by id), count(tail)",
        "o_name = 'Xray' or mname = 'm3'",
    ),
    (
        "o_code, o_name, tail, year",
        "count(tail), count(d_code)",
        "o_name = 'Xray' or mname = 'm3'",
    ),
    (
        "d_code, w",
        "count(id), count(o_code), sum(w)",
        "o_name = 'Yank' or o_city = 'c2'",
    ),
    ("model, id, d_code", "max(seats)", "o_name = 'Xray' or mname = 'm3'"),
    ("d_name", "count(tail), count(o_code)", "o_name = 'Xray' or mname = 'm3'"),
    (
        "w, id, tail, year",
        "max(seats), count(d_code)",
        "o_name = 'Yank' or o_city = 'c2'",
    ),
    ("mname, model, o_city, o_name", "count(tail)", "o_name = 'Yank' or o_city = 'c2'"),
    (
        "d_name, model, mname, o_city",
        "count(model)",
        "o_name = 'Yank' or o_city = 'c2'",
    ),
    ("model, o_city, tail", "max(w)", "o_name = 'Yank' or o_city = 'c2'"),
    ("model, o_name", "sum(w)", ""),
    ("o_city, tail", "max(seats), count(model)", ""),
    ("o_city, id", "count(d_code)", ""),
    ("o_name, id, d_city", "count(model), sum(w)", ""),
    ("o_code, d_city, o_name", "count(model), max(w)", ""),
    ("year, tail, d_city", "sum(w), count(o_code)", ""),
    ("o_code, model, tail", "count(d_code), count(id)", ""),
    ("mname, tail", "count(d_code)", "d_code = 'W' or model = 3"),
    ("mname, tail", "count(o_code)", THREE_WAY),
    ("model, tail", "count(tail), count(o_code)", THREE_WAY),
    ("mname, year", "count(tail), count(o_code)", THREE_WAY),
]
SHARED_CASES: list[tuple[str, str, str]] = [
    ("id, d_city", "count(d_code)", ""),
    ("o_code, year, tail", "count(model)", ""),
    ("o_name, year, tail", "count(o_code)", ""),
    ("mname, model, tail", "max(seats)", ""),
    ("model, year, tail", "count(model)", ""),
    ("o_code, mname, tail", "count(id)", ""),
    ("o_name, id", "sum(group(seats) by id), count(model)", ""),
    ("mname, tail, d_name", "count(model), count(id)", "mname != 'm1'"),
    ("mname, year, tail", "max(seats), count(id)", ""),
    ("mname, o_name, tail", "max(seats), count(id)", ""),
    ("mname, o_city, tail", "max(seats)", "mname != 'm1'"),
    ("mname, o_name, tail", "max(seats)", "mname != 'm1'"),
    ("mname, d_code, tail", "max(seats)", "mname != 'm1'"),
    ("mname, o_city, tail", "count(model)", "mname != 'm1'"),
    ("mname, o_name, tail", "count(model)", "mname != 'm1'"),
    ("mname, d_code, tail", "count(model)", "mname != 'm1'"),
]


@pytest.fixture(scope="module", params=list(DECLARED))
def flights(request: pytest.FixtureRequest) -> Executor:
    return star_executor(request.param)


@pytest.mark.parametrize("dims,measures,where", CASES)
def test_every_kept_member_is_a_row(
    flights: Executor, dims: str, measures: str, where: str
) -> None:
    measured = [m for m in measures.split(", ") if m]
    assert_matches_oracle(flights, dims.split(", "), measured, where)


@pytest.fixture(scope="module", params=list(DECLARED))
def shared_flights(request: pytest.FixtureRequest) -> Executor:
    return star_executor(request.param, SHARED_VALUES)


@pytest.mark.parametrize("dims,measures,where", SHARED_CASES)
def test_members_sharing_a_value_are_one_row(
    shared_flights: Executor, dims: str, measures: str, where: str
) -> None:
    assert_matches_oracle(
        shared_flights, dims.split(", "), measures.split(", "), where, SHARED_VALUES
    )


@pytest.mark.parametrize(
    "dims,measures,where,joins",
    [
        ("o_code", "count(model), count(id)", "o_name = 'Xray'", 3),
        ("o_code, year", "max(seats), sum(w)", "o_name = 'Xray'", 4),
        ("tail, o_city", "count(model), max(w), sum(w)", "o_code = 'X'", 3),
        ("d_name, o_name", "count(o_code), max(seats)", ACROSS_ROLES, 5),
        ("o_name, d_code", "count(model), count(o_code)", ACROSS_ROLES, 5),
        ("d_code", "count(id), count(o_code)", WITHIN_ONE, 3),
        ("model, o_name, tail", "max(w)", WITHIN_ONE, 2),
        ("o_code, tail", "sum(w), count(model)", "d_code = 'W' or model = 3", 4),
    ],
)
def test_aggregates_share_the_filtered_rows(
    flights: Executor, dims: str, measures: str, where: str, joins: int
) -> None:
    columns = [*dims.split(", "), *measures.split(", ")]
    selected = ", ".join(
        f"{c} as m{i}" if "(" in c else c for i, c in enumerate(columns)
    )
    assert_matches_oracle(flights, dims.split(", "), measures.split(", "), where)
    sql = flights.generate_sql(f"where {where} select {selected};")[-1]
    assert sql.count("JOIN") <= joins
