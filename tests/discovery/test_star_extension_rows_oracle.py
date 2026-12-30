"""Named selects over the star of `star_oracle.py`, one for each way a join or
a region lost or split a row. `test_star_extension_rows_laws.py` runs the grid
and the random seeds they came from."""

import pytest

from tests.helpers.star_oracle import DECLARED, assert_matches_oracle, star_executor
from trilogy import Executor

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


@pytest.mark.parametrize(
    "dims,measures,where,joins",
    [
        ("o_code", "count(model), count(id)", "o_name = 'Xray'", 3),
        ("o_code, year", "max(seats), sum(w)", "o_name = 'Xray'", 4),
        ("tail, o_city", "count(model), max(w), sum(w)", "o_code = 'X'", 3),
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
