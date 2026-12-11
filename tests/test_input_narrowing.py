"""Issue #1269: a source called once per input value is called only for the
values the query can keep a row of. Every case counts the function's actual
invocations (`note`, a UDF the table function calls) in both call modes, the
query's own ``LATERAL`` and one call per value read ahead, and holds the rows
to the ones read when every value is called.

The rules are `formal/Trilogy/Inputs.lean`; `test_calls_are_the_narrowed_set`
holds random tables and filters to its `narrowed`."""

import random
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

import pytest

from trilogy import Dialects, Environment, Executor
from trilogy.core import address_inputs
from trilogy.core.address_inputs import MissingSourceArgumentException
from trilogy.core.models.execute import CTE, InputProvider, Join

MODEL = """
key latitude float;
key longitude float;
key day int;
property <latitude, longitude, day>.temp float;
datasource forecast (latitude, longitude, day, temp)
grain (latitude, longitude, day)
address forecast_fn(latitude, longitude);

key city string;
key country string;
key region string;
key visit int;
property city.population int;
property day.day_name string;
datasource cities (city, lat: latitude, lon: longitude, population)
grain (city) address cities;
datasource city_country ({city_binding}, country) grain (city) address city_country;
datasource country_region (country, region) grain (country) address country_region;
datasource visits (visit, city) grain (visit) address visits;
datasource days (day, day_name) grain (day) address days;
"""

FUNCTION = """
create macro forecast_fn(lat, lon) as table
select (range + n)::int as day, lat * 10 + range + n as temp
from range(3), (select note(lat, lon) as n);
"""

City = tuple[str | None, float, float, int]
Pair = tuple[str | None, str | None]


@dataclass(frozen=True)
class Tables:
    cities: tuple[City, ...]
    city_country: tuple[Pair, ...]
    country_region: tuple[Pair, ...]
    visits: tuple[tuple[int, str | None], ...]
    days: tuple[tuple[int, str], ...] = ((0, "mon"), (1, "tue"))


# `a` and `a2` share coordinates; `d` has no country; `z` has no region.
BASE = Tables(
    cities=(
        ("a", 1.0, 1.0, 10),
        ("a2", 1.0, 1.0, 20),
        ("b", 2.0, 2.0, 30),
        ("c", 3.0, 3.0, 40),
        ("d", 4.0, 4.0, 50),
    ),
    city_country=(("a", "x"), ("a2", "y"), ("b", "y"), ("c", "z")),
    country_region=(("x", "r1"), ("y", "r2")),
    visits=((1, "a"), (2, "a"), (3, "c")),
)
ALL = {1.0, 2.0, 3.0, 4.0}


def _literal(value: Any) -> str:
    if value is None:
        return "null"
    return f"'{value}'" if isinstance(value, str) else str(value)


def _create(name: str, columns: str, rows: tuple[tuple, ...], types: str) -> str:
    if not rows:
        return f"create table {name} ({types});"
    values = ", ".join(f"({', '.join(_literal(v) for v in row)})" for row in rows)
    return f"create table {name} as select * from (values {values}) t({columns});"


def build(
    tables: Tables = BASE, lateral: bool = True, partial: bool = False
) -> tuple[Executor, list[tuple[float, float]]]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    calls: list[tuple[float, float]] = []

    def note(lat: float, lon: float) -> int:
        calls.append((lat, lon))
        return 0

    executor.connection.connection.driver_connection.create_function(
        "note", note, side_effects=True
    )
    executor.execute_raw_sql(
        FUNCTION
        + _create(
            "cities",
            "city, lat, lon, population",
            tables.cities,
            "city varchar, lat double, lon double, population int",
        )
        + _create(
            "city_country",
            "city, country",
            tables.city_country,
            "city varchar, country varchar",
        )
        + _create(
            "country_region",
            "country, region",
            tables.country_region,
            "country varchar, region varchar",
        )
        + _create("visits", "visit, city", tables.visits, "visit int, city varchar")
        + _create("days", "day, day_name", tables.days, "day int, day_name varchar")
    )
    executor.parse_text(MODEL.format(city_binding="~city" if partial else "city"))
    executor.generator.LATERAL_TABLE_FUNCTIONS = lateral
    return executor, calls


def run(
    query: str, tables: Tables = BASE, lateral: bool = True, partial: bool = False
) -> tuple[list[tuple], list[float]]:
    """The query's rows, and the latitude of every call made for them."""
    executor, calls = build(tables, lateral, partial)
    rows = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    return sorted(rows, key=repr), sorted(lat for lat, _ in calls)


def _every_value(find: Callable[..., InputProvider | None]) -> Callable:
    def unnarrowed(*args: Any) -> InputProvider | None:
        provider = find(*args)
        if provider is None:
            return None
        return replace(provider, condition=None, restrictions=())

    return unnarrowed


@pytest.fixture
def call_every_value(monkeypatch):
    def apply() -> None:
        monkeypatch.setattr(
            address_inputs,
            "_find_provider",
            _every_value(address_inputs._find_provider),
        )

    return apply


def check(
    query: str,
    expected: set[float],
    lateral: bool,
    call_every_value: Callable[[], None],
    tables: Tables = BASE,
    partial: bool = False,
) -> None:
    rows, calls = run(query, tables, lateral, partial)
    assert calls == sorted(expected)
    call_every_value()
    reference, every = run(query, tables, lateral, partial)
    assert rows == reference
    assert set(calls) <= set(every)


# (query, latitudes the function must be called for)
NARROWED: dict[str, tuple[str, set[float]]] = {
    "no_filter": ("select city, max(temp) -> hi;", ALL),
    "provider_key": ("where city = 'a' select city, max(temp) -> hi;", {1.0}),
    "provider_property": (
        "where population > 25 select city, max(temp) -> hi;",
        {2.0, 3.0, 4.0},
    ),
    "provider_input": (
        "where latitude > 2.5 select city, max(temp) -> hi;",
        {3.0, 4.0},
    ),
    "one_join_out": ("where country = 'x' select country, max(temp) -> hi;", {1.0}),
    "one_join_out_row_level": ("where country = 'z' select city, day, temp;", {3.0}),
    "shared_coordinates_called_once": (
        "where country = 'y' select city, max(temp) -> hi;",
        {1.0, 2.0},
    ),
    "two_joins_out": ("where region = 'r2' select city, max(temp) -> hi;", {1.0, 2.0}),
    "filters_at_every_hop": (
        "where region = 'r2' and country = 'y' and population > 25 select city, max(temp) -> hi;",
        {2.0},
    ),
    "filter_on_a_branch_beside": (
        "where country = 'x' select visit, max(temp) -> hi;",
        {1.0},
    ),
    "in_list": (
        "where country in ('x', 'z') select city, max(temp) -> hi;",
        {1.0, 3.0},
    ),
    "not_equal": ("where country != 'x' select city, max(temp) -> hi;", ALL - {4.0}),
    "between": (
        "where country between 'x' and 'y' select city, max(temp) -> hi;",
        {1.0, 2.0},
    ),
    "or_within_one_source": (
        "where country = 'x' or country = 'z' select city, max(temp) -> hi;",
        {1.0, 3.0},
    ),
    "parenthesized": (
        "where (country = 'x' and (population > 5)) select city, max(temp) -> hi;",
        {1.0},
    ),
    "expression_over_one_source": (
        "where upper(country) = 'X' select city, max(temp) -> hi;",
        {1.0},
    ),
    "nothing_passes": ("where region = 'nope' select city, max(temp) -> hi;", set()),
    "pin_beside_a_far_filter": (
        "where country = 'x' and latitude = 1.0 select city, max(temp) -> hi;",
        {1.0},
    ),
    "having_keeps_the_where": (
        "where country = 'x' select city, max(temp) -> hi having hi > 0;",
        {1.0},
    ),
    # an INNER join alone: a city with no partner returns no row
    "bare_inner_join": ("select country, max(temp) -> hi;", ALL - {4.0}),
    "bare_inner_join_to_a_fact": ("select visit, max(temp) -> hi;", {1.0, 3.0}),
    "bare_joins_chain": ("select region, max(temp) -> hi;", {1.0, 2.0}),
}

# What the function returns cannot choose its own calls, and a row a filter
# rejects alone may still be kept by the rest of its condition.
NOT_NARROWED: dict[str, tuple[str, set[float]]] = {
    "output_filter": ("where temp > 21 select city, day, temp;", ALL),
    "output_filter_beside_a_far_filter": (
        "where temp > 11 and country in ('x', 'z') select city, day, temp;",
        {1.0, 3.0},
    ),
    "or_with_an_output": (
        "where country = 'x' or temp > 31 select city, day, temp;",
        ALL - {4.0},
    ),
    "source_joined_on_an_output": (
        "where day_name = 'mon' select city, day_name, temp;",
        ALL,
    ),
    "aggregate_filter": ("select city, max(temp) -> hi having hi > 30;", ALL),
}

# The partial (`~city`) binding joins `city_country` LEFT: a city with no
# partner keeps its row, so the join and filters over it narrow nothing.
OUTER: dict[str, tuple[str, set[float]]] = {
    "left_join": ("select city, country, max(temp) -> hi;", ALL),
    "null_partner_filter": (
        "where country is null select city, country, max(temp) -> hi;",
        ALL,
    ),
    "filter_over_the_padded_column": (
        "where coalesce(country, 'q') = 'q' select city, max(temp) -> hi;",
        ALL,
    ),
    "filter_that_rejects_the_padding": (
        "where country = 'x' select city, country, temp;",
        {1.0},
    ),
}

# Correct rows, but more calls than the query needs: strict, so a fix flips it.
GAPS: dict[str, tuple[str, set[float]]] = {
    # the filtered source is joined after the aggregate, in a later CTE
    "filter_joined_after_the_aggregate": (
        "where country = 'x' select city, country, count(day) -> days;",
        {1.0},
    ),
    # one conjunct reading two sources fits no single IN (SELECT ...)
    "or_across_two_sources": (
        "where country = 'x' or city = 'c' select city, day, temp;",
        {1.0, 3.0},
    ),
}

LATERAL = pytest.mark.parametrize("lateral", [True, False], ids=["lateral", "ahead"])


@LATERAL
@pytest.mark.parametrize("case", NARROWED)
def test_filters_and_joins_beyond_the_provider_narrow_the_calls(
    case: str, lateral: bool, call_every_value
):
    check(*NARROWED[case], lateral, call_every_value)


@LATERAL
@pytest.mark.parametrize("case", NOT_NARROWED)
def test_what_reads_the_function_narrows_nothing(
    case: str, lateral: bool, call_every_value
):
    check(*NOT_NARROWED[case], lateral, call_every_value)


@LATERAL
@pytest.mark.parametrize("case", OUTER)
def test_an_outer_join_narrows_nothing(case: str, lateral: bool, call_every_value):
    check(*OUTER[case], lateral, call_every_value, partial=True)


@LATERAL
@pytest.mark.parametrize("case", GAPS)
@pytest.mark.xfail(strict=True, reason="called for more values than needed")
def test_known_gaps(case: str, lateral: bool, call_every_value):
    check(*GAPS[case], lateral, call_every_value)


@LATERAL
@pytest.mark.parametrize("case", [*NARROWED, *NOT_NARROWED, *GAPS])
def test_no_value_is_called_twice(case: str, lateral: bool):
    query, _ = {**NARROWED, **NOT_NARROWED, **GAPS}[case]
    _, calls = run(query, lateral=lateral)
    assert len(calls) == len(set(calls))


@LATERAL
def test_past_the_cap_only_filtered_branches_narrow(
    lateral: bool, monkeypatch, call_every_value
):
    monkeypatch.setattr(address_inputs, "MAX_INPUT_SOURCES", 0)
    assert run(NARROWED["two_joins_out"][0], lateral=lateral)[1] == [1.0, 2.0]
    assert run(NARROWED["filter_on_a_branch_beside"][0], lateral=lateral)[1] == [1.0]
    check(*NARROWED["bare_inner_join_to_a_fact"][:1], ALL, lateral, call_every_value)


def test_the_input_query_reads_each_source_once():
    executor, _ = build()
    sql = executor.generate_sql("where region = 'r2' select city, max(temp) -> hi;")[-1]
    inputs = sql.split("LATERAL")[0]
    assert [inputs.count(f'"{t}"\n') for t in ("city_country", "country_region")] == [
        1,
        1,
    ]
    assert '"country_region"."region" = \'r2\'' in inputs


def test_the_plan_trace_names_the_narrowing_sources():
    import json

    from trilogy.core.processing import plan_trace

    executor, _ = build()
    with plan_trace.recording("q") as trace:
        executor.generate_sql("where region = 'r2' select city, max(temp) -> hi;")
    assert (
        "[in city_country on local.city [in country_region on local.country where"
        in json.dumps(trace.to_dict())
    )


# -- formal/Trilogy/Inputs.lean, on random tables ---------------------------

FILTERS: dict[str, Callable[[dict[str, Any]], bool]] = {
    "population > 25": lambda r: r["population"] > 25,
    "city != 'a'": lambda r: r["city"] is not None and r["city"] != "a",
    "country = 'x'": lambda r: r["country"] == "x",
    "country in ('y', 'z')": lambda r: r["country"] in ("y", "z"),
    "region = 'r1'": lambda r: r["region"] == "r1",
    "region != 'r1'": lambda r: r["region"] is not None and r["region"] != "r1",
}
# the columns each filter reads decide the joins the query makes
READS = {"population": 0, "city": 0, "country": 1, "region": 2}
SEEDS = range(6)


def random_tables(seed: int) -> Tables:
    rnd = random.Random(seed)
    names = ["a", "b", "c", "d", "e", "f"]
    countries = ["x", "y", "z", None]
    cities = tuple(
        (name, float(rnd.randint(1, 4)), 1.0, rnd.randint(1, 50))
        for name in rnd.sample(names, rnd.randint(2, 6))
    )
    return Tables(
        cities=cities,
        city_country=tuple(
            (name, rnd.choice(countries))
            for name in rnd.sample([*names, None], rnd.randint(1, 6))
        ),
        country_region=tuple(
            (country, rnd.choice(["r1", "r2", None]))
            for country in rnd.sample(["x", "y", "z"], rnd.randint(0, 3))
        ),
        visits=(),
    )


def narrowed(tables: Tables, filters: list[str], depth: int) -> set[float]:
    """`Inputs.narrowed`: the inputs of the provider rows with a partner in
    every joined source, on which every filter holds."""
    kept: set[float] = set()
    for city, lat, _, population in tables.cities:
        for joined_city, country in tables.city_country if depth else [(city, None)]:
            if depth and (joined_city is None or joined_city != city):
                continue
            regions = [
                r for c, r in tables.country_region if c is not None and c == country
            ]
            for region in regions if depth > 1 else [None]:
                row = {
                    "city": city,
                    "population": population,
                    "country": country,
                    "region": region,
                }
                if all(FILTERS[f](row) for f in filters):
                    kept.add(lat)
    return kept


@LATERAL
@pytest.mark.parametrize("seed", SEEDS)
@pytest.mark.parametrize("first", FILTERS)
@pytest.mark.parametrize("second", ["", "region != 'r1'", "population > 25"])
def test_calls_are_the_narrowed_set(
    seed: int, first: str, second: str, lateral: bool, call_every_value
):
    filters = [f for f in dict.fromkeys([first, second]) if f]
    depth = max(READS[name] for f in filters for name in READS if name in f)
    tables = random_tables(seed)
    query = f"where {' and '.join(filters)} select city, max(temp) -> hi;"
    check(query, narrowed(tables, filters, depth), lateral, call_every_value, tables)


# -- which joins are mirrored ------------------------------------------------


def consuming_cte(query: str) -> tuple[CTE, CTE]:
    """The CTE reading the function, and the one that joins it."""
    executor, _ = build()
    [processed] = executor.parse_text(query)
    ctes = [c for c in processed.ctes if isinstance(c, CTE)]
    [called] = [c for c in ctes if c.input_provider is not None]
    [parent] = [c for c in ctes if any(p.name == called.name for p in c.parent_ctes)]
    return called, parent


def joins_of(parent: CTE) -> list[Join]:
    return [j for j in parent.joins if isinstance(j, Join)]


def test_every_inner_join_past_the_function_is_an_edge_both_ways():
    called, parent = consuming_cte("where region = 'r2' select city, max(temp) -> hi;")
    edges = address_inputs._inner_edges(parent, called.name)
    assert called.name not in edges
    assert sorted(len(v) for v in edges.values()) == [1, 1, 2]


def test_a_join_keyed_off_two_sources_is_no_edge():
    called, parent = consuming_cte("where region = 'r2' select city, max(temp) -> hi;")
    _, to_country, to_region = joins_of(parent)
    to_region.pairs = [*to_region.pairs, replace(to_country.pairs[0])]
    edges = address_inputs._inner_edges(parent, called.name)
    assert sorted(len(v) for v in edges.values()) == [1, 1]


def test_a_join_on_a_column_its_source_does_not_hold_is_no_edge():
    called, parent = consuming_cte("where region = 'r2' select city, max(temp) -> hi;")
    _, to_country, to_region = joins_of(parent)
    [pair] = to_region.pairs
    to_region.pairs = [replace(pair, right=to_country.pairs[0].right)]
    edges = address_inputs._inner_edges(parent, called.name)
    assert sorted(len(v) for v in edges.values()) == [1, 1]


def test_a_cte_over_joined_sources_is_no_plain_source():
    _, parent = consuming_cte("where region = 'r2' select city, max(temp) -> hi;")
    assert address_inputs._plain_source(parent) is None


def test_a_source_with_inputs_of_its_own_supplies_none():
    executor, _ = build()
    executor.execute_raw_sql(
        "create macro humidity_fn(lat, lon) as table select 0 as day, lat as humidity;"
    )
    executor.parse_text("""
property <latitude, longitude, day>.humidity float;
datasource humidity (latitude, longitude, day, humidity)
grain (latitude, longitude, day)
address humidity_fn(latitude, longitude);
""")
    with pytest.raises(MissingSourceArgumentException, match="`latitude`"):
        executor.generate_sql("select day, temp, humidity;")


def test_a_join_pairing_one_key_twice_is_no_edge():
    called, parent = consuming_cte("where region = 'r2' select city, max(temp) -> hi;")
    *_, to_region = joins_of(parent)
    to_region.pairs = [*to_region.pairs, replace(to_region.pairs[0])]
    edges = address_inputs._inner_edges(parent, called.name)
    assert sorted(len(v) for v in edges.values()) == [1, 1]
