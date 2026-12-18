import json
from dataclasses import fields

import pytest

from trilogy import Dialects, Environment, Executor
from trilogy.constants import CONFIG, ParserBackend
from trilogy.core.address_inputs import MissingSourceArgumentException
from trilogy.core.models.datasource.address import AddressArgument
from trilogy.core.models.execute.cte import CTE
from trilogy.parsing.v2.model import HydrationError
from trilogy.utility import field_values

MODEL = """
key latitude float;
key longitude float;
key day int;
property <latitude, longitude, day>.temp float;

datasource forecast (latitude, longitude, day, temp)
grain (latitude, longitude, day)
address forecast_fn(latitude, longitude, unit := 'c');

key city string;
datasource cities (city, lat: latitude, lon: longitude)
grain (city)
address cities;
"""

SETUP = """
create macro forecast_fn(lat, lon, unit := 'f') as table
select range::int as day,
    lat * 10 + range + (case when unit = 'c' then 0 else 1000 end) as temp
from range(3);
create table cities as
select * from (values ('a', 1.5, 2.5), ('b', 3.0, 4.0)) t(city, lat, lon);
"""


@pytest.fixture
def executor() -> Executor:
    ex = Dialects.DUCK_DB.default_executor(environment=Environment())
    ex.execute_raw_sql(SETUP)
    ex.parse_text(MODEL)
    return ex


def rows(executor: Executor, query: str) -> list[tuple]:
    return [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]


@pytest.mark.parametrize("backend", [ParserBackend.LARK, ParserBackend.PEST])
def test_parses_bound_and_fixed_arguments(monkeypatch, backend: ParserBackend):
    monkeypatch.setattr(CONFIG, "parser_backend", backend)
    env = Environment()
    env.parse("""
key lat float;
key note string;
datasource f (lat, note)
grain (lat)
address db.main.fn(lat, 'x', -1.5, true, tz := 'auto',);
""")
    assert env.datasources["f"].address.arguments == [
        AddressArgument(value="lat", bound=True),
        AddressArgument(value="x"),
        AddressArgument(value=-1.5),
        AddressArgument(value=True),
        AddressArgument(value="auto", name="tz"),
    ]


@pytest.mark.parametrize("backend", [ParserBackend.LARK, ParserBackend.PEST])
def test_arguments_survive_a_render_round_trip(monkeypatch, backend: ParserBackend):
    from trilogy.parsing.render import Renderer

    monkeypatch.setattr(CONFIG, "parser_backend", backend)
    header = "key lat float;\nkey note string;\n"
    env = Environment()
    env.parse(
        header + "datasource f (lat, note) grain (lat)"
        " address db.main.fn(lat, 'x', -1.5, true, tz := 'auto');"
    )
    original = env.datasources["f"].address
    rendered = Renderer().to_string(env.datasources["f"])
    assert rendered.endswith("fn(lat, 'x', -1.5, true, tz := 'auto');")

    reparsed = Environment()
    reparsed.parse(header + rendered)
    address = reparsed.datasources["f"].address
    assert (address.location, address.quoted) == (original.location, original.quoted)
    assert address.arguments == original.arguments


@pytest.mark.parametrize("backend", [ParserBackend.LARK, ParserBackend.PEST])
def test_bound_name_must_be_a_column(monkeypatch, backend: ParserBackend):
    monkeypatch.setattr(CONFIG, "parser_backend", backend)
    with pytest.raises(
        HydrationError, match="`lat` is neither one of its columns nor a constant"
    ):
        Environment().parse(
            "key latitude float; datasource g (latitude) grain (latitude)"
            " address fn(lat);"
        )


def test_pins_render_as_arguments(executor: Executor):
    query = (
        "where latitude = 1.5 and longitude = 2.5 select day, temp order by day asc;"
    )
    sql = executor.generate_sql(query)[-1]
    assert "\"forecast_fn\"(1.5, 2.5, unit := 'c')" in sql
    assert rows(executor, query) == [(0, 15), (1, 16), (2, 17)]


def test_pins_either_side_and_nested(executor: Executor):
    assert rows(
        executor,
        "where 1.5 = latitude and (longitude = 2.5 and temp > 15)"
        " select day, temp order by day asc;",
    ) == [(1, 16), (2, 17)]


def test_bound_column_is_projected(executor: Executor):
    assert rows(
        executor,
        "where latitude = 1.5 and longitude = 2.5 select latitude, max(temp) as hi;",
    ) == [(1.5, 17)]


def test_joins_on_bound_columns(executor: Executor):
    assert rows(
        executor,
        "where latitude = 1.5 and longitude = 2.5"
        " select city, day, temp order by day asc;",
    ) == [("a", 0, 15), ("a", 1, 16), ("a", 2, 17)]


@pytest.mark.parametrize(
    "where",
    [
        "latitude = 1.5",
        "(longitude = 1.5 or longitude = 3.0) and latitude = 1.5",
        "longitude > 1.0 and latitude = 1.5",
    ],
)
def test_missing_pin(executor: Executor, where: str):
    with pytest.raises(
        MissingSourceArgumentException,
        match=r"needs `longitude` as an argument\. Add a `where longitude = <value>`",
    ):
        executor.generate_sql(f"where {where} select day, temp;")


def test_conflicting_pins(executor: Executor):
    with pytest.raises(MissingSourceArgumentException, match=r"to 2 values"):
        executor.generate_sql(
            "where latitude = 1.5 and latitude = 3.0 and longitude = 2.5"
            " select day, temp;"
        )


def test_render_source_without_query_names_argument(executor: Executor):
    datasource = executor.environment.datasources["forecast"]
    with pytest.raises(MissingSourceArgumentException, match="`latitude`"):
        executor.generator.render_source(datasource.address)


def test_no_where_names_first_argument(executor: Executor):
    with pytest.raises(MissingSourceArgumentException, match="`latitude`"):
        executor.generate_sql("select day, temp;")


def test_literal_only_arguments_render_bare_call(executor: Executor):
    executor.execute_raw_sql(
        "create macro days_fn(n) as table select range::int as day from range(n);"
    )
    executor.parse_text("datasource days (day) grain (day) address days_fn(2);")
    assert rows(executor, "select day order by day asc;") == [(0,), (1,)]


def test_namespaced_concept_in_message(executor: Executor):
    executor.environment.parse(MODEL, namespace="w")
    with pytest.raises(
        MissingSourceArgumentException, match="Add a `where w.longitude = <value>`"
    ):
        executor.generate_sql("where w.latitude = 1.5 select w.day;")


def test_plain_cte_reads_its_base_datasource(executor: Executor, monkeypatch):
    seen: list[CTE] = []
    original = executor.generator.render_address

    def spy(address, cte=None):
        seen.append(cte)
        return original(address, cte)

    monkeypatch.setattr(executor.generator, "render_address", spy)
    executor.generate_sql("where latitude = 1.5 and longitude = 2.5 select day;")
    [cte] = seen
    init = {f.name for f in fields(CTE) if f.init}
    plain = CTE(**{f.name: v for f, v in field_values(cte) if f.name in init})
    assert '"forecast_fn"(1.5, 2.5' in original(cte.source_address, plain)


CONSTANT_MODEL = """
param unit string default 'c';
const here <- 1.5;
key latitude float;
key longitude float;
key day int;
property <latitude, longitude, day>.temp float;

datasource forecast (latitude, longitude, day, temp)
grain (latitude, longitude, day)
address forecast_fn(latitude, longitude, unit := unit);
"""


def constant_executor(**parameters) -> Executor:
    ex = Dialects.DUCK_DB.default_executor(environment=Environment())
    ex.environment.set_parameters(**parameters)
    ex.execute_raw_sql(SETUP)
    ex.parse_text(CONSTANT_MODEL)
    return ex


@pytest.mark.parametrize("backend", [ParserBackend.LARK, ParserBackend.PEST])
def test_parameter_argument_passes_its_value(monkeypatch, backend: ParserBackend):
    monkeypatch.setattr(CONFIG, "parser_backend", backend)
    query = (
        "where latitude = 1.5 and longitude = 2.5 select day, temp order by day asc;"
    )
    celsius = constant_executor()
    assert "unit := 'c'" in celsius.generate_sql(query)[-1]
    assert rows(celsius, query) == [(0, 15), (1, 16), (2, 17)]
    assert rows(constant_executor(unit="f"), query) == [(0, 1015), (1, 1016), (2, 1017)]


@pytest.mark.parametrize(
    "where", ["latitude = here", "here = latitude", "latitude = here and here = 1.5"]
)
def test_constant_pins_a_bound_column(where: str):
    assert rows(
        constant_executor(),
        f"where {where} and longitude = 2.5 select day, temp order by day asc;",
    ) == [(0, 15), (1, 16), (2, 17)]


@pytest.mark.parametrize("backend", [ParserBackend.LARK, ParserBackend.PEST])
def test_constant_argument_renders_by_name(monkeypatch, backend: ParserBackend):
    from trilogy.parsing.render import Renderer

    monkeypatch.setattr(CONFIG, "parser_backend", backend)
    env = constant_executor().environment
    rendered = Renderer().to_string(env.datasources["forecast"])
    assert rendered.endswith("forecast_fn(latitude, longitude, unit := unit);")
    reparsed = Environment()
    reparsed.parse(CONSTANT_MODEL.split("datasource")[0] + rendered)
    assert (
        reparsed.datasources["forecast"].address.arguments
        == env.datasources["forecast"].address.arguments
    )


@pytest.mark.parametrize(
    "model, match",
    [
        (
            (
                "const latitude <- 1.5; key day int;"
                " datasource g (latitude, day) grain (day) address fn(latitude);"
            ),
            "both one of its columns and a constant",
        ),
        (
            (
                "const many <- [1, 2]; key day int;"
                " datasource g (day) grain (day) address fn(many);"
            ),
            r"its value \[1, 2\] is not a single string",
        ),
        (
            (
                "key other int; key day int;"
                " datasource g (day) grain (day) address fn(other);"
            ),
            "`other` is neither one of its columns nor a constant",
        ),
    ],
)
def test_invalid_bare_name_arguments(model: str, match: str):
    with pytest.raises(HydrationError, match=match):
        Environment().parse(model)


def test_a_joined_source_supplies_unpinned_inputs(executor: Executor):
    query = "select city, day, temp order by city asc, day asc;"
    assert "LATERAL" in executor.generate_sql(query)[-1]
    assert rows(executor, query) == [
        ("a", 0, 15),
        ("a", 1, 16),
        ("a", 2, 17),
        ("b", 0, 30),
        ("b", 1, 31),
        ("b", 2, 32),
    ]


def test_a_filter_on_the_supplying_source_limits_the_calls(executor: Executor):
    query = "where city = 'a' select city, max(temp) -> hi;"
    inputs = executor.generate_sql(query)[-1].split("LATERAL")[0]
    assert '"cities"."city" = \'a\'' in inputs
    assert rows(executor, query) == [("a", 17)]


def test_a_pin_and_a_joined_source_fill_inputs_together(executor: Executor):
    assert rows(
        executor,
        "where city = 'a' and latitude = 1.5 select day, temp order by day asc;",
    ) == [(0, 15), (1, 16), (2, 17)]


def test_without_lateral_each_supplied_value_is_its_own_call(
    executor: Executor, monkeypatch
):
    monkeypatch.setattr(executor.generator, "LATERAL_TABLE_FUNCTIONS", False)
    query = "select city, max(temp) -> hi order by city asc;"
    assert rows(executor, query) == [("a", 17), ("b", 32)]


def test_validation_skips_reading_a_source_with_inputs(executor: Executor):
    from trilogy.execution.validation.environment import validate_environment

    executor.parse_text(
        "datasource more_cities (city, lat: latitude, lon: longitude)"
        " grain (city) address cities;"
    )
    results = validate_environment(executor.environment, exec=executor)
    assert not [r.result for r in results if r.result]
    assert [r.ran for r in results if r.expected == "datatype_match"].count(False) == 1


def test_a_provider_found_beyond_the_first_join(executor: Executor):
    executor.execute_raw_sql(
        "create table city_country as"
        " select * from (values ('a', 'x'), ('b', 'y')) t(city, country);"
    )
    executor.parse_text(
        "key country string;"
        " datasource city_country (city, country) grain (city) address city_country;"
    )
    query = "where country = 'x' select country, max(temp) -> hi;"
    inputs = executor.generate_sql(query)[-1].split("LATERAL")[0]
    assert '"city_country"."country" = \'x\'' in inputs
    assert rows(executor, query) == [("x", 17)]


def test_a_source_joined_on_only_some_inputs_supplies_none(executor: Executor):
    executor.parse_text(
        "key spot string;"
        " datasource spots (spot, lat: latitude) grain (spot) address cities;"
    )
    with pytest.raises(MissingSourceArgumentException, match="`latitude`"):
        executor.execute_text("select spot, day, temp;")


def test_the_plan_trace_names_the_input_provider(executor: Executor):
    from trilogy.core.processing import plan_trace

    with plan_trace.recording("q") as trace:
        executor.generate_sql("where city = 'a' select city, temp;")
    assert "cities: latitude = local.latitude, longitude = local.longitude" in (
        json.dumps(trace.to_dict())
    )


def test_the_provider_is_prepared_before_its_values_are_read(
    executor: Executor, monkeypatch
):
    prepared: list[str] = []
    monkeypatch.setattr(executor.generator, "LATERAL_TABLE_FUNCTIONS", False)
    monkeypatch.setattr(executor.generator, "REQUIRES_SOURCE_PREPARATION", True)
    monkeypatch.setattr(
        executor.generator,
        "prepare_sources",
        lambda addresses, _: prepared.extend(a.location for a in addresses),
    )
    rows(executor, "select city, max(temp) -> hi;")
    assert prepared[0] == "cities"
