import json
import shlex
from pathlib import Path

import pytest

from trilogy import Dialects, Environment, Executor
from trilogy.constants import CONFIG, ParserBackend
from trilogy.core.enums import ValidationScope
from trilogy.dialect import duckdb_uv
from trilogy.dialect.duckdb import (
    get_python_datasource_setup_sql,
    python_datasource_failure,
)
from trilogy.dialect.duckdb_uv import is_retryable_uv_error, run_with_retry
from trilogy.dialect.python_source import PythonDatasourceError
from trilogy.execution import DuckDBConfig
from trilogy.execution.validation.environment import validate_environment


class FakeRetryableUvRun:
    def __init__(self) -> None:
        self.attempts = 0

    def __call__(
        self, script: str, args: str, output_path: Path, error_path: Path
    ) -> int:
        self.attempts += 1
        if self.attempts == 1:
            error_path.write_text("failed to acquire file lock", encoding="utf-8")
            return 1
        output_path.write_text("ok", encoding="utf-8")
        return 0


def test_arrow_source():
    script = """
key fib_index int;
property fib_index.value int;

datasource fib_numbers(
    index:fib_index,
    fibonacci: value
)
grain (fib_index)
file `./fib.py`;


select
    sum(value) as total_fib;
"""

    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=Path(__file__).parent),
        conf=DuckDBConfig(enable_python_datasources=True),
    )

    results = executor.execute_text(script)

    assert results[-1].fetchone()[0] > 100


PYTHON_SOURCE_MODEL = """
key fib_index int;
property fib_index.value int;

datasource fib_numbers(
    index:fib_index,
    fibonacci: value
)
grain (fib_index)
file `./fib.py`;
"""


class RecordingPrepare:
    """Stands in for dialect.prepare_sources, recording script basenames."""

    def __init__(self) -> None:
        self.seen: list[str] = []

    def __call__(self, addresses, run_sql) -> None:
        self.seen.extend(Path(a.location).name for a in addresses)


def python_source_executor() -> Executor:
    return Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=Path(__file__).parent),
        conf=DuckDBConfig(enable_python_datasources=True),
    )


def prepared_sources(executor: Executor, script: str) -> list[str]:
    """Script basenames the dialect was offered while running `script`."""
    spy = RecordingPrepare()
    executor.generator.prepare_sources = spy  # type: ignore[method-assign]
    executor.execute_text(PYTHON_SOURCE_MODEL + script)
    return spy.seen


def test_lazy_dialects_skip_source_preparation_entirely():
    executor = python_source_executor()
    assert prepared_sources(executor, "select sum(value) as total_fib;") == []


@pytest.mark.parametrize(
    "statement",
    [
        "select sum(value) as total_fib;",
        "persist fib_out into fib_summary from select fib_index, value;",
        "copy into csv 'source_prep.csv' from select fib_index, value;",
        "chart layer bar (x_axis <- fib_index, y_axis <- value);",
    ],
)
def test_every_execution_path_offers_python_sources_to_the_dialect(
    statement: str, tmp_path: Path
):
    """Dialects that must materialize a script (e.g. BigQuery) get first refusal.

    Regression: chart layers and copy targets compiled their SQL directly off
    the generator, so a script source was never staged for them.
    """
    executor = python_source_executor()
    executor.generator.REQUIRES_SOURCE_PREPARATION = True

    statement = statement.replace(
        "'source_prep.csv'", f"'{(tmp_path / 'source_prep.csv').as_posix()}'"
    )
    assert prepared_sources(executor, statement) == ["fib.py"]


def test_rendering_sql_does_not_prepare_sources():
    """generate_sql must stay side-effect free — no script runs, nothing staged."""
    executor = python_source_executor()
    executor.generator.REQUIRES_SOURCE_PREPARATION = True
    spy = RecordingPrepare()
    executor.generator.prepare_sources = spy  # type: ignore[method-assign]

    executor.parse_text(PYTHON_SOURCE_MODEL)
    executor.generate_sql("select sum(value) as total_fib;")

    assert spy.seen == []


RECURSIVE_SOURCE_MODEL = """
key fib_index int;
property fib_index.parent int?;
property fib_index.value int;
auto root <- recurse_edge(fib_index, parent);

datasource fib_numbers(
    index:fib_index,
    parent: parent,
    fibonacci: value
)
grain (fib_index)
file `./fib.py`;
"""


def materialized_ctes(sql: str) -> int:
    return sql.count(" as MATERIALIZED (")


def test_script_read_by_a_recursive_cte_runs_once():
    """Inlined, the recursive step reruns the script every iteration."""
    executor = python_source_executor()
    executor.parse_text(RECURSIVE_SOURCE_MODEL)
    sql = executor.generate_sql("select root, sum(value) -> total;")[-1]
    assert "WITH RECURSIVE" in sql
    assert materialized_ctes(sql) == 1


def test_script_read_once_stays_inlined():
    executor = python_source_executor()
    executor.parse_text(RECURSIVE_SOURCE_MODEL)
    sql = executor.generate_sql("select fib_index, value;")[-1]
    assert materialized_ctes(sql) == 0


MULTI_SOURCE_MODEL = """
key region_id int;
property region_id.region string;
key store_id int;

datasource regions (region_id: region_id, region: region)
grain (region_id)
file `./multi_source.py#regions`;

datasource stores (store_id: store_id, region_id: region_id)
grain (store_id)
file `./multi_source.py#stores`;
"""


def test_a_source_fragment_selects_one_source_of_a_program():
    executor = python_source_executor()
    executor.parse_text(MULTI_SOURCE_MODEL)
    regions = executor.environment.datasources["regions"].address
    assert Path(regions.location).name == "multi_source.py"
    assert regions.source_name == "regions"

    sql = executor.generate_sql("select region_id, region;")[-1]
    assert "multi_source.py', args := '--source regions')" in sql


def test_a_source_fragment_round_trips_through_render():
    from trilogy.parsing.render import Renderer

    executor = python_source_executor()
    executor.parse_text(MULTI_SOURCE_MODEL)
    rendered = Renderer().to_string(executor.environment.datasources["stores"])
    assert "multi_source.py#stores`;" in rendered


def test_two_sources_of_one_program_are_distinct_assets():
    from trilogy.execution.state.declaration import declaration_key
    from trilogy.execution.state.snapshot import address_type_of, stable_asset_key

    executor = python_source_executor()
    executor.parse_text(MULTI_SOURCE_MODEL)
    datasources = list(executor.environment.datasources.values())
    root = Path(executor.environment.working_path)

    assert {
        stable_asset_key(ds.safe_address, address_type_of(ds), root)
        for ds in datasources
    } == {"script::multi_source.py#regions", "script::multi_source.py#stores"}
    assert len({declaration_key(ds) for ds in datasources}) == 2


def test_a_source_fragment_follows_an_exe():
    executor = python_source_executor()
    executor.parse_text(
        "key id int;\ndatasource d (id: id) grain (id) file `./bin/catalog.exe#states`;"
    )
    address = executor.environment.datasources["d"].address
    assert Path(address.location).name == "catalog.exe"
    assert address.source_name == "states"


def test_a_source_fragment_on_a_data_file_is_rejected():
    from trilogy.parsing.v2.model import HydrationError

    executor = python_source_executor()
    with pytest.raises(HydrationError, match="names a source of a program"):
        executor.parse_text(
            "key id int;\ndatasource d (id: id) grain (id) file `./data.csv#x`;"
        )


SCRIPT_ARGS_MODEL = """
key city string;

datasource belfast (city: city)
grain (city)
file `./multi_source.py#regions`('USBEL', 3);

datasource boston (city: city)
grain (city)
file `./multi_source.py#regions`('USBOS', 3);
"""


def test_file_args_are_passed_first_and_keep_sources_distinct():
    from trilogy.core.models.datasource.address import AddressArgument
    from trilogy.execution.state.snapshot import address_type_of, stable_asset_key
    from trilogy.parsing.render import Renderer

    executor = python_source_executor()
    executor.parse_text(SCRIPT_ARGS_MODEL)
    belfast = executor.environment.datasources["belfast"]
    boston = executor.environment.datasources["boston"]
    assert belfast.address.arguments == [
        AddressArgument("USBEL"),
        AddressArgument(3),
    ]
    assert belfast.address.source_args == "USBEL 3 --source regions"

    sql = executor.generate_sql("select city;")[-1]
    assert "args := 'USBEL 3 --source regions')" in sql

    root = Path(executor.environment.working_path)
    assert {
        stable_asset_key(ds.safe_address, address_type_of(ds), root)
        for ds in (belfast, boston)
    } == {
        "script::multi_source.py#regions | USBEL 3",
        "script::multi_source.py#regions | USBOS 3",
    }
    assert "multi_source.py#regions`('USBOS', 3);" in Renderer().to_string(boston)


STATIC_ARGS_MODEL = """
key belfast_city string;
key boston_city string;

datasource belfast (city: belfast_city)
grain (belfast_city)
file `./static_args_source.py#cities`('USBEL');

datasource boston (city: boston_city)
grain (boston_city)
file `./static_args_source.py#cities`('USBOS');
"""


def test_each_datasource_receives_its_own_static_args():
    executor = python_source_executor()
    executor.parse_text(STATIC_ARGS_MODEL)
    rows = executor.execute_text(
        "select max(belfast_city) -> a, max(boston_city) -> b;"
    )[-1].fetchall()
    assert rows == [("USBEL", "USBOS")]


UNSAFE_ARGS = ("it's 50% & $HOME | x", "--looks-like-a-flag")

UNSAFE_STATIC_ARGS_MODEL = f"""
key belfast_city string;
key boston_city string;

datasource belfast (city: belfast_city)
grain (belfast_city)
file `./declared_args_source.py#cities`("{UNSAFE_ARGS[0]}");

datasource boston (city: boston_city)
grain (boston_city)
file `./declared_args_source.py#cities`('{UNSAFE_ARGS[1]}');
"""


def test_static_args_no_shell_passes_intact_reach_a_declared_script():
    executor = python_source_executor()
    executor.parse_text(UNSAFE_STATIC_ARGS_MODEL)
    rows = executor.execute_text(
        "select max(belfast_city) -> a, max(boston_city) -> b;"
    )[-1].fetchall()
    assert rows == [UNSAFE_ARGS]


UNSAFE_VALUES = ["", "a b", "it's", "x' & whoami & '", "a|b", "$HOME", "%PATH%", "-x"]


def _address(executor, script: str, value: str):
    executor.parse_text(
        "key id int;\ndatasource d (id: id) grain (id) "
        f"file `./{script}`({json.dumps(value)}, mode := 'full');"
    )
    return executor.environment.datasources["d"].address


@pytest.mark.parametrize("value", UNSAFE_VALUES)
def test_file_args_no_shell_passes_intact_travel_encoded(value: str):
    from trilogy.io.contract import SourceRequest, encode_request
    from trilogy.io.runner import parse_args

    address = _address(python_source_executor(), "declared_args_source.py", value)
    args = (value, "--mode", "full")
    token = encode_request(SourceRequest(args=args))
    assert address.static_arg_tokens == ("--request", token)
    assert parse_args(shlex.split(address.source_args)).request.args == args


@pytest.mark.parametrize("value", UNSAFE_VALUES)
def test_file_args_no_shell_passes_intact_need_a_declared_contract(value: str):
    from trilogy.io.errors import ContractError

    address = _address(python_source_executor(), "fib.py", value)
    with pytest.raises(ContractError, match="contract = 2"):
        _ = address.static_arg_tokens


def test_named_file_args_travel_plain_to_an_undeclared_script():
    address = _address(python_source_executor(), "fib.py", "USBEL")
    assert address.static_arg_tokens == ("USBEL", "--mode", "full")


def test_args_that_join_alike_are_still_distinct_assets():
    executor = python_source_executor()
    executor.parse_text(
        "key id int;\n"
        "datasource one (id: id) grain (id) file `./fib.py`('a b');\n"
        "datasource two (id: id) grain (id) file `./fib.py`('a', 'b');"
    )
    sources = executor.environment.datasources
    assert sources["one"].safe_address != sources["two"].safe_address


def test_negative_numbers_are_valid_file_args():
    executor = python_source_executor()
    executor.parse_text(
        "key id int;\ndatasource d (id: id) grain (id) file `./fib.py`(-1, -2.5);"
    )
    assert executor.environment.datasources["d"].address.static_args == ("-1", "-2.5")


def test_a_url_argument_leaves_the_asset_key_project_relative():
    from trilogy.execution.state.snapshot import address_type_of, stable_asset_key

    executor = python_source_executor()
    executor.parse_text(
        "key id int;\ndatasource d (id: id) grain (id) "
        "file `./fib.py`('https://example.com/x');"
    )
    ds = executor.environment.datasources["d"]
    root = Path(executor.environment.working_path)
    assert (
        stable_asset_key(ds.safe_address, address_type_of(ds), root)
        == "script::fib.py | https://example.com/x"
    )


@pytest.mark.parametrize("target", ["`./fib.py`", "`./fib.py`:`./out.parquet`"])
def test_file_args_survive_a_render_round_trip(target: str):
    from trilogy.parsing.render import Renderer

    header = "key id int;\n"
    args = "('a', 3, 1.5, mode := 'fast', dry := true)"
    executor = python_source_executor()
    executor.parse_text(
        f"{header}datasource d (id: id) grain (id) file {target}{args};"
    )
    original = executor.environment.datasources["d"].address
    rendered = Renderer().to_string(executor.environment.datasources["d"])
    assert rendered.endswith(f"{args};")

    reparsed = python_source_executor()
    reparsed.parse_text(header + rendered)
    address = reparsed.environment.datasources["d"].address
    assert address.arguments == original.arguments


@pytest.mark.parametrize("backend", [ParserBackend.LARK, ParserBackend.PEST])
def test_named_file_args_are_flags_after_positionals(monkeypatch, backend):
    monkeypatch.setattr(CONFIG, "parser_backend", backend)
    executor = python_source_executor()
    executor.parse_text(
        "key id int;\ndatasource d (id: id) grain (id) "
        "file `./fib.py#n`('USBEL', mode := 'fast', dry := true);"
    )
    address = executor.environment.datasources["d"].address
    assert address.source_args == "USBEL --mode fast --dry true --source n"


@pytest.mark.parametrize(
    "args, match",
    [
        ("(mode := 'x', 'a')", "cannot follow a named one"),
        ("(source := 'x')", "shadow the contract's own --source"),
        ("(nope)", "`nope` is neither one of its columns nor a constant"),
        ("(other)", "`other` is neither one of its columns nor a constant"),
        ("(many)", r"its value \[1, 2\] is not a single string"),
    ],
)
def test_invalid_file_args_are_rejected(args: str, match: str):
    from trilogy.parsing.v2.model import HydrationError

    executor = python_source_executor()
    with pytest.raises(HydrationError, match=match):
        executor.parse_text(
            "key id int;\nkey other int;\nconst many <- [1, 2];\n"
            f"datasource d (id: id) grain (id) file `./fib.py`{args};"
        )


def constant_args_executor(**parameters) -> Executor:
    executor = python_source_executor()
    executor.environment.set_parameters(**parameters)
    executor.parse_text(
        "param region string;\nparam start date default '2024-01-02';\n"
        "const tier <- 3;\nkey id int;\n"
        "datasource d (id: id) grain (id) "
        "file `./fib.py`(region, 'x', tier, start := start);"
    )
    return executor


def test_constant_and_parameter_file_args_pass_their_values():
    address = (
        constant_args_executor(region="USBEL").environment.datasources["d"].address
    )
    assert address.static_args == ("USBEL", "x", "3", "--start", "2024-01-02")


def test_parameter_file_args_name_the_asset_not_the_value():
    from trilogy.core.fingerprint import _address_token

    belfast = constant_args_executor(region="USBEL").environment.datasources["d"]
    boston = constant_args_executor(region="USBOS").environment.datasources["d"]
    assert belfast.address.static_args != boston.address.static_args
    assert belfast.safe_address == boston.safe_address
    assert belfast.safe_address.endswith(" | '{region}' x '{tier}' --start '{start}'")
    assert _address_token(belfast.address) == _address_token(boston.address)


READINGS_MODEL = """
key threshold int;
key reading int;
datasource readings (threshold, reading)
grain (threshold, reading)
file `./input_readings_source.py`(threshold);
"""


def test_a_conjunct_reading_an_input_keeps_the_limit_out_of_the_source():
    executor = python_source_executor()
    executor.parse_text(READINGS_MODEL)
    query = (
        "where threshold = 10 and threshold < reading"
        " select reading order by reading asc limit 1;"
    )
    assert "--limit" not in executor.generate_sql(query)[-1]
    assert executor.execute_text(query)[-1].fetchall() == [(20,)]


def test_the_pin_alone_still_pushes_the_limit():
    executor = python_source_executor()
    executor.parse_text(READINGS_MODEL)
    sql = executor.generate_sql(
        "where threshold = 10 select threshold, reading order by reading asc limit 1;"
    )[-1]
    assert "--order-by reading:asc --limit 1" in sql


def test_a_braced_literal_is_not_the_parameter_it_spells():
    from trilogy.core.fingerprint import _address_token

    by_name = constant_args_executor(region="USBEL").environment.datasources["d"]
    executor = python_source_executor()
    executor.parse_text(
        "key id int;\ndatasource d (id: id) grain (id) "
        "file `./fib.py`('{region}', 'x', '{tier}', start := '{start}');"
    )
    literal = executor.environment.datasources["d"]
    assert literal.safe_address != by_name.safe_address
    assert _address_token(literal.address) != _address_token(by_name.address)


@pytest.mark.parametrize("backend", [ParserBackend.LARK, ParserBackend.PEST])
def test_constant_file_args_render_by_name(monkeypatch, backend: ParserBackend):
    from trilogy.parsing.render import Renderer

    monkeypatch.setattr(CONFIG, "parser_backend", backend)
    datasource = constant_args_executor(region="USBEL").environment.datasources["d"]
    assert (
        Renderer()
        .to_string(datasource)
        .endswith("(region, 'x', tier, start := start);")
    )


INPUT_MODEL = """
key region string;
key city string;
datasource cities (region, city)
grain (region, city)
file `./static_args_source.py#cities`(region);
"""


def input_executor() -> Executor:
    executor = python_source_executor()
    executor.parse_text(INPUT_MODEL)
    return executor


@pytest.mark.parametrize(
    "where", ["region = 'USBEL'", "'USBEL' = region", "region = here"]
)
def test_a_query_pin_fills_a_program_input(where: str):
    executor = input_executor()
    executor.parse_text("const here <- 'USBEL';")
    rows = executor.execute_text(f"where {where} select region, city;")[-1]
    assert rows.fetchall() == [("USBEL", "USBEL")]


def test_each_pin_is_its_own_call():
    executor = input_executor()
    for region in ("USBEL", "USBOS"):
        rows = executor.execute_text(f"where region = '{region}' select city;")
        assert rows[-1].fetchall() == [(region,)]


def test_a_program_input_needs_a_pin():
    from trilogy.core.address_inputs import MissingSourceArgumentException

    with pytest.raises(
        MissingSourceArgumentException,
        match=r"needs `region` as an argument\. Add a `where region = <value>`",
    ):
        input_executor().generate_sql("select city;")


def test_a_program_input_is_its_argument_not_a_filter():
    sql = input_executor().generate_sql(
        "where region = 'USBEL' and city = 'x' select city;"
    )[-1]
    assert "args := 'USBEL --source cities --filter ''city=x'''" in sql
    assert "'USBEL' AS \"region\"" in sql


def test_prepared_sources_are_bound():
    from trilogy.core.address_inputs import collect_source_addresses

    [query] = input_executor().parse_text("where region = 'USBOS' select city;")
    [address] = collect_source_addresses(query.ctes)
    assert (address.static_args, address.inputs) == (("USBOS",), {"region": "USBOS"})


def test_a_program_input_names_the_asset_not_the_pin():
    datasource = input_executor().environment.datasources["cities"]
    assert datasource.safe_address.endswith(" | '{region}'")


def test_a_program_input_renders_by_name():
    from trilogy.parsing.render import Renderer

    datasource = input_executor().environment.datasources["cities"]
    assert Renderer().to_string(datasource).endswith("#cities`(region);")


REGIONS_MODEL = """
key label string;
datasource regions (region, label)
grain (region)
query '''
select 'USBEL' as region, 'belfast' as label
union all select 'USBOS', 'boston'
union all select 'USNYC', 'nyc'
''';
"""


def regions_executor() -> Executor:
    executor = input_executor()
    executor.parse_text(REGIONS_MODEL)
    return executor


@pytest.mark.parametrize(
    "where, expected",
    [
        ("", [("belfast", "USBEL"), ("boston", "USBOS"), ("nyc", "USNYC")]),
        ("where label != 'nyc'", [("belfast", "USBEL"), ("boston", "USBOS")]),
        ("where label = 'none'", []),
    ],
)
def test_a_joined_source_supplies_a_program_input(where: str, expected: list):
    rows = regions_executor().execute_text(
        f"{where} select label, city order by label asc;"
    )[-1]
    assert rows.fetchall() == expected


def test_supplied_program_inputs_are_called_once_each():
    from trilogy.core.address_inputs import collect_source_addresses

    executor = regions_executor()
    [query] = executor.parse_text("where label != 'nyc' select label, city;")
    executor._read_input_values(query)
    calls = sorted(
        a.static_args for a in collect_source_addresses(query.ctes) if a.type.is_program
    )
    assert calls == [("USBEL",), ("USBOS",)]


def test_a_filter_beyond_the_supplying_source_limits_the_program_runs():
    from trilogy.core.address_inputs import collect_source_addresses

    executor = regions_executor()
    executor.parse_text("""
key tier string;
datasource tiers (label, tier)
grain (label)
query '''
select 'belfast' as label, 'small' as tier
union all select 'boston', 'big'
union all select 'nyc', 'big'
''';
""")
    text = "where tier = 'small' select tier, label, city;"
    [query] = executor.parse_text(text)
    executor._read_input_values(query)
    calls = [
        a.static_args for a in collect_source_addresses(query.ctes) if a.type.is_program
    ]
    assert calls == [("USBEL",)]
    assert [r.label for r in executor.execute_text(text)[-1].fetchall()] == ["belfast"]


def test_supplied_program_inputs_have_sql_only_once_read():
    from trilogy.core.address_inputs import MissingSourceArgumentException

    with pytest.raises(MissingSourceArgumentException, match="read when the query"):
        regions_executor().generate_sql("select label, city;")


def test_validation_skips_reading_a_program_with_inputs():
    from trilogy.execution.validation.environment import validate_environment

    executor = input_executor()
    [result] = validate_environment(executor.environment, exec=executor)
    assert (result.ran, result.result) == (False, None)


def test_a_parameter_reaches_a_program():
    executor = python_source_executor()
    executor.environment.set_parameters(region="USBEL")
    executor.parse_text(
        "param region string;\nkey city string;\n"
        "datasource cities (city: city) grain (city) "
        "file `./static_args_source.py#cities`(region);"
    )
    rows = executor.execute_text("select city;")[-1].fetchall()
    assert rows == [("USBEL",)]


def test_file_args_on_a_data_file_are_rejected():
    from trilogy.parsing.v2.model import HydrationError

    executor = python_source_executor()
    with pytest.raises(HydrationError, match="passed to a program, not a .csv file"):
        executor.parse_text(
            "key id int;\ndatasource d (id: id) grain (id) file `./data.csv`('x');"
        )


def test_two_sources_of_one_program_join():
    executor = python_source_executor()
    executor.parse_text(MULTI_SOURCE_MODEL)
    rows = executor.execute_text(
        "select region, count(store_id) -> stores order by region asc;"
    )[-1].fetchall()
    assert rows == [("east", 3), ("west", 2)]


def test_arrow_source_not_enabled_error():
    script = """
key fib_index int;
property fib_index.value int;

datasource fib_numbers(
    index:fib_index,
    fibonacci: value
)
grain (fib_index)
file `./fib.py`;


select
    sum(value) as total_fib;
"""

    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=Path(__file__).parent),
    )

    with pytest.raises(ValueError, match="enable_python_datasources"):
        executor.execute_text(script)


def test_uv_run_macro_error_message():
    """Test that uv_run macro gives helpful error when not configured."""
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=Path(__file__).parent),
    )

    with pytest.raises(Exception) as exc_info:
        executor.execute_raw_sql("SELECT * FROM uv_run('test.py')")

    assert "enable_python_datasources" in str(exc_info.value)


def test_uv_run_error_passing():
    """Test that uv_run macro surfaces script stderr."""
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=Path(__file__).parent),
        conf=DuckDBConfig(enable_python_datasources=True),
    )
    script_path = Path(__file__).parent / "error.py"
    with pytest.raises(PythonDatasourceError) as exc_info:
        executor.execute_raw_sql(f"SELECT * FROM uv_run('{script_path}')")

    message = str(exc_info.value)
    assert message.startswith(f"Python datasource script '{script_path}' failed")
    headline = message.splitlines()[0]
    assert headline.endswith("SyntaxError: A helpful error describing what went wrong.")
    assert "Traceback (most recent call last)" in message
    assert "Pipe process exited" not in message


def test_uv_run_script_stderr_stays_off_the_terminal(capfd: pytest.CaptureFixture[str]):
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=Path(__file__).parent),
        conf=DuckDBConfig(enable_python_datasources=True),
    )
    script_path = Path(__file__).parent / "error.py"
    with pytest.raises(PythonDatasourceError):
        executor.execute_raw_sql(f"SELECT * FROM uv_run('{script_path}')")

    assert "Traceback" not in capfd.readouterr().err


def test_posix_pipe_failure_reads_the_stderr_sidecar(tmp_path: Path):
    sidecar = tmp_path / "abc.err"
    sidecar.write_text(
        "Traceback (most recent call last):\n"
        '  File "/w/raw/a.py", line 3, in <module>\n'
        "    fetch()\n"
        "requests.exceptions.HTTPError: 403 Client Error: Forbidden\n",
        encoding="utf-8",
    )
    error = python_datasource_failure(
        Exception(
            "(_duckdb.IOException) IO Error: Pipe process exited abnormally code=1: "
            f"uv run --no-project --quiet /w/raw/a.py --limit 5 2>'{sidecar.as_posix()}' |"
            "\n\nLINE 7:     uv_run('/w/raw/a.py')"
        )
    )

    assert error is not None
    assert (error.script, error.return_code) == ("/w/raw/a.py", 1)
    assert str(error).splitlines()[0] == (
        "Python datasource script '/w/raw/a.py' failed (exit code 1): "
        "requests.exceptions.HTTPError: 403 Client Error: Forbidden"
    )
    assert 'File "/w/raw/a.py", line 3' in str(error)


def test_windows_pipe_failure_names_the_script_not_the_wrapper(tmp_path: Path):
    sidecar = tmp_path / "abc.err"
    sidecar.write_text("ValueError: bad\n", encoding="utf-8")
    error = python_datasource_failure(
        Exception(
            "IO Error: Pipe process exited abnormally code=1: call "
            '"C:/py.exe" -m trilogy.dialect.duckdb_uv "C:/t/abc.arrow" '
            f'"{sidecar.as_posix()}" "C:\\raw\\a.py" "" |'
        )
    )

    assert error is not None
    assert error.script == "C:\\raw\\a.py"
    assert str(error) == (
        "Python datasource script 'C:\\raw\\a.py' failed (exit code 1): ValueError: bad"
    )


def test_pipe_failure_without_a_sidecar_still_names_the_script(tmp_path: Path):
    missing = (tmp_path / "gone.err").as_posix()
    error = python_datasource_failure(
        Exception(
            "Pipe process exited abnormally code=2: "
            f"uv run --no-project --quiet /w/a.py  2>'{missing}' |"
        )
    )

    assert error is not None
    assert (error.script, error.return_code, error.stderr) == ("/w/a.py", 2, "")


def test_unrecognized_pipe_command_falls_back_to_the_command():
    error = python_datasource_failure(
        Exception("Pipe process exited abnormally code=1: some other cmd |")
    )

    assert error is not None
    assert error.script == "some other cmd"


def test_non_pipe_errors_are_not_script_failures():
    assert python_datasource_failure(Exception("Binder Error: no column")) is None


def test_windows_uv_run_uses_retry_wrapper():
    sql = get_python_datasource_setup_sql(enabled=True, is_windows=True)

    assert "trilogy.dialect.duckdb_uv" in sql


def test_uv_retryable_error_detection():
    assert is_retryable_uv_error(
        "error: failed to acquire file lock: The process cannot access the file"
    )
    assert not is_retryable_uv_error("SyntaxError: A helpful error")


def test_uv_wrapper_retries_retryable_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    output_path = tmp_path / "out.arrow"
    error_path = tmp_path / "out.err"
    fake_run_uv = FakeRetryableUvRun()

    monkeypatch.setattr(duckdb_uv, "_run_uv", fake_run_uv)

    assert run_with_retry("script.py", "", output_path, error_path) == 0
    assert fake_run_uv.attempts == 2
    assert output_path.read_text(encoding="utf-8").strip() == "ok"
    assert capsys.readouterr().out.strip() == '{"name": "done"}'


def test_uv_wrapper_stages_then_publishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    output_path = tmp_path / "out.arrow"
    written: list[Path] = []

    def fake_run_uv(script, args, staged: Path, error_path):
        written.append(staged)
        staged.write_text("ok", encoding="utf-8")
        return 0

    monkeypatch.setattr(duckdb_uv, "_run_uv", fake_run_uv)

    assert run_with_retry("script.py", "", output_path, tmp_path / "out.err") == 0
    assert written[0] != output_path
    assert output_path.read_text(encoding="utf-8") == "ok"
    assert [p.name for p in tmp_path.iterdir()] == ["out.arrow"]


def test_uv_wrapper_keeps_a_concurrently_published_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    output_path = tmp_path / "out.arrow"
    output_path.write_text("concurrent", encoding="utf-8")

    def fake_run_uv(script, args, staged: Path, error_path):
        staged.write_text("ours", encoding="utf-8")
        return 0

    def locked(src, dst):
        raise PermissionError("held open by a reader")

    monkeypatch.setattr(duckdb_uv, "_run_uv", fake_run_uv)
    monkeypatch.setattr(duckdb_uv.os, "replace", locked)
    monkeypatch.setattr(duckdb_uv.sys, "platform", "win32")

    assert run_with_retry("script.py", "", output_path, tmp_path / "out.err") == 0
    assert output_path.read_text(encoding="utf-8") == "concurrent"
    assert [p.name for p in tmp_path.iterdir()] == ["out.arrow"]


def test_uv_wrapper_surfaces_a_permission_error_off_windows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    def fake_run_uv(script, args, staged: Path, error_path):
        staged.write_text("ours", encoding="utf-8")
        return 0

    def denied(src, dst):
        raise PermissionError("no write access")

    monkeypatch.setattr(duckdb_uv, "_run_uv", fake_run_uv)
    monkeypatch.setattr(duckdb_uv.os, "replace", denied)
    monkeypatch.setattr(duckdb_uv.sys, "platform", "linux")

    with pytest.raises(PermissionError):
        run_with_retry("script.py", "", tmp_path / "out.arrow", tmp_path / "out.err")
    assert list(tmp_path.iterdir()) == []


def test_validation_caches_python_datasource_per_run():
    script = """
key fib_index int;
property fib_index.value int;

datasource fib_numbers(
    index:fib_index,
    fibonacci: value
)
grain (fib_index)
file `./fib.py`;
"""

    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=Path(__file__).parent),
        conf=DuckDBConfig(enable_python_datasources=True),
    )
    executor.parse_text(script)

    recorded_sql: list[str] = []
    original_execute_raw_sql = executor.execute_raw_sql

    def tracking_execute_raw_sql(command, variables=None, local_concepts=None):
        recorded_sql.append(str(command))
        return original_execute_raw_sql(
            command,
            variables=variables,
            local_concepts=local_concepts,
        )

    executor.execute_raw_sql = tracking_execute_raw_sql  # type: ignore[method-assign]

    validate_environment(
        executor.environment,
        scope=ValidationScope.DATASOURCES,
        exec=executor,
    )

    uv_run_calls = [sql for sql in recorded_sql if "uv_run(" in sql]
    assert len(uv_run_calls) == 1
    assert any("CREATE TEMP TABLE" in sql for sql in recorded_sql)


def test_validation_runs_one_script_once_across_aliases_and_concepts(tmp_path: Path):
    fib = (Path(__file__).parent / "fib.py").as_posix()
    (tmp_path / "fib_model.preql").write_text(f"""
key fib_index int;
property fib_index.value int;

datasource fib_numbers(index:fib_index, fibonacci: value)
grain (fib_index)
file `{fib}`;

datasource fib_indexes(index:fib_index)
grain (fib_index)
file `{fib}`;
""")
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=tmp_path),
        conf=DuckDBConfig(enable_python_datasources=True),
    )
    executor.parse_text("import fib_model as left;\nimport fib_model as right;")

    recorded_sql: list[str] = []
    original_execute_raw_sql = executor.execute_raw_sql

    def tracking_execute_raw_sql(command, variables=None, local_concepts=None):
        recorded_sql.append(str(command))
        return original_execute_raw_sql(
            command, variables=variables, local_concepts=local_concepts
        )

    executor.execute_raw_sql = tracking_execute_raw_sql  # type: ignore[method-assign]

    results = validate_environment(
        executor.environment, scope=ValidationScope.ALL, exec=executor
    )

    assert not [r for r in results if r.result]
    assert any("complete_values" in (r.generated_query or "") for r in results)
    assert len([sql for sql in recorded_sql if "uv_run(" in sql]) == 1
