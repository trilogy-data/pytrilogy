import shutil
from pathlib import Path

import pytest
from click.testing import CliRunner

from trilogy import Dialects
from trilogy.authoring import Comment, Datasource, DataType
from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import Modifier, Purpose
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.core import EnumType, TraitDataType
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.datasource.columns import ColumnAssignment
from trilogy.dialect.base import BaseDialect
from trilogy.scripts.ingest import (
    _PENALTY_MEASURE,
    _PENALTY_TEMPORAL,
    IngestRecord,
    _alternate_single_keys,
    _check_column_combination_uniqueness,
    _column_grain_penalty,
    _describe_ingested,
    _fk_source_key,
    _grain_penalties,
    _is_unique_key,
    _process_column,
    _select_verified_grain,
    _unkeyable_columns,
    canonicalize_names,
    create_datasource_from_table,
    detect_nullability_from_sample,
    detect_rich_type,
    detect_unique_key_combinations,
)
from trilogy.scripts.ingest_helpers.fk_inference import FKBinding
from trilogy.scripts.ingest_helpers.foreign_keys import parse_foreign_keys
from trilogy.scripts.ingest_helpers.formatting import (
    canonicolize_name,
    find_common_prefix,
)
from trilogy.scripts.ingest_helpers.typing import (
    MAX_ENUM_VALUE_LENGTH,
    _enum_from_values,
    detect_enum_types,
    detect_numeric_bounds,
)
from trilogy.scripts.trilogy import cli

_DIALECT = BaseDialect()


@pytest.fixture
def config_dir(tmp_path) -> Path:
    """A per-test copy of the checked-in project.

    Ingest writes generated models into `root/`, so these tests must not run
    against the tracked directory: that rewrites `root/world_capitals.preql`
    on every run and leaves the working tree dirty. The round-trip coverage
    this side effect used to provide (does an ingested model still parse and
    run?) is now explicit and order-independent in
    `test_ingest_output_round_trips`."""
    target = tmp_path / "config_directory"
    shutil.copytree(Path(__file__).parent / "config_directory", target)
    return target


def test_ingest_digit_leading_columns_produce_parseable_output(tmp_path):
    """Lahman-style `2B`/`3B` columns must not render illegal identifiers."""
    csv = tmp_path / "batting.csv"
    csv.write_text(
        "playerID,2B,3B\np1,10,1\np2,20,2\n",
        newline="\n",
    )
    out_dir = tmp_path / "raw"
    runner = CliRunner()
    result = runner.invoke(cli, ["ingest", csv.as_posix(), "--output", str(out_dir)])
    if result.exception:
        raise result.exception
    assert result.exit_code == 0

    content = (out_dir / "batting.preql").read_text()
    assert "x_2_b" in content

    query = tmp_path / "query.preql"
    query.write_text(
        "import raw.batting as batting;\n\n"
        "select batting.player_id, batting.x_2_b;\n"
    )
    result = runner.invoke(cli, ["run", str(query), "duckdb"])
    if result.exception:
        raise result.exception
    assert result.exit_code == 0


def test_ingest(config_dir):
    runner = CliRunner()
    args = [
        "ingest",
        "world_capitals",
        "--config",
        str(config_dir / "trilogy.toml"),
        "--env",
        "test=fun",
    ]
    results = runner.invoke(
        cli,
        args,
    )
    if results.exception:
        raise results.exception
    assert results.exit_code == 0

    root_dir = config_dir / "root"
    assert root_dir.exists()

    output_file = root_dir / "world_capitals.preql"
    assert output_file.exists()

    # Read and verify the content has the expected structure
    content = output_file.read_text()
    assert "country" in content
    assert "capital" in content
    # The grain detection should identify country as a key
    assert "key country" in content.lower() or "country: country" in content.lower()


def test_ingest_output_round_trips(config_dir):
    """An ingested model parses and runs beside the project's authored ones.

    This is what writing into the checked-in `config_directory` used to cover
    implicitly, and only when `test_config`'s sweep happened to run after the
    ingest tests."""
    runner = CliRunner()
    ingested = runner.invoke(
        cli,
        ["ingest", "world_capitals", "--config", str(config_dir / "trilogy.toml")],
    )
    if ingested.exception:
        raise ingested.exception
    assert ingested.exit_code == 0

    for args in (["unit", str(config_dir)], ["run", str(config_dir), "duckdb"]):
        result = runner.invoke(cli, args)
        if result.exception:
            raise AssertionError(
                f"'{args[0]}' failed on the ingested project:\n{result.output}"
            )
        assert result.exit_code == 0


def test_detect_numeric_bounds():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_raw_sql("""
        CREATE TABLE bounds_t AS
        SELECT i AS id, (i % 100) + 1 AS quantity, i * 1.5 AS price,
               -5 + i AS delta, NULL::INT AS empty_col
        FROM range(1000) r(i)
        """)
    bounds = detect_numeric_bounds(
        executor,
        "bounds_t",
        [
            ("id", DataType.INTEGER),
            ("quantity", DataType.INTEGER),
            ("price", DataType.FLOAT),
            ("delta", DataType.INTEGER),
            ("empty_col", DataType.INTEGER),
            ("name", DataType.STRING),
        ],
        skip={"id"},
    )
    # ints get tight full-scan bounds; floats only a non-negative sign bound
    assert str(bounds["quantity"]) == "int[1..100]"
    assert str(bounds["price"]) == "float[0..]"
    assert str(bounds["delta"]) == "int[-5..994]"
    # keys, all-null, and non-numeric columns are skipped
    assert "id" not in bounds
    assert "empty_col" not in bounds
    assert "name" not in bounds


def test_ingest_infers_numeric_bounds_end_to_end(config_dir):
    runner = CliRunner()
    results = runner.invoke(
        cli,
        [
            "ingest",
            "world_capitals",
            "--config",
            str(config_dir / "trilogy.toml"),
            "--env",
            "test=fun",
        ],
    )
    if results.exception:
        raise results.exception
    content = (config_dir / "root" / "world_capitals.preql").read_text()
    assert "population int[" in content


def test_ingest_with_db_primary_key(config_dir):
    """Test that ingesting a table with a database-defined primary key uses it as the grain.

    This test verifies that the get_table_primary_keys method correctly detects primary keys
    from the database schema and uses them as the grain for the ingested table.
    """
    runner = CliRunner()
    args = [
        "ingest",
        "users_with_pk",
        "--config",
        str(config_dir / "trilogy.toml"),
    ]
    results = runner.invoke(
        cli,
        args,
    )
    if results.exception:
        raise results.exception
    assert results.exit_code == 0

    root_dir = config_dir / "root"
    assert root_dir.exists()

    output_file = root_dir / "users_with_pk.preql"
    assert output_file.exists()

    # Read and verify the content has the expected structure
    content = output_file.read_text()
    assert "user_id" in content
    assert "username" in content
    assert "email" in content

    # The grain detection should identify user_id as the key based on the primary key
    assert "key user_id" in content.lower()

    # MUST verify that database primary key detection worked
    # This is the critical assertion - we should not fall back to sample data detection
    assert "Using primary key from database as grain" in results.output, (
        "Primary key detection failed! Expected 'Using database primary keys as grain' "
        f"in output, but got: {results.output}"
    )


def test_ingest_heap_table_no_primary_keys():
    """Test ingesting a heap table with no primary keys or unique columns.

    This test verifies that tables with duplicates (heap tables) are handled correctly
    by creating a datasource with no grain.
    """
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        setup_sql_file = tmppath / "setup.sql"
        setup_sql_file.write_text("""CREATE TABLE heap_table (
                event_type VARCHAR,
                event_value INTEGER,
                timestamp TIMESTAMP
            );
            INSERT INTO heap_table VALUES ('click', 1, '2024-01-01 10:00:00');
            INSERT INTO heap_table VALUES ('click', 1, '2024-01-01 10:00:00');
            INSERT INTO heap_table VALUES ('view', 2, '2024-01-01 10:00:00');
            INSERT INTO heap_table VALUES ('view', 2, '2024-01-01 10:00:00');""")

        config_content = f"""[engine]
dialect = "duckdb"

[setup]
sql = ["{setup_sql_file.as_posix()}"]
"""
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(config_content)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "heap_table",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(tmppath / "raw"),
            ],
        )

        print(result.output)
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        output_file = tmppath / "raw" / "heap_table.preql"
        assert output_file.exists()

        content = output_file.read_text()
        assert "event_type" in content
        assert "event_value" in content
        assert "timestamp" in content

        # Verify no grain was detected
        assert "No primary key or unique grain" in result.output

        # The datasource should have no grain components
        # All columns should be marked as keys (since there's no grain)
        assert "key event_type" in content.lower()
        assert "key event_value" in content.lower()
        assert "key timestamp" in content.lower()


def test_ingest_with_cli_dialect_override():
    """Test ingest with dialect specified in CLI, overriding config."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        setup_sql_file = tmppath / "setup.sql"
        setup_sql_file.write_text("""CREATE TABLE test_table (id INTEGER, name VARCHAR);
INSERT INTO test_table VALUES (1, 'test');""")

        config_content = f"""[engine]
dialect = "bigquery"

[setup]
sql = ["{setup_sql_file.as_posix()}"]
"""
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(config_content)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "test_table",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(tmppath / "raw"),
            ],
        )

        print(result.output)
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        output_file = tmppath / "raw" / "test_table.preql"
        assert output_file.exists()


def test_ingest_with_config_dialect_only(config_dir):
    """Test ingest with dialect from config file only (no CLI dialect)."""
    runner = CliRunner()

    result = runner.invoke(
        cli,
        [
            "ingest",
            "world_capitals",
            "--config",
            str(config_dir / "trilogy.toml"),
        ],
    )

    print(result.output)
    if result.exception:
        raise result.exception
    assert result.exit_code == 0

    output_file = config_dir / "root" / "world_capitals.preql"
    assert output_file.exists()


def test_ingest_no_dialect_specified():
    """Test that ingest fails when no dialect is specified."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        config_content = """[engine]

[setup]
sql = []
"""
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(config_content)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "test_table",
                "--config",
                str(config_file),
                "--output",
                str(tmppath / "raw"),
            ],
        )

        print(result.output)
        assert result.exit_code == 1
        assert "No dialect specified" in result.output


def test_ingest_with_schema():
    """Test ingest with schema parameter."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        setup_sql_file = tmppath / "setup.sql"
        setup_sql_file.write_text("""CREATE SCHEMA test_schema;
CREATE TABLE test_schema.test_table (id INTEGER, name VARCHAR);
INSERT INTO test_schema.test_table VALUES (1, 'test');""")

        config_content = f"""[engine]
dialect = "duckdb"

[setup]
sql = ["{setup_sql_file.as_posix()}"]
"""
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(config_content)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "test_table",
                "duckdb",
                "--schema",
                "test_schema",
                "--config",
                str(config_file),
                "--output",
                str(tmppath / "raw"),
            ],
        )

        print(result.output)
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        output_file = tmppath / "raw" / "test_table.preql"
        assert output_file.exists()

        content = output_file.read_text()
        assert "test_schema.test_table" in content


def test_ingest_no_tables_specified(config_dir):
    """Test that ingest fails when no tables are specified."""
    runner = CliRunner()

    result = runner.invoke(
        cli,
        [
            "ingest",
            "",
            "--config",
            str(config_dir / "trilogy.toml"),
        ],
    )

    print(result.output)
    assert result.exit_code == 1
    assert "No sources specified" in result.output


def test_ingest_with_debug_flag_success():
    """Test ingest with --debug flag on successful ingestion."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        setup_sql_file = tmppath / "setup.sql"
        setup_sql_file.write_text("""CREATE TABLE debug_test (id INTEGER, name VARCHAR);
INSERT INTO debug_test VALUES (1, 'test');""")

        config_content = f"""[engine]
dialect = "duckdb"

[setup]
sql = ["{setup_sql_file.as_posix()}"]
"""
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(config_content)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "debug_test",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(tmppath / "raw"),
                "--debug",
            ],
        )

        print(result.output)
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        output_file = tmppath / "raw" / "debug_test.preql"
        assert output_file.exists()


def test_ingest_with_debug_flag_on_error():
    """Test that --debug flag causes traceback to be printed on error.

    Note: This test tries to ingest two tables where the first succeeds
    but the second has an issue that triggers an exception in the rendering phase.
    This ensures the traceback printing code path (ingest.py:590-593) is exercised.
    """
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        setup_sql_file = tmppath / "setup.sql"
        setup_sql_file.write_text("""CREATE TABLE good_table (id INTEGER);
INSERT INTO good_table VALUES (1);""")

        config_content = f"""[engine]
dialect = "duckdb"

[setup]
sql = ["{setup_sql_file.as_posix()}"]
"""
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(config_content)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "good_table,nonexistent_table",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(tmppath / "raw"),
                "--debug",
            ],
        )

        print(result.output)
        # Should successfully ingest first table but fail on second
        assert "good_table" in result.output
        assert (
            "Failed to ingest nonexistent_table" in result.output
            or "No columns found" in result.output
        )


def test_ingest_without_debug_flag_on_error():
    """Test that without --debug flag, no traceback is printed on error."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        setup_sql_file = tmppath / "setup.sql"
        setup_sql_file.write_text("""CREATE TABLE existing_table (id INTEGER);
INSERT INTO existing_table VALUES (1);""")

        config_content = f"""[engine]
dialect = "duckdb"

[setup]
sql = ["{setup_sql_file.as_posix()}"]
"""
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(config_content)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "nonexistent_table",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(tmppath / "raw"),
            ],
        )

        print(result.output)
        assert result.exit_code == 1
        assert "Failed to ingest nonexistent_table" in result.output
        assert "Traceback" not in result.output


class TestSnakeCaseNormalization:
    """Test snake_case conversion for concept names."""

    def test_already_snake_case(self):
        assert canonicolize_name("user_id") == "user_id"
        assert canonicolize_name("first_name") == "first_name"

    def test_camel_case(self):
        assert canonicolize_name("userId") == "user_id"
        assert canonicolize_name("firstName") == "first_name"
        assert canonicolize_name("customerFirstName") == "customer_first_name"

    def test_pascal_case(self):
        assert canonicolize_name("UserId") == "user_id"
        assert canonicolize_name("FirstName") == "first_name"
        assert canonicolize_name("CustomerFirstName") == "customer_first_name"

    def test_with_spaces(self):
        assert canonicolize_name("User ID") == "user_id"
        assert canonicolize_name("First Name") == "first_name"
        assert canonicolize_name("Customer First Name") == "customer_first_name"

    def test_with_special_chars(self):
        assert canonicolize_name("user-id") == "user_id"
        assert canonicolize_name("first.name") == "first_name"
        assert canonicolize_name("user@email") == "user_email"

    def test_mixed_formats(self):
        assert canonicolize_name("UserID-2023") == "user_id_2023"
        assert canonicolize_name("First Name (Primary)") == "first_name_primary"

    def test_all_caps(self):
        assert canonicolize_name("ID") == "id"
        assert canonicolize_name("URL") == "url"

    def test_numbers(self):
        assert canonicolize_name("address1") == "address1"
        assert canonicolize_name("line2") == "line2"

    def test_digit_leading_padded(self):
        # Digit-leading identifiers are illegal in the grammar and BigQuery;
        # a bare underscore pad would mark the concept internal.
        assert canonicolize_name("2B") == "x_2_b"
        assert canonicolize_name("3B") == "x_3_b"
        assert canonicolize_name("2023_sales") == "x_2023_sales"


class TestRichTypeDetection:
    """Test rich type detection for specialized data types."""

    def test_latitude_detection(self):
        assert detect_rich_type("lat", DataType.FLOAT) == ("std.geography", "latitude")
        assert detect_rich_type("latitude", DataType.FLOAT) == (
            "std.geography",
            "latitude",
        )
        assert detect_rich_type("user_lat", DataType.FLOAT) == (
            "std.geography",
            "latitude",
        )
        assert detect_rich_type("lat_degrees", DataType.FLOAT) == (
            "std.geography",
            "latitude",
        )

    def test_longitude_detection(self):
        assert detect_rich_type("lon", DataType.FLOAT) == (
            "std.geography",
            "longitude",
        )
        assert detect_rich_type("lng", DataType.FLOAT) == (
            "std.geography",
            "longitude",
        )
        assert detect_rich_type("longitude", DataType.FLOAT) == (
            "std.geography",
            "longitude",
        )
        assert detect_rich_type("user_lng", DataType.FLOAT) == (
            "std.geography",
            "longitude",
        )

    def test_city_detection(self):
        assert detect_rich_type("city", DataType.STRING) == ("std.geography", "city")
        assert detect_rich_type("user_city", DataType.STRING) == (
            "std.geography",
            "city",
        )

    def test_country_detection(self):
        assert detect_rich_type("country", DataType.STRING) == (
            "std.geography",
            "country",
        )
        assert detect_rich_type("user_country", DataType.STRING) == (
            "std.geography",
            "country",
        )

    def test_country_code_detection(self):
        assert detect_rich_type("country_code", DataType.STRING) == (
            "std.geography",
            "country_code",
        )
        assert detect_rich_type("countrycode", DataType.STRING) == (
            "std.geography",
            "country_code",
        )

    def test_zip_code_detection(self):
        assert detect_rich_type("zip", DataType.STRING) == (
            "std.geography",
            "us_zip_code",
        )
        assert detect_rich_type("zipcode", DataType.STRING) == (
            "std.geography",
            "us_zip_code",
        )
        assert detect_rich_type("zip_code", DataType.STRING) == (
            "std.geography",
            "us_zip_code",
        )
        assert detect_rich_type("postal_code", DataType.STRING) == (
            "std.geography",
            "us_zip_code",
        )

    def test_email_detection(self):
        emails = ["a@x.com", "b@y.org"]
        assert detect_rich_type("email", DataType.STRING, emails) == (
            "std.net",
            "email_address",
        )
        assert detect_rich_type("email_address", DataType.STRING, emails) == (
            "std.net",
            "email_address",
        )
        assert detect_rich_type("user_email", DataType.STRING, emails) == (
            "std.net",
            "email_address",
        )

    def test_url_detection(self):
        urls = ["https://example.com", "http://x.org/p"]
        assert detect_rich_type("url", DataType.STRING, urls) == ("std.net", "url")
        assert detect_rich_type("website", DataType.STRING, urls) == ("std.net", "url")

    def test_ip_detection(self):
        ips = ["10.0.0.1", "192.168.1.255"]
        assert detect_rich_type("ip", DataType.STRING, ips) == (
            "std.net",
            "ipv4_address",
        )
        assert detect_rich_type("ipv4", DataType.STRING, ips) == (
            "std.net",
            "ipv4_address",
        )
        assert detect_rich_type("ip_address", DataType.STRING, ips) == (
            "std.net",
            "ipv4_address",
        )

    def test_value_gate_rejects_name_only_match(self):
        # Named like a rich type, but the values aren't — the gate rejects it.
        assert detect_rich_type("channel_email", DataType.STRING, ["N", "Y"]) == (
            None,
            None,
        )
        assert detect_rich_type("ip_address", DataType.STRING, ["unknown"]) == (
            None,
            None,
        )
        # A value-gated type also needs values to confirm against.
        assert detect_rich_type("email", DataType.STRING) == (None, None)
        assert detect_rich_type("email", DataType.STRING, []) == (None, None)

    def test_value_gate_does_not_affect_ungated_types(self):
        # Geography types have no value gate — name-based detection still works
        # with no sample values supplied.
        assert detect_rich_type("latitude", DataType.FLOAT) == (
            "std.geography",
            "latitude",
        )
        assert detect_rich_type("city", DataType.STRING) == ("std.geography", "city")

    def test_currency_detection(self):
        assert detect_rich_type("sale_dollars", DataType.FLOAT) == (
            "std.currency",
            "usd",
        )
        assert detect_rich_type("amount_usd", DataType.NUMERIC) == (
            "std.currency",
            "usd",
        )
        assert detect_rich_type("price_eur", DataType.DOUBLE) == ("std.currency", "eur")

    def test_currency_code_outranks_colloquial_word(self):
        assert detect_rich_type("revenue_cad_dollars", DataType.FLOAT) == (
            "std.currency",
            "cad",
        )

    def test_currency_needs_a_currency_signal(self):
        # A money-shaped column with no currency in its name stays untyped —
        # guessing the currency from `cost`/`price` alone would be a fabrication.
        assert detect_rich_type("state_bottle_cost", DataType.FLOAT) == (None, None)
        assert detect_rich_type("price", DataType.FLOAT) == (None, None)
        # Integer columns are excluded: `*_usd` whole numbers are usually cents.
        assert detect_rich_type("sale_dollars", DataType.INTEGER) == (None, None)

    def test_wrong_datatype(self):
        # Latitude should be FLOAT, not STRING
        assert detect_rich_type("latitude", DataType.STRING) == (None, None)
        # Email should be STRING, not INT
        assert detect_rich_type("email", DataType.INTEGER) == (None, None)

    def test_no_match(self):
        assert detect_rich_type("user_id", DataType.INTEGER) == (None, None)
        assert detect_rich_type("amount", DataType.FLOAT) == (None, None)
        assert detect_rich_type("description", DataType.STRING) == (None, None)

    def test_date_part_detection(self):
        # Date-part columns map to std.date traits over an integer base
        # (INTEGER or BIGINT), gated by an in-range value set.
        assert detect_rich_type("moy", DataType.BIGINT, [1, 2, 12]) == (
            "std.date",
            "month",
        )
        assert detect_rich_type("month_of_year", DataType.INTEGER, [3, 11]) == (
            "std.date",
            "month",
        )
        assert detect_rich_type("year", DataType.INTEGER, [1998, 2001]) == (
            "std.date",
            "year",
        )
        assert detect_rich_type("dom", DataType.INTEGER, [1, 15, 31]) == (
            "std.date",
            "day",
        )
        assert detect_rich_type("dow", DataType.INTEGER, [0, 6]) == (
            "std.date",
            "day_of_week_zero_index",
        )
        assert detect_rich_type("dow", DataType.INTEGER, [1, 7]) == (
            "std.date",
            "day_of_week",
        )
        assert detect_rich_type("dow", DataType.INTEGER, [1, 6]) == (
            "std.date",
            "day_of_week",
        )
        assert detect_rich_type("dow", DataType.INTEGER, [0, 7]) == (None, None)
        assert detect_rich_type("qoy", DataType.INTEGER, [1, 4]) == (
            "std.date",
            "quarter",
        )

    def test_bare_day_detection(self):
        assert detect_rich_type("day", DataType.INTEGER, [1, 15, 31]) == (
            "std.date",
            "day",
        )
        assert detect_rich_type("birth_day", DataType.BIGINT, [1, 15, 31]) == (
            "std.date",
            "day",
        )
        assert detect_rich_type("death_day", DataType.BIGINT, [1, 31]) == (
            "std.date",
            "day",
        )
        # `day_of_week` is a longer match than the bare `day` prefix it contains,
        # including when its values also fall inside 1..31.
        assert detect_rich_type("day_of_week", DataType.INTEGER, [1, 7]) == (
            "std.date",
            "day_of_week",
        )
        assert detect_rich_type("weekday", DataType.INTEGER, [0, 6]) == (
            "std.date",
            "day_of_week_zero_index",
        )
        # Bare `day` needs a word boundary, and is still value-gated.
        assert detect_rich_type("days_since_signup", DataType.INTEGER, [1, 5]) == (
            None,
            None,
        )
        assert detect_rich_type("day_count", DataType.INTEGER, [400, 900]) == (
            None,
            None,
        )

    def test_date_part_value_gate_rejects_out_of_range(self):
        # A same-named column whose values fall outside the date-part range
        # (e.g. d_month_seq ~1200) must NOT be classified as that date part.
        assert detect_rich_type("month_seq", DataType.BIGINT, [1200, 1201]) == (
            None,
            None,
        )
        assert detect_rich_type("moy", DataType.INTEGER, [1, 2, 99]) == (None, None)
        # No samples -> a value-gated type cannot be confirmed.
        assert detect_rich_type("moy", DataType.INTEGER) == (None, None)


class TestCheckColumnCombinationUniqueness:
    """Test the helper function for checking column combination uniqueness."""

    def test_empty_sample_rows(self):
        """Empty sample should return False."""
        assert _check_column_combination_uniqueness([0], []) is False
        assert _check_column_combination_uniqueness([0, 1], []) is False

    def test_single_column_unique(self):
        """Single column with unique values should return True."""
        sample_rows = [(1, "a"), (2, "b"), (3, "c")]
        assert _check_column_combination_uniqueness([0], sample_rows) is True

    def test_single_column_not_unique(self):
        """Single column with duplicate values should return False."""
        sample_rows = [(1, "a"), (1, "b"), (3, "c")]
        assert _check_column_combination_uniqueness([0], sample_rows) is False

    def test_two_column_combination_unique(self):
        """Two columns that are unique together should return True."""
        sample_rows = [(1, "a", "x"), (1, "b", "y"), (2, "a", "z")]
        assert _check_column_combination_uniqueness([0, 1], sample_rows) is True

    def test_two_column_combination_not_unique(self):
        """Two columns that are not unique together should return False."""
        sample_rows = [(1, "a", "x"), (1, "a", "y"), (2, "b", "z")]
        assert _check_column_combination_uniqueness([0, 1], sample_rows) is False

    def test_three_column_combination_unique(self):
        """Three columns that are unique together should return True."""
        sample_rows = [
            (1, "a", "x", "extra"),
            (1, "a", "y", "extra"),
            (1, "b", "x", "extra"),
        ]
        assert _check_column_combination_uniqueness([0, 1, 2], sample_rows) is True

    def test_three_column_combination_not_unique(self):
        """Three columns that are not unique together should return False."""
        sample_rows = [
            (1, "a", "x", "extra"),
            (1, "a", "x", "different"),
            (1, "b", "x", "extra"),
        ]
        assert _check_column_combination_uniqueness([0, 1, 2], sample_rows) is False

    def test_non_contiguous_indices(self):
        """Non-contiguous column indices should work correctly."""
        sample_rows = [
            (1, "ignore", "a", "x"),
            (2, "ignore", "b", "x"),
            (3, "ignore", "c", "x"),
        ]
        # Columns 0 and 2 together are unique
        assert _check_column_combination_uniqueness([0, 2], sample_rows) is True
        # Column 3 alone is not unique
        assert _check_column_combination_uniqueness([3], sample_rows) is False

    def test_with_null_values(self):
        """Should handle None/null values correctly."""
        sample_rows = [(1, None), (2, None), (3, "a")]
        # First column is unique
        assert _check_column_combination_uniqueness([0], sample_rows) is True
        # Second column has duplicates (two None values)
        assert _check_column_combination_uniqueness([1], sample_rows) is False

    def test_list_and_struct_cells(self):
        """LIST/STRUCT cells arrive as python lists/dicts, which cannot sit in
        a set as they are; they are canonicalized, and equal contents count
        as duplicates."""
        sample_rows = [([1, 2], {"k": [1]}), ([1, 2], {"k": [2]}), ([3], {"k": [1]})]
        assert _check_column_combination_uniqueness([0], sample_rows) is False
        assert _check_column_combination_uniqueness([1], sample_rows) is False
        assert _check_column_combination_uniqueness([0, 1], sample_rows) is True
        assert detect_unique_key_combinations(["a", "b"], sample_rows) == [["a", "b"]]

    def test_pruned_combination_is_not_a_key(self):
        """Two columns with two distinct values each cannot key five rows; a
        pair that could is still checked row by row."""
        sample_rows = [(1, "a", i) for i in range(5)]
        sample_rows[2] = (2, "b", 2)
        assert detect_unique_key_combinations(["x", "y", "z"], sample_rows) == [["z"]]
        no_single = [(1, "a"), (1, "b"), (2, "a"), (2, "b")]
        assert detect_unique_key_combinations(["x", "y"], no_single) == [["x", "y"]]
        no_key = [(1, "a"), (1, "a"), (2, "b"), (2, "b")]
        assert detect_unique_key_combinations(["x", "y"], no_key) == []


class TestDetectUniqueKeyCombinations:
    """Test detection of unique key combinations from sample data."""

    def test_empty_inputs(self):
        """Empty inputs should return empty list."""
        assert detect_unique_key_combinations([], []) == []
        assert detect_unique_key_combinations(["a", "b"], []) == []
        assert detect_unique_key_combinations([], [(1, 2)]) == []

    def test_single_column_key(self):
        """Should detect single column unique key."""
        column_names = ["id", "name", "email"]
        sample_rows = [(1, "Alice", "a@test.com"), (2, "Bob", "b@test.com")]
        result = detect_unique_key_combinations(column_names, sample_rows)
        # ID is unique
        assert ["id"] in result

    def test_prefer_single_column_keys(self):
        """Should prefer single column keys over multi-column keys."""
        column_names = ["id", "name", "email"]
        sample_rows = [(1, "Alice", "a@test.com"), (2, "Bob", "b@test.com")]
        result = detect_unique_key_combinations(column_names, sample_rows)
        # Should find single column keys and stop there
        assert ["id"] in result
        # Should not return multi-column combinations if single column works
        assert all(len(combo) == 1 for combo in result)

    def test_two_column_composite_key(self):
        """Should detect two-column composite key when no single column is unique."""
        column_names = ["user_id", "order_id", "item"]
        sample_rows = [
            (1, 100, "A"),
            (1, 101, "A"),  # item "A" repeated, so not unique
            (2, 100, "B"),
        ]
        result = detect_unique_key_combinations(column_names, sample_rows)
        # user_id and order_id together are unique
        assert ["user_id", "order_id"] in result

    def test_three_column_composite_key(self):
        """Should detect three-column composite key."""
        column_names = ["a", "b", "c", "d"]
        sample_rows = [
            (1, 1, 1, "x"),
            (1, 1, 1, "y"),  # First three columns repeat
            (1, 1, 2, "x"),
            (1, 2, 1, "x"),
        ]
        result = detect_unique_key_combinations(
            column_names, sample_rows, max_key_size=3
        )
        # a, b, c together are NOT unique, but a, b, c with one more may be
        # Actually with this data, b, c, d should be unique
        assert len(result) > 0
        # Check that result contains a 3-column combination
        assert any(len(combo) == 3 for combo in result)

    def test_max_key_size_limit(self):
        """Should respect max_key_size parameter."""
        column_names = ["a", "b", "c", "d"]
        sample_rows = [
            (1, 1, 1, 1),
            (1, 1, 1, 2),
            (1, 1, 2, 1),
            (1, 2, 1, 1),
        ]
        # With max_key_size=2, should not find any unique key
        result = detect_unique_key_combinations(
            column_names, sample_rows, max_key_size=2
        )
        assert result == []

        # With max_key_size=3, should find a 3-column key
        result = detect_unique_key_combinations(
            column_names, sample_rows, max_key_size=3
        )
        assert len(result) > 0
        assert all(len(combo) == 3 for combo in result)

    def test_multiple_single_column_keys(self):
        """Should find all single column unique keys."""
        column_names = ["id", "email", "username"]
        sample_rows = [
            (1, "a@test.com", "alice"),
            (2, "b@test.com", "bob"),
        ]
        result = detect_unique_key_combinations(column_names, sample_rows)
        # All three columns are unique
        assert len(result) == 3
        assert ["id"] in result
        assert ["email"] in result
        assert ["username"] in result

    def test_no_unique_keys(self):
        """Should return empty list when no unique keys exist within max_key_size."""
        column_names = ["a", "b"]
        sample_rows = [
            (1, 1),
            (1, 1),
        ]
        result = detect_unique_key_combinations(column_names, sample_rows)
        assert result == []


class TestUnkeyableColumns:
    """Geography/nested columns can't be grouped or counted distinct."""

    def test_geography_type_resolves(self):
        from trilogy.dialect.bigquery import BigqueryDialect

        assert BigqueryDialect().normalize_db_type("GEOGRAPHY") == DataType.GEOGRAPHY
        assert _DIALECT.normalize_db_type("geography") == DataType.GEOGRAPHY

    def test_geography_column_excluded(self):
        columns = [
            _DIALECT.make_table_column("invoice_id", "STRING"),
            _DIALECT.make_table_column("store_location", "GEOGRAPHY"),
        ]
        assert _unkeyable_columns(columns) == {"store_location"}

    def test_excluded_column_never_a_candidate(self):
        column_names = ["invoice_id", "store_location"]
        sample_rows = [("a", "POINT(1 1)"), ("b", "POINT(2 2)")]
        result = detect_unique_key_combinations(
            column_names, sample_rows, exclude={"store_location"}
        )
        assert result == [["invoice_id"]]

    def test_excluded_column_never_in_composite(self):
        column_names = ["region", "store_location"]
        sample_rows = [("a", "POINT(1 1)"), ("a", "POINT(2 2)")]
        assert (
            detect_unique_key_combinations(
                column_names, sample_rows, exclude={"store_location"}
            )
            == []
        )

    def test_geography_not_enum_eligible(self):
        # Nothing is queried at all, so the missing table never has to resolve —
        # a count(DISTINCT geography) is exactly what BigQuery rejects.
        exc = Dialects.DUCK_DB.default_executor()
        col = _DIALECT.make_table_column("store_location", "GEOGRAPHY")
        assert (
            detect_enum_types(
                exc, "no_such_table", [(col.column_name, col.trilogy_type)]
            )
            == {}
        )


class TestGrainCandidateRanking:
    """Penalty-based ranking of equally-unique grain candidates."""

    def test_natural_key_beats_temporal_fk(self):
        # catalog_returns: (item_sk, order_number) and (time_sk, order_number)
        # are both unique in-sample; the temporal surrogate must lose.
        column_names = ["returned_time_sk", "item_sk", "order_number"]
        sample_rows = [(10, 1, 100), (10, 2, 100), (11, 1, 101)]
        penalties = _grain_penalties(
            "catalog_returns",
            [
                _DIALECT.make_table_column("returned_time_sk", "INTEGER"),
                _DIALECT.make_table_column("item_sk", "INTEGER"),
                _DIALECT.make_table_column("order_number", "BIGINT"),
            ],
            canonicalize_names(column_names),
        )
        result = detect_unique_key_combinations(
            column_names, sample_rows, penalties=penalties
        )
        assert result[0] == ["item_sk", "order_number"]

    def test_natural_key_beats_decimal_measure(self):
        # A coincidentally-unique decimal measure must never win the grain.
        column_names = ["net_paid", "item_sk", "order_number"]
        sample_rows = [(1.50, 1, 100), (1.50, 2, 100), (2.25, 1, 101)]
        penalties = _grain_penalties(
            "catalog_sales",
            [
                _DIALECT.make_table_column("net_paid", "DECIMAL(7,2)"),
                _DIALECT.make_table_column("item_sk", "INTEGER"),
                _DIALECT.make_table_column("order_number", "BIGINT"),
            ],
            canonicalize_names(column_names),
        )
        result = detect_unique_key_combinations(
            column_names, sample_rows, penalties=penalties
        )
        assert result[0] == ["item_sk", "order_number"]

    def test_table_identity_key_not_penalized(self):
        # call_center_sk is the table's own identity, not a foreign key, so it
        # outranks an unrelated unique column despite the `_sk` suffix.
        column_names = ["call_center_sk", "sq_ft"]
        sample_rows = [(1, 5000), (2, 6000)]
        penalties = _grain_penalties(
            "call_center",
            [
                _DIALECT.make_table_column("call_center_sk", "INTEGER"),
                _DIALECT.make_table_column("sq_ft", "INTEGER"),
            ],
            canonicalize_names(column_names),
        )
        result = detect_unique_key_combinations(
            column_names, sample_rows, penalties=penalties
        )
        assert result[0] == ["call_center_sk"]

    def test_table_identity_beats_another_unique_id(self):
        # sales_franchises: one supplier per franchise makes supplier_id unique
        # too, but the table is keyed by its own franchise_id.
        column_names = ["supplier_id", "franchise_id"]
        sample_rows = [(10, 1), (11, 2)]
        penalties = _grain_penalties(
            "sales_franchises",
            [
                _DIALECT.make_table_column("supplier_id", "BIGINT"),
                _DIALECT.make_table_column("franchise_id", "BIGINT"),
            ],
            canonicalize_names(column_names),
        )
        result = detect_unique_key_combinations(
            column_names, sample_rows, penalties=penalties
        )
        assert result[0] == ["franchise_id"]

    def test_penalty_tiers(self):
        assert _column_grain_penalty("item_sk", DataType.INTEGER, "catalog_returns") > 0
        assert _column_grain_penalty(
            "returned_time_sk", DataType.INTEGER, "catalog_returns"
        ) > _column_grain_penalty("item_sk", DataType.INTEGER, "catalog_returns")
        assert _column_grain_penalty(
            "net_paid", DataType.NUMERIC, "catalog_sales"
        ) > _column_grain_penalty("returned_time_sk", DataType.INTEGER, "catalog_sales")
        # Table's own identity outranks an id-named column; both are negative.
        assert _column_grain_penalty(
            "item_sk", DataType.INTEGER, "item"
        ) < _column_grain_penalty("id", DataType.STRING, "reason")
        assert _column_grain_penalty("id", DataType.STRING, "reason") < 0
        # Bare key tokens (prefix-stripped) boost equally, so the tie falls to
        # column order — `reason` stays on `sk`, not `id`.
        assert _column_grain_penalty(
            "sk", DataType.INTEGER, "reason"
        ) == _column_grain_penalty("id", DataType.INTEGER, "reason")


class TestGrainVerification:
    """Full-table uniqueness check that rejects sample-only grain candidates."""

    def _executor(self):
        from trilogy import Dialects
        from trilogy.core.models.environment.environment import Environment
        from trilogy.dialect.config import DuckDBConfig

        return Dialects.DUCK_DB.default_executor(
            environment=Environment(working_path=Path(".")),
            conf=DuckDBConfig(path=":memory:"),
        )

    def test_rejects_sample_only_key_and_picks_real_key(self):
        eng = self._executor()
        # (a, b) repeats; only (a, b, c) is unique — the inventory shape.
        eng.execute_raw_sql(
            "CREATE TABLE t AS SELECT * FROM "
            "(VALUES (1, 10, 100), (1, 10, 200), (2, 20, 100)) v(a, b, c)"
        )
        assert _is_unique_key(eng, '"t"', ["a", "b"], eng.generator) is False
        assert _is_unique_key(eng, '"t"', ["a", "b", "c"], eng.generator) is True
        picked, rejected = _select_verified_grain(
            eng, '"t"', [["a", "b"], ["a", "b", "c"]], eng.generator
        )
        assert picked == ["a", "b", "c"]
        assert rejected == [["a", "b"]]

    def test_all_candidates_fail_returns_none(self):
        eng = self._executor()
        eng.execute_raw_sql(
            "CREATE TABLE t2 AS SELECT * FROM (VALUES (1, 1), (1, 1)) v(a, b)"
        )
        picked, rejected = _select_verified_grain(
            eng, '"t2"', [["a"], ["b"], ["a", "b"]], eng.generator
        )
        assert picked is None
        assert rejected == [["a"], ["b"], ["a", "b"]]


class TestFKSourceKey:
    """The name a record goes by in FK maps, and as an FK target's import path."""

    def _record(self, source, name):
        from trilogy.authoring import Address, Datasource, Grain
        from trilogy.scripts.ingest import IngestRecord

        return IngestRecord(
            source=source,
            datasource=Datasource(
                name=name, grain=Grain(), columns=[], address=Address(location=source)
            ),
            concepts=[],
            required_imports=set(),
            script=[],
            alternate_keys=[],
        )

    def test_table_keeps_the_typed_source_name(self):
        # Explicit --fks reference tables by what the user typed.
        assert _fk_source_key(self._record("customers", "customers")) == "customers"

    def test_file_goes_by_datasource_name(self):
        # A path is meaningless to the name matcher and unusable as an import.
        rec = self._record("/data/raw/orders.csv", "orders")
        assert _fk_source_key(rec) == "orders"

    def test_url_goes_by_datasource_name(self):
        rec = self._record("https://example.com/a/orders.parquet", "orders")
        assert _fk_source_key(rec) == "orders"


class TestAlternateSingleKeys:
    """Which sample-unique columns get offered to FK inference as targets."""

    def test_elected_grain_and_rejects_excluded(self):
        suggested = [["id"], ["player_id"], ["ssn"]]
        assert _alternate_single_keys(suggested, ["id"], [["ssn"]]) == ["player_id"]

    def test_composite_candidates_yield_nothing(self):
        # A composite result means no single column was sample-unique at all
        # (detect_unique_key_combinations returns singles when any exist), so
        # there is no alternate key to offer.
        suggested = [["player_id", "stint"], ["stint", "ssn"]]
        assert _alternate_single_keys(suggested, ["player_id", "stint"], []) == []

    def test_measure_penalized_column_dropped(self):
        suggested = [["id"], ["weight"]]
        penalties = {"id": -1, "weight": _PENALTY_MEASURE}
        assert _alternate_single_keys(suggested, ["id"], [], penalties) == []

    def test_temporal_penalty_is_not_disqualifying(self):
        # A date dimension's date column is a perfectly good alternate key; only
        # measures are excluded.
        suggested = [["d_date_sk"], ["d_date"]]
        penalties = {"d_date_sk": -1, "d_date": _PENALTY_TEMPORAL}
        assert _alternate_single_keys(suggested, ["d_date_sk"], [], penalties) == [
            "d_date"
        ]


def _duckdb_executor():
    from trilogy import Dialects
    from trilogy.core.models.environment.environment import Environment
    from trilogy.dialect.config import DuckDBConfig

    return Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=Path(".")),
        conf=DuckDBConfig(path=":memory:"),
    )


def _ingest_grain(setup_sql: str, table: str) -> list[str]:
    """Build `table` from setup SQL and return its detected grain (sorted).

    Grain components are concept addresses; these cases are about *which*
    columns get elected, so the default namespace is stripped back off. The
    address spelling itself is pinned in `TestGrainKeyColumns`.
    """
    eng = _duckdb_executor()
    eng.execute_raw_sql(setup_sql)
    datasource, _concepts, _imports, _alt_keys = create_datasource_from_table(
        eng, table, None, root=True
    )
    prefix = f"{DEFAULT_NAMESPACE}."
    return sorted(c.removeprefix(prefix) for c in datasource.grain.components)


class TestGrainSniffingEndToEnd:
    """Whole-pipeline grain assignment over synthetic tables shaped like the
    TPC-DS cases that previously misfired. Guards against assignment regressions
    across sampling, penalty ranking, and full-table verification together."""

    def test_natural_key_beats_temporal_fk(self):
        # cat_returns: both (item_sk, time_sk) and (item_sk, order_number) are
        # truly unique; the temporal surrogate must lose to the order number.
        grain = _ingest_grain(
            """CREATE TABLE cat_returns (
                cr_item_sk INTEGER,
                cr_returned_time_sk INTEGER,
                cr_order_number BIGINT
            );
            INSERT INTO cat_returns VALUES
                (1, 10, 100), (1, 20, 101), (2, 10, 100), (2, 20, 101);""",
            "cat_returns",
        )
        assert grain == ["item_sk", "order_number"]

    def test_decimal_measure_never_grain(self):
        # A unique (order_number, net_paid) combo must lose to (item, order).
        grain = _ingest_grain(
            """CREATE TABLE cat_sales (
                cs_item_sk INTEGER,
                cs_order_number BIGINT,
                cs_net_paid DECIMAL(7, 2)
            );
            INSERT INTO cat_sales VALUES
                (1, 100, 5.50), (1, 101, 5.50), (2, 100, 7.25), (2, 101, 9.00);""",
            "cat_sales",
        )
        assert grain == ["item_sk", "order_number"]

    def test_periodic_snapshot_composite_grain(self):
        # inventory: only (date, item, warehouse) is unique; the low-cardinality
        # quantity measure must stay out of the grain even though it could pad a
        # spuriously-unique combo in a small sample.
        grain = _ingest_grain(
            """CREATE TABLE inventory AS
            SELECT d AS inv_date_sk, it AS inv_item_sk, w AS inv_warehouse_sk,
                   (d * it) % 5 AS inv_quantity_on_hand
            FROM generate_series(1, 10) t1(d),
                 generate_series(1, 10) t2(it),
                 generate_series(1, 3) t3(w);""",
            "inventory",
        )
        assert grain == ["date_sk", "item_sk", "warehouse_sk"]

    def test_dimension_identity_key_over_measure(self):
        # call_center_sk is the table's own identity; an equally-unique measure
        # column must not displace it.
        grain = _ingest_grain(
            """CREATE TABLE call_center (
                cc_call_center_sk INTEGER,
                cc_sq_ft INTEGER
            );
            INSERT INTO call_center VALUES (1, 5000), (2, 6000), (3, 7000);""",
            "call_center",
        )
        assert grain == ["call_center_sk"]

    def test_prefix_stripped_identity_token(self):
        # Every column shares the `r_reason_` prefix, so canonical names collapse
        # to bare `sk`/`id`/`desc`; the surrogate token still wins the grain.
        grain = _ingest_grain(
            """CREATE TABLE reason (
                r_reason_sk INTEGER,
                r_reason_id VARCHAR,
                r_reason_desc VARCHAR
            );
            INSERT INTO reason VALUES (1, 'A', 'x'), (2, 'B', 'x'), (3, 'C', 'x');""",
            "reason",
        )
        assert grain == ["sk"]

    def test_heap_table_no_unique_grain(self):
        grain = _ingest_grain(
            """CREATE TABLE heap (a INTEGER, b INTEGER);
            INSERT INTO heap VALUES (1, 1), (1, 1), (2, 2), (2, 2);""",
            "heap",
        )
        assert grain == []


class TestReservoirSampling:
    """`get_table_sample` must span a physically clustered table, not return a
    head slice (which hides leading grain columns / fakes uniqueness)."""

    def test_sample_spans_clustered_table(self):
        eng = _duckdb_executor()
        # First 10k rows are grp=0, next 10k grp=1; a head LIMIT would see only 0.
        eng.execute_raw_sql("""CREATE TABLE clustered AS
            SELECT CASE WHEN x < 10000 THEN 0 ELSE 1 END AS grp, x AS id
            FROM generate_series(0, 19999) t(x);""")
        sample = eng.generator.get_table_sample(eng, "clustered")
        assert len(sample) == 10000
        assert {row[0] for row in sample} == {0, 1}


class TestEnumFromValues:
    """Test the enum decision logic over a column's distinct values."""

    def test_constrained_string_values(self):
        result = _enum_from_values(DataType.STRING, ["open", "closed"], 10)
        assert isinstance(result, EnumType)
        assert result.type == DataType.STRING
        assert result.values == ["closed", "open"]

    def test_integer_values(self):
        result = _enum_from_values(DataType.INTEGER, [2, 0, 1], 10)
        assert isinstance(result, EnumType)
        assert result.values == [0, 1, 2]

    def test_too_many_values(self):
        vals = [f"v{i}" for i in range(11)]
        assert _enum_from_values(DataType.STRING, vals, 10) is None

    def test_empty_values(self):
        assert _enum_from_values(DataType.STRING, [], 10) is None

    def test_ineligible_base_type(self):
        assert _enum_from_values(DataType.FLOAT, [1.0, 2.0], 10) is None

    def test_long_text_value_rejected(self):
        # A single long free-text value disqualifies the whole column.
        vals = ["short", "x" * (MAX_ENUM_VALUE_LENGTH + 1)]
        assert _enum_from_values(DataType.STRING, vals, 10) is None

    def test_single_value_allowed(self):
        result = _enum_from_values(DataType.STRING, ["only"], 10)
        assert isinstance(result, EnumType)
        assert result.values == ["only"]

    def test_values_sorted_consistently(self):
        result = _enum_from_values(DataType.STRING, ["c", "a", "b"], 10)
        assert result is not None
        assert result.values == ["a", "b", "c"]

    def test_custom_cutoff(self):
        vals = [str(i) for i in range(5)]
        assert _enum_from_values(DataType.STRING, vals, 3) is None
        assert isinstance(_enum_from_values(DataType.STRING, vals, 5), EnumType)


class TestDetectEnumTypes:
    """Test SQL-based enum detection over a live source."""

    def test_detects_over_full_table(self):
        exc = Dialects.DUCK_DB.default_executor()
        exc.execute_raw_sql(
            "CREATE TABLE t AS SELECT i AS id, "
            "['open', 'closed'][i % 2 + 1] AS status FROM range(200) tbl(i)"
        )
        result = detect_enum_types(
            exc, "t", [("id", DataType.INTEGER), ("status", DataType.STRING)]
        )
        assert set(result) == {"status"}
        assert result["status"].values == ["closed", "open"]

    def test_full_table_distinct_not_head_sample(self):
        # Leading rows are uniform but the column is high-cardinality overall;
        # a head-sample heuristic would wrongly promote it to an enum.
        exc = Dialects.DUCK_DB.default_executor()
        exc.execute_raw_sql(
            "CREATE TABLE t AS SELECT "
            "CASE WHEN i < 150 THEN 0 ELSE i END AS v FROM range(300) tbl(i)"
        )
        assert detect_enum_types(exc, "t", [("v", DataType.INTEGER)]) == {}


class TestDetectNullabilityFromSample:
    """Test nullability detection from sample data."""

    def test_column_with_nulls(self):
        """Column with NULL values should be detected as nullable."""
        sample_rows = [(1, "a"), (2, None), (3, "c")]
        assert detect_nullability_from_sample(1, sample_rows) is True

    def test_column_without_nulls(self):
        """Column without NULL values should not be detected as nullable."""
        sample_rows = [(1, "a"), (2, "b"), (3, "c")]
        assert detect_nullability_from_sample(1, sample_rows) is False

    def test_first_column_null(self):
        """Should work for first column."""
        sample_rows = [(None, "a"), (2, "b"), (3, "c")]
        assert detect_nullability_from_sample(0, sample_rows) is True

    def test_last_column_null(self):
        """Should work for last column."""
        sample_rows = [("a", "b", None), ("x", "y", "z")]
        assert detect_nullability_from_sample(2, sample_rows) is True

    def test_all_nulls(self):
        """Column with all NULL values should be nullable."""
        sample_rows = [(1, None), (2, None), (3, None)]
        assert detect_nullability_from_sample(1, sample_rows) is True

    def test_empty_sample(self):
        """Empty sample should return False (not nullable)."""
        sample_rows = []
        assert detect_nullability_from_sample(0, sample_rows) is False

    def test_single_row_with_null(self):
        """Single row with NULL should be detected."""
        sample_rows = [(1, None)]
        assert detect_nullability_from_sample(1, sample_rows) is True

    def test_single_row_without_null(self):
        """Single row without NULL should not be nullable."""
        sample_rows = [(1, "a")]
        assert detect_nullability_from_sample(1, sample_rows) is False


def _make_concept_mapping(col_names: list[str]) -> dict[str, str]:
    """Helper to create concept mapping for tests."""
    return canonicalize_names(col_names)


class TestProcessColumn:
    """Test the _process_column helper function."""

    def test_list_cells_dedupe_for_rich_type_detection(self):
        """A LIST column's sample cells are unhashable; they still dedupe by
        contents on the way to rich-type detection instead of raising."""
        col = _DIALECT.make_table_column("tags", "INTEGER[]", True)
        sample_rows = [([1, 2],), ([1, 2],), (None,), ([3],)]
        concept_mapping = _make_concept_mapping(["tags"])

        concept, _column_assignment, rich_import = _process_column(
            0, col, [], sample_rows, concept_mapping
        )

        assert concept.name == "tags"
        assert rich_import is None

    def test_basic_column_processing(self):
        """Test basic column processing with simple types."""
        col = _DIALECT.make_table_column("user_id", "INTEGER", False)
        grain_components = ["user_id"]
        sample_rows = []
        concept_mapping = _make_concept_mapping(["user_id"])

        concept, column_assignment, rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Check concept
        assert concept.name == "user_id"
        assert concept.datatype == DataType.INTEGER
        assert concept.purpose == Purpose.KEY
        assert concept.modifiers == []
        # Metadata is auto-created but description should be None
        assert concept.metadata.description is None

        # Check column assignment
        assert column_assignment.alias == "user_id"
        assert column_assignment.modifiers == []

        # No rich type
        assert rich_import is None

    def test_property_column(self):
        """Test column that is not in grain (property)."""
        col = _DIALECT.make_table_column("first_name", "VARCHAR(100)", True)
        grain_components = ["user_id"]
        sample_rows = []
        concept_mapping = _make_concept_mapping(["first_name"])

        concept, _column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should be a property, not a key
        assert concept.purpose == Purpose.PROPERTY
        assert concept.name == "first_name"

    def test_nullable_column_from_schema(self):
        """Test nullable column detection from schema."""
        col = _DIALECT.make_table_column("email", "VARCHAR(255)", True)
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["email"])

        concept, column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should be nullable based on schema
        assert Modifier.NULLABLE in concept.modifiers
        assert Modifier.NULLABLE in column_assignment.modifiers

    def test_non_nullable_column_from_schema(self):
        """Test non-nullable column detection from schema."""
        col = _DIALECT.make_table_column("id", "INTEGER", False)
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["id"])

        concept, column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should not be nullable
        assert Modifier.NULLABLE not in concept.modifiers
        assert Modifier.NULLABLE not in column_assignment.modifiers

    def test_nullable_from_sample_data(self):
        """Test nullable detection from sample data."""
        col = _DIALECT.make_table_column("name", "VARCHAR(100)", False)
        grain_components = []
        sample_rows = [("Alice",), (None,), ("Bob",)]
        concept_mapping = _make_concept_mapping(["name"])

        concept, _column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should be nullable based on sample data, overriding schema
        assert Modifier.NULLABLE in concept.modifiers

    def test_non_nullable_from_sample_data(self):
        """Test non-nullable detection from sample data."""
        col = _DIALECT.make_table_column("name", "VARCHAR(100)", True)
        grain_components = []
        sample_rows = [("Alice",), ("Bob",), ("Charlie",)]
        concept_mapping = _make_concept_mapping(["name"])

        concept, _column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should not be nullable based on sample data, overriding schema
        assert Modifier.NULLABLE not in concept.modifiers

    def test_column_with_comment(self):
        """Test column with a comment creates metadata."""
        col = _DIALECT.make_table_column(
            "user_id", "INTEGER", False, "Unique identifier for the user"
        )
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["user_id"])

        concept, _column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should have metadata with description
        assert concept.metadata is not None
        assert concept.metadata.description == "Unique identifier for the user"

    def test_column_with_empty_comment(self):
        """Test column with empty/whitespace comment doesn't create metadata description."""
        col = _DIALECT.make_table_column("user_id", "INTEGER", False, "   ")
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["user_id"])

        concept, _column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should not have description for whitespace comment
        assert concept.metadata.description is None

    def test_rich_type_detection_email(self):
        """Test rich type detection for email."""
        col = _DIALECT.make_table_column("user_email", "VARCHAR(255)", True)
        grain_components = []
        sample_rows = [("a@x.com",), ("b@y.org",)]
        concept_mapping = _make_concept_mapping(["user_email"])

        concept, _column_assignment, rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should detect email rich type
        assert rich_import == "std.net"
        assert hasattr(concept.datatype, "traits")
        assert "email_address" in concept.datatype.traits

    def test_rich_type_detection_currency(self):
        col = _DIALECT.make_table_column("sale_dollars", "DOUBLE", True)
        concept, _column_assignment, rich_import = _process_column(
            0, col, [], [(1.5,), (2.5,)], _make_concept_mapping(["sale_dollars"])
        )
        assert rich_import == "std.currency"
        assert isinstance(concept.datatype, TraitDataType)
        assert concept.datatype.traits == ["usd"]
        assert concept.datatype.type == DataType.DOUBLE

    def test_rich_type_detection_latitude(self):
        """Test rich type detection for latitude."""
        col = _DIALECT.make_table_column("location_lat", "FLOAT", True)
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["location_lat"])

        concept, _column_assignment, rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should detect latitude rich type
        assert rich_import == "std.geography"
        assert hasattr(concept.datatype, "traits")
        assert "latitude" in concept.datatype.traits

    def test_snake_case_normalization(self):
        """Test that column names are normalized to snake_case."""
        col = _DIALECT.make_table_column("UserFirstName", "VARCHAR(100)", True)
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["UserFirstName"])

        concept, column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Concept name should be snake_case
        assert concept.name == "user_first_name"
        # Column assignment alias should preserve original
        assert column_assignment.alias == "UserFirstName"

    def test_column_alias_preserves_original_name(self):
        """Test that column assignment alias preserves original column name."""
        col = _DIALECT.make_table_column("User-ID", "INTEGER", False)
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["User-ID"])

        concept, column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Concept name is normalized
        assert concept.name == "user_id"
        # Alias preserves original
        assert column_assignment.alias == "User-ID"

    def test_minimal_column_tuple(self):
        """Test processing column with minimal information (no nullable/comment)."""
        col = _DIALECT.make_table_column("id", "INT")
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["id"])

        concept, _column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Should default to nullable when not specified
        assert Modifier.NULLABLE in concept.modifiers
        assert concept.metadata.description is None

    def test_enum_type_applied(self):
        """A precomputed enum is applied as the column datatype."""
        col = _DIALECT.make_table_column("status", "VARCHAR", False)
        concept_mapping = _make_concept_mapping(["status"])
        enum = EnumType(type=DataType.STRING, values=["closed", "open"])

        concept, _, rich_import = _process_column(0, col, [], [], concept_mapping, enum)

        assert concept.datatype is enum
        assert rich_import is None

    def test_enum_combined_with_rich_type(self):
        """A column that is both enum-constrained and a rich type whose values
        confirm it gets a trait wrapping the enum, plus the trait's import."""
        col = _DIALECT.make_table_column("user_email", "VARCHAR", False)
        concept_mapping = _make_concept_mapping(["user_email"])
        enum = EnumType(type=DataType.STRING, values=["a@x.com", "b@y.com"])

        concept, _, rich_import = _process_column(0, col, [], [], concept_mapping, enum)

        assert isinstance(concept.datatype, TraitDataType)
        assert isinstance(concept.datatype.type, EnumType)
        assert concept.datatype.type.values == ["a@x.com", "b@y.com"]
        assert "email_address" in concept.datatype.traits
        assert rich_import == "std.net"

    def test_enum_named_like_rich_type_but_values_dont_match(self):
        """A Y/N flag named 'channel_email' is an enum only — the value gate
        keeps it from being misclassified as an email address."""
        col = _DIALECT.make_table_column("channel_email", "VARCHAR", False)
        concept_mapping = _make_concept_mapping(["channel_email"])
        enum = EnumType(type=DataType.STRING, values=["N", "Y"])

        concept, _, rich_import = _process_column(0, col, [], [], concept_mapping, enum)

        assert concept.datatype is enum
        assert rich_import is None


class TestFindCommonPrefix:
    """Test finding common prefix in column names."""

    def test_no_common_prefix(self):
        """No common prefix should return empty string."""
        assert find_common_prefix(["user_id", "email", "name"]) == ""
        assert find_common_prefix(["foo", "bar", "baz"]) == ""

    def test_all_columns_same_prefix(self):
        """All columns with same prefix should return that prefix."""
        assert (
            find_common_prefix(["ss_sold_date_sk", "ss_sold_time_sk", "ss_item_sk"])
            == "ss_"
        )
        assert find_common_prefix(["user_id", "user_name", "user_email"]) == "user_"

    def test_partial_common_prefix(self):
        """Partial common prefix should be detected."""
        assert (
            find_common_prefix(
                ["store_sales_id", "store_sales_date", "store_sales_amount"]
            )
            == "store_sales_"
        )

    def test_empty_list(self):
        """Empty list should return empty string."""
        assert find_common_prefix([]) == ""

    def test_single_item(self):
        """Single item should return empty string."""
        assert find_common_prefix(["user_id"]) == ""

    def test_no_underscore_in_common_part(self):
        """Common part without underscore should not be considered a prefix."""
        assert find_common_prefix(["customer", "custom"]) == ""

    def test_prefix_too_short(self):
        """Prefix that would leave no content should not be used."""
        names = ["s_", "s_"]
        result = find_common_prefix(names)
        # This should return empty because stripping would leave nothing
        assert result == ""

    def test_case_insensitive(self):
        """Prefix detection should be case-insensitive."""
        assert (
            find_common_prefix(["SS_SOLD_DATE_SK", "ss_sold_time_sk", "SS_ITEM_SK"])
            == "ss_"
        )

    def test_multiple_underscores(self):
        """Should find the longest prefix ending with underscore."""
        assert (
            find_common_prefix(["tpc_ds_store_sales_id", "tpc_ds_store_sales_date"])
            == "tpc_ds_store_sales_"
        )


class TestStripCommonPrefix:
    """Test stripping common prefix from column names."""

    def test_strip_simple_prefix(self):
        """Should strip simple common prefix."""
        names = ["ss_sold_date_sk", "ss_sold_time_sk", "ss_item_sk"]
        result = canonicalize_names(names)
        assert result == {
            "ss_sold_date_sk": "sold_date_sk",
            "ss_sold_time_sk": "sold_time_sk",
            "ss_item_sk": "item_sk",
        }

    def test_no_prefix_to_strip(self):
        """When no common prefix, names should remain unchanged."""
        names = ["user_id", "email", "name"]
        result = canonicalize_names(names)
        assert result == {"user_id": "user_id", "email": "email", "name": "name"}

    def test_empty_list(self):
        """Empty list should return empty dict."""
        assert canonicalize_names([]) == {}

    def test_single_item(self):
        """Single item should remain unchanged."""
        result = canonicalize_names(["user_id"])
        assert result == {"user_id": "user_id"}

    def test_preserves_case_in_output(self):
        """Should normalize to snake_case in the stripped output."""
        names = ["SS_SOLD_DATE_SK", "SS_SOLD_TIME_SK", "SS_ITEM_SK"]
        result = canonicalize_names(names)
        assert result == {
            "SS_SOLD_DATE_SK": "sold_date_sk",
            "SS_SOLD_TIME_SK": "sold_time_sk",
            "SS_ITEM_SK": "item_sk",
        }

    def test_complex_prefix(self):
        """Should handle complex multi-level prefixes."""
        names = ["store_sales_id", "store_sales_date", "store_sales_amount"]
        result = canonicalize_names(names)
        assert result == {
            "store_sales_id": "id",
            "store_sales_date": "date",
            "store_sales_amount": "amount",
        }


class TestProcessColumnWithPrefixStripping:
    """Test _process_column with prefix stripping."""

    def test_column_with_prefix_mapping(self):
        """Test that prefix mapping is applied to concept names."""
        col = _DIALECT.make_table_column("ss_sold_date_sk", "INTEGER", False)
        grain_components = []
        sample_rows = []
        prefix_mapping = {"ss_sold_date_sk": "sold_date_sk"}

        concept, column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, prefix_mapping
        )

        # Concept name should have prefix stripped
        assert concept.name == "sold_date_sk"
        # Column assignment alias should preserve original name
        assert column_assignment.alias == "ss_sold_date_sk"

    def test_column_without_prefix_mapping(self):
        """Test that columns work without prefix mapping."""
        col = _DIALECT.make_table_column("user_id", "INTEGER", False)
        grain_components = []
        sample_rows = []
        concept_mapping = _make_concept_mapping(["user_id"])

        concept, column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, concept_mapping
        )

        # Concept name should be normalized without stripping
        assert concept.name == "user_id"
        assert column_assignment.alias == "user_id"

    def test_column_with_empty_prefix_mapping(self):
        """Test column with empty prefix mapping dict."""
        col = _DIALECT.make_table_column("user_id", "INTEGER", False)
        grain_components = []
        sample_rows = []
        prefix_mapping = _make_concept_mapping(["user_id"])

        concept, column_assignment, _rich_import = _process_column(
            0, col, grain_components, sample_rows, prefix_mapping
        )

        # Should work normally
        assert concept.name == "user_id"
        assert column_assignment.alias == "user_id"


class TestFileSourceDetection:
    """Detection helpers for distinguishing file paths from table names."""

    def test_local_csv_is_file(self):
        from trilogy.scripts.ingest import _looks_like_file_source

        assert _looks_like_file_source("data.csv")
        assert _looks_like_file_source("/abs/path/foo.parquet")
        assert _looks_like_file_source("./relative/x.tsv")

    def test_url_is_file(self):
        from trilogy.scripts.ingest import _looks_like_file_source

        assert _looks_like_file_source("https://example.com/data.csv")
        assert _looks_like_file_source("gs://bucket/x.parquet")
        assert _looks_like_file_source("s3://bucket/x.tsv")

    def test_table_name_is_not_file(self):
        from trilogy.scripts.ingest import _looks_like_file_source

        assert not _looks_like_file_source("users")
        assert not _looks_like_file_source("schema.users")
        assert not _looks_like_file_source("users_with_pk")

    def test_unsupported_extension_is_not_file(self):
        from trilogy.scripts.ingest import _looks_like_file_source

        # JSON isn't supported by the trilogy `file` grammar today
        assert not _looks_like_file_source("data.json")
        assert not _looks_like_file_source("foo.txt")

    def test_datasource_name_from_path(self):
        from trilogy.scripts.ingest import _datasource_name_from_path

        assert _datasource_name_from_path("/a/b/sales.csv") == "sales"
        assert _datasource_name_from_path("UserData.parquet") == "user_data"
        assert _datasource_name_from_path("https://x.com/data.csv?token=abc") == "data"

    def test_datasource_name_falls_back_to_source_when_blank(self):
        from trilogy.scripts.ingest import _datasource_name_from_path

        # When canonicalization strips everything we still emit a usable identifier.
        assert _datasource_name_from_path("___.csv") == "source"
        assert _datasource_name_from_path("@@@@.csv") == "source"


class TestResolveFileSource:
    """`_resolve_file_source` decides URL passthrough vs. local-path resolution."""

    def test_unsupported_extension_raises(self):
        from trilogy.scripts.ingest import _resolve_file_source

        with pytest.raises(ValueError, match="Unsupported file extension"):
            _resolve_file_source("/tmp/data.json")

    def test_url_passes_through_unchanged(self):
        from trilogy.core.enums import AddressType
        from trilogy.scripts.ingest import _resolve_file_source

        url = "https://example.com/data.parquet"
        loc, addr_type = _resolve_file_source(url)
        assert loc == url
        assert addr_type == AddressType.PARQUET

    def test_glob_passes_through_unchanged(self):
        from trilogy.core.enums import AddressType
        from trilogy.scripts.ingest import _resolve_file_source

        glob = "/tmp/data/*.csv"
        loc, addr_type = _resolve_file_source(glob)
        assert loc == glob
        assert addr_type == AddressType.CSV

    def test_local_path_is_resolved_absolute(self):
        from trilogy.scripts.ingest import _resolve_file_source

        loc, _ = _resolve_file_source("./relative.csv")
        assert Path(loc).is_absolute()


class TestFileIntrospectionSource:
    """`file_introspection_source` builds the read_* SQL fragment."""

    def test_csv_uses_read_csv_auto(self):
        from trilogy.core.enums import AddressType
        from trilogy.scripts.ingest_helpers.introspection import (
            file_introspection_source,
        )

        assert file_introspection_source("/a/b.csv", AddressType.CSV) == (
            "read_csv_auto('/a/b.csv')"
        )

    def test_tsv_uses_tab_delimiter(self):
        from trilogy.core.enums import AddressType
        from trilogy.scripts.ingest_helpers.introspection import (
            file_introspection_source,
        )

        sql = file_introspection_source("/a/b.tsv", AddressType.TSV)
        assert sql.startswith("read_csv_auto(")
        assert "delim='\\t'" in sql

    def test_parquet_uses_read_parquet(self):
        from trilogy.core.enums import AddressType
        from trilogy.scripts.ingest_helpers.introspection import (
            file_introspection_source,
        )

        assert file_introspection_source("/a/b.parquet", AddressType.PARQUET) == (
            "read_parquet('/a/b.parquet')"
        )

    def test_unsupported_addr_type_raises(self):
        from trilogy.core.enums import AddressType
        from trilogy.scripts.ingest_helpers.introspection import (
            file_introspection_source,
        )

        with pytest.raises(ValueError, match="Unsupported file address type"):
            file_introspection_source("/a/b", AddressType.QUERY)

    def test_single_quote_in_path_is_escaped(self):
        from trilogy.core.enums import AddressType
        from trilogy.scripts.ingest_helpers.introspection import (
            file_introspection_source,
        )

        # SQL injection guard: path with a literal apostrophe must be escaped.
        sql = file_introspection_source("/a/b's.csv", AddressType.CSV)
        assert sql == "read_csv_auto('/a/b''s.csv')"


class TestMaybeLoadHttpfs:
    """`_maybe_load_httpfs` only fires for remote URLs."""

    def test_local_path_skipped(self):
        from trilogy.scripts.ingest import _maybe_load_httpfs

        # No exec calls expected — pass a sentinel that would error if used.
        class Boom:
            def execute_raw_sql(self, *a, **kw):
                raise AssertionError("should not call execute_raw_sql for local path")

        _maybe_load_httpfs(Boom(), "/tmp/data.csv")  # type: ignore[arg-type]

    def test_remote_url_loads_extension(self):
        from trilogy.scripts.ingest import _maybe_load_httpfs

        calls: list[str] = []

        class Recorder:
            def execute_raw_sql(self, sql: str):
                calls.append(sql)

        _maybe_load_httpfs(Recorder(), "https://example.com/x.csv")  # type: ignore[arg-type]
        assert any("httpfs" in s.lower() for s in calls)

    def test_remote_url_swallows_install_error(self):
        from trilogy.scripts.ingest import _maybe_load_httpfs

        class Failing:
            def execute_raw_sql(self, sql: str):
                raise RuntimeError("network down")

        # Should warn but not raise.
        _maybe_load_httpfs(Failing(), "gs://bucket/x.parquet")  # type: ignore[arg-type]


def test_ingest_heap_csv_no_unique_grain():
    """A CSV with no unique columns falls back to a grainless datasource."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "events.csv"
        # Every row identical → no unique key combination
        csv_path.write_text(
            "event_type,event_value\n" "click,1\n" "click,1\n" "click,1\n" "click,1\n"
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(cli, ["ingest", str(csv_path), "--output", str(out_dir)])
        if result.exception:
            raise result.exception
        assert result.exit_code == 0
        assert "No primary key or unique grain" in result.output
        content = (out_dir / "events.preql").read_text()
        # No grain clause emitted
        assert "grain (" not in content


def test_ingest_name_with_multiple_sources_rejected():
    """--name only makes sense when ingesting a single source."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv1 = tmppath / "a.csv"
        csv1.write_text("id\n1\n")
        csv2 = tmppath / "b.csv"
        csv2.write_text("id\n2\n")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                f"{csv1},{csv2}",
                "--output",
                str(tmppath / "raw"),
                "--name",
                "merged",
            ],
        )
        assert result.exit_code == 1
        assert "--name can only be set" in result.output


def test_ingest_env_parse_error():
    """--env with bad input fails fast with a clear error."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "x.csv"
        csv_path.write_text("a\n1\n")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                str(csv_path),
                "--output",
                str(tmppath / "raw"),
                # Path that doesn't exist and isn't KEY=VALUE → ValueError
                "--env",
                "/nonexistent/path/that/does/not/exist",
            ],
        )
        assert result.exit_code == 1


def test_ingest_table_name_override():
    """--name applied to a table source renames the generated datasource."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        setup_sql = tmppath / "setup.sql"
        setup_sql.write_text(
            "CREATE TABLE raw_users (id INTEGER PRIMARY KEY, email VARCHAR);\n"
            "INSERT INTO raw_users VALUES (1,'a@x.com');"
        )
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(
            '[engine]\ndialect = "duckdb"\n\n'
            f'[setup]\nsql = ["{setup_sql.as_posix()}"]\n'
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "raw_users",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
                "--name",
                "users",
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0
        assert (out_dir / "users.preql").exists()
        assert not (out_dir / "raw_users.preql").exists()


def test_ingest_table_with_fk_to_other_table():
    """FK relationships are written into the dependent table's preql."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        setup_sql = tmppath / "setup.sql"
        setup_sql.write_text(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR);\n"
            "CREATE TABLE orders (\n"
            "  order_id INTEGER PRIMARY KEY,\n"
            "  customer_id INTEGER,\n"
            "  total DOUBLE\n"
            ");\n"
            "INSERT INTO customers VALUES (1,'alice'),(2,'bob');\n"
            "INSERT INTO orders VALUES (10,1,99.5),(11,2,42.0);"
        )
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(
            '[engine]\ndialect = "duckdb"\n\n'
            f'[setup]\nsql = ["{setup_sql.as_posix()}"]\n'
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "customers,orders",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
                "--fks",
                "orders.customer_id:customers.id",
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0
        assert "Processing foreign key relationships" in result.output
        assert (out_dir / "orders.preql").exists()
        assert (out_dir / "customers.preql").exists()


def test_ingest_no_dialect_no_files_fails_fast():
    """Without dialect or file sources we need a dialect — error out."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        # trilogy.toml without an engine section
        config_file = tmppath / "trilogy.toml"
        config_file.write_text("[setup]\nsql = []\n")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "some_table",
                "--config",
                str(config_file),
                "--output",
                str(tmppath / "raw"),
            ],
        )
        assert result.exit_code == 1
        assert "No dialect specified" in result.output


def test_ingest_failure_recovers_for_subsequent_sources():
    """A failed source rolls back the transaction; later sources still succeed."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        good = tmppath / "good.csv"
        good.write_text("id,name\n1,alice\n2,bob\n")
        # Path that does not exist on disk → DuckDB IO Error → rollback
        bad = tmppath / "missing.csv"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                f"{bad},{good}",
                "--output",
                str(tmppath / "raw"),
            ],
        )
        # Exit 0 because at least one source succeeded.
        assert result.exit_code == 0
        assert (tmppath / "raw" / "good.preql").exists()
        assert "Failed to ingest" in result.output


def test_ingest_debug_traceback_for_file_failure():
    """--debug on a file failure prints a traceback."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "--debug",
                "ingest",
                str(tmppath / "missing.csv"),
                "--output",
                str(tmppath / "raw"),
            ],
        )
        assert result.exit_code == 1
        assert "Traceback" in result.output


class TestIngestSummaryRow:
    """The typed summary record exposed for display."""

    def test_ok_status(self):
        from trilogy.scripts.ingest import IngestSummaryRow

        row = IngestSummaryRow(
            source="x.csv", output="raw/x.preql", columns="3", grain="id", status="ok"
        )
        assert row.ok

    def test_failure_status(self):
        from trilogy.scripts.ingest import IngestSummaryRow

        row = IngestSummaryRow(
            source="x.csv",
            output="-",
            columns="-",
            grain="-",
            status="failed: OperationalError",
        )
        assert not row.ok


def test_ingest_local_csv_file():
    """End-to-end ingest of a local CSV without a configured trilogy.toml."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "orders.csv"
        # Distinct, high-cardinality emails so the column stays a rich type
        # rather than being promoted to an enum.
        rows = "\n".join(f"{i},user{i}@test.com,{i * 10}.50" for i in range(1, 16))
        csv_path.write_text(f"order_id,customer_email,total\n{rows}\n")
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            ["ingest", str(csv_path), "--output", str(out_dir)],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        out_file = out_dir / "orders.preql"
        assert out_file.exists()
        content = out_file.read_text()
        assert "order_id" in content
        assert "customer_email" in content
        # File address syntax must use backticks (round-trips with the parser)
        assert "file `" in content
        assert content.rstrip().endswith("`;") or "`;" in content
        # Email rich type detected
        assert "email_address" in content


def test_import_alias_ingests_local_csv_file():
    """`trilogy import` is the same command as `trilogy ingest`."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "orders.csv"
        rows = "\n".join(f"{i},{i * 10}.50" for i in range(1, 16))
        csv_path.write_text(f"order_id,total\n{rows}\n")
        out_dir = tmppath / "raw"

        result = CliRunner().invoke(
            cli,
            ["import", str(csv_path), "--output", str(out_dir)],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0
        assert (out_dir / "orders.preql").exists()


def test_ingest_local_parquet_file():
    """Ingest a local parquet file via DuckDB."""
    import tempfile

    duckdb = pytest.importorskip("duckdb")

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        parquet_path = tmppath / "events.parquet"
        conn = duckdb.connect()
        conn.execute(
            "COPY (SELECT 1 AS event_id, 'login' AS event_type, "
            "TIMESTAMP '2024-01-01 00:00:00' AS event_ts UNION ALL "
            "SELECT 2, 'click', TIMESTAMP '2024-01-01 00:01:00') "
            f"TO '{parquet_path.as_posix()}' (FORMAT PARQUET)"
        )
        conn.close()
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            ["ingest", str(parquet_path), "--output", str(out_dir)],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        out_file = out_dir / "events.preql"
        assert out_file.exists()
        content = out_file.read_text()
        assert "event_id" in content
        assert "event_type" in content
        assert "file `" in content


def test_ingest_file_with_name_override():
    """--name renames the generated datasource."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "data.csv"
        csv_path.write_text("id,name\n1,alice\n2,bob\n")
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                str(csv_path),
                "--output",
                str(out_dir),
                "--name",
                "customers",
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0
        assert (out_dir / "customers.preql").exists()
        assert not (out_dir / "data.preql").exists()


def test_ingest_mixed_table_and_file_under_duckdb():
    """DuckDB can introspect both tables and files in one call."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "events.csv"
        csv_path.write_text("event_id,event_type\n1,click\n2,view\n")
        setup_sql = tmppath / "setup.sql"
        setup_sql.write_text(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR);\n"
            "INSERT INTO customers VALUES (1,'alice'),(2,'bob');"
        )
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(
            '[engine]\ndialect = "duckdb"\n\n'
            f'[setup]\nsql = ["{setup_sql.as_posix()}"]\n'
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                f"customers,{csv_path}",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0
        assert (out_dir / "customers.preql").exists()
        assert (out_dir / "events.preql").exists()
        # Table source uses `address …`; file source uses `file `…``.
        assert "address customers" in (out_dir / "customers.preql").read_text()
        assert "file `" in (out_dir / "events.preql").read_text()


def test_ingest_file_with_non_duckdb_dialect_rejected():
    """File ingest requires duckdb; other dialects fail fast."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "x.csv"
        csv_path.write_text("a,b\n1,2\n")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                str(csv_path),
                "snowflake",
                "--output",
                str(tmppath / "raw"),
            ],
        )
        assert result.exit_code == 1
        assert "duckdb" in result.output.lower()


def test_ingest_file_round_trips_through_parser():
    """The generated .preql for a file source must reparse cleanly."""
    import tempfile

    from trilogy.parsing.parse_engine_v2 import parse_text

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "round.csv"
        csv_path.write_text("id,name\n1,alice\n2,bob\n")
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            ["ingest", str(csv_path), "--output", str(out_dir)],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        content = (out_dir / "round.preql").read_text()
        # Must reparse without error - guards the renderer fix.
        _env, stmts = parse_text(content)
        from trilogy.core.models.datasource.address import Address as ParsedAddress
        from trilogy.core.models.datasource.datasource import (
            Datasource as ParsedDatasource,
        )

        ds = next(s for s in stmts if isinstance(s, ParsedDatasource))
        assert isinstance(ds.address, ParsedAddress)
        assert ds.address.location.endswith("round.csv")


def test_ingest_csv_detects_enum_and_round_trips():
    """A low-cardinality column is ingested as an enum and the .preql reparses."""
    import tempfile

    from trilogy.parsing.parse_engine_v2 import parse_text

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "tickets.csv"
        statuses = ["open", "closed", "pending"]
        lines = ["ticket_id,status"] + [f"{i},{statuses[i % 3]}" for i in range(30)]
        csv_path.write_text("\n".join(lines) + "\n")
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            ["ingest", str(csv_path), "--output", str(out_dir)],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        content = (out_dir / "tickets.preql").read_text()
        assert "enum<string>[" in content

        env, _ = parse_text(content)
        concept = env.concepts["local.status"]
        assert isinstance(concept.datatype, EnumType)
        assert set(concept.datatype.values) == {"open", "closed", "pending"}


def test_ingest_csv_enum_with_rich_trait_round_trips():
    """A column that is both enum-constrained and a rich type renders as
    enum<...>[...]::trait and reparses into a TraitDataType wrapping the enum."""
    import tempfile

    from trilogy.parsing.parse_engine_v2 import parse_text

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_path = tmppath / "contacts.csv"
        # `email` matches the email rich type; only 2 distinct values -> also enum.
        lines = ["id,email"] + [
            f"{i},{'a@x.com' if i % 2 else 'b@x.com'}" for i in range(30)
        ]
        csv_path.write_text("\n".join(lines) + "\n")
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(cli, ["ingest", str(csv_path), "--output", str(out_dir)])
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        content = (out_dir / "contacts.preql").read_text()
        assert "enum<string>[" in content
        assert "::email_address" in content

        env, _ = parse_text(content)
        datatype = env.concepts["local.email"].datatype
        assert isinstance(datatype, TraitDataType)
        assert isinstance(datatype.type, EnumType)
        assert datatype.type.values == ["a@x.com", "b@x.com"]
        assert "email_address" in datatype.traits


def test_ingest_groups_properties_declaration():
    """Properties sharing a grain key render as one grouped declaration."""
    import tempfile

    from trilogy.parsing.parse_engine_v2 import parse_text

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        setup_sql = tmppath / "setup.sql"
        setup_sql.write_text(
            "CREATE TABLE customer_demographics (\n"
            "  cd_demo_sk INTEGER PRIMARY KEY,\n"
            "  cd_gender VARCHAR,\n"
            "  cd_marital_status VARCHAR,\n"
            "  cd_purchase_estimate INTEGER\n"
            ");\n"
            "INSERT INTO customer_demographics VALUES "
            "(1,'M','S',5000),(2,'F','M',3000);"
        )
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(
            '[engine]\ndialect = "duckdb"\n\n'
            f'[setup]\nsql = ["{setup_sql.as_posix()}"]\n'
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "customer_demographics",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        content = (out_dir / "customer_demographics.preql").read_text()
        assert "properties demo_sk (" in content
        assert content.count("property ") == 0

        env, _ = parse_text(content)
        for name in ("gender", "marital_status", "purchase_estimate"):
            assert env.concepts[f"local.{name}"].purpose == Purpose.PROPERTY


def test_ingest_single_property_not_grouped():
    """A lone property stays an individual declaration, not a grouped block."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        setup_sql = tmppath / "setup.sql"
        setup_sql.write_text(
            "CREATE TABLE solo (id INTEGER PRIMARY KEY, name VARCHAR);\n"
            "INSERT INTO solo VALUES (1,'a'),(2,'b');"
        )
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(
            '[engine]\ndialect = "duckdb"\n\n'
            f'[setup]\nsql = ["{setup_sql.as_posix()}"]\n'
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "solo",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        content = (out_dir / "solo.preql").read_text()
        assert "properties " not in content
        assert "property id.name" in content


def test_parse_foreign_keys():
    """Test parsing of foreign key specifications."""
    # Single FK
    fk_str = "store_sales.ss_customer_sk:customer.c_customer_sk"
    result = parse_foreign_keys(fk_str)
    assert result == {
        "store_sales": {
            "ss_customer_sk": FKBinding("customer.c_customer_sk", partial=True)
        }
    }

    # Multiple FKs
    fk_str = "store_sales.ss_customer_sk:customer.c_customer_sk,store_sales.ss_item_sk:item.i_item_sk"
    result = parse_foreign_keys(fk_str)
    assert result == {
        "store_sales": {
            "ss_customer_sk": FKBinding("customer.c_customer_sk", partial=True),
            "ss_item_sk": FKBinding("item.i_item_sk", partial=True),
        }
    }

    # Empty string
    result = parse_foreign_keys("")
    assert result == {}

    # None
    result = parse_foreign_keys(None)
    assert result == {}


def test_ingest_dry_run_writes_nothing(tmp_path):
    csv = tmp_path / "batting.csv"
    csv.write_text("player_id,hits\np1,10\np2,20\n", newline="\n")
    out_dir = tmp_path / "raw"

    runner = CliRunner()
    result = runner.invoke(
        cli, ["ingest", csv.as_posix(), "--output", str(out_dir), "--dry-run"]
    )
    if result.exception:
        raise result.exception
    assert result.exit_code == 0
    assert "would be written" in result.output
    assert not out_dir.exists(), "dry run must not create the output directory"


def test_ingest_dry_run_reports_success_not_failure(tmp_path):
    """A dry-run row is a successful introspection, so the summary must not
    read 0/1 ok and the command must not exit 1."""
    csv = tmp_path / "batting.csv"
    csv.write_text("player_id,hits\np1,10\n", newline="\n")

    runner = CliRunner()
    result = runner.invoke(
        cli,
        ["ingest", csv.as_posix(), "--output", str(tmp_path / "raw"), "-n"],
    )
    assert result.exit_code == 0
    assert "0/1 ok" not in result.output


def _record(name: str, columns: list[tuple[str, Purpose]]) -> IngestRecord:
    concepts = [
        Concept(name=col.lower(), datatype="int", purpose=purpose)
        for col, purpose in columns
    ]
    datasource = Datasource(
        name=name,
        columns=[
            ColumnAssignment(alias=col, concept=c)
            for (col, _), c in zip(columns, concepts)
        ],
        address=Address(location=name),
    )
    return IngestRecord(
        source=name,
        datasource=datasource,
        concepts=concepts,
        required_imports=set(),
        script=[Comment(text=f"# Datasource ingested from {name}")],
        alternate_keys=[],
    )


def test_header_names_grain_properties_and_links():
    rec = _record(
        "Policy_Amount",
        [
            ("Policy_Amount_Identifier", Purpose.KEY),
            ("Policy_Identifier", Purpose.PROPERTY),
            ("Policy_Amount", Purpose.PROPERTY),
        ],
    )
    bindings = {
        "Policy_Identifier": FKBinding("Policy.Policy_Identifier", partial=False)
    }
    lines = [c.text for c in _describe_ingested(rec, bindings, ["Premium"])]
    assert lines == [
        "# Grain: policy_amount_identifier. Properties: policy_amount.",
        "# Imports: Policy via Policy_Identifier.",
        "# Referenced by: Premium.",
    ]


def test_header_flags_key_only_table():
    rec = _record("Premium", [("Policy_Amount_Identifier", Purpose.KEY)])
    lines = [c.text for c in _describe_ingested(rec, {}, [])]
    assert lines == [
        "# Grain: policy_amount_identifier. Key-only table: no columns beyond its key."
    ]


def test_header_uses_role_alias_and_caps_properties():
    columns = [("Id", Purpose.KEY)] + [(f"C{i}", Purpose.PROPERTY) for i in range(14)]
    columns.append(("Ship_Date", Purpose.PROPERTY))
    rec = _record("Orders", columns)
    bindings = {"Ship_Date": FKBinding("Date.Date_Id@ship", partial=True)}
    lines = [c.text for c in _describe_ingested(rec, bindings, [])]
    assert lines[0].endswith("c10, c11, +2 more.")
    assert lines[1] == "# Imports: ship via Ship_Date."


def test_header_lists_several_imports_one_per_line():
    rec = _record(
        "Orders",
        [
            ("Id", Purpose.KEY),
            ("Ship_Date", Purpose.PROPERTY),
            ("Item", Purpose.PROPERTY),
        ],
    )
    bindings = {
        "Ship_Date": FKBinding("Date.Date_Id@ship", partial=True),
        "Item": FKBinding("Item.Item_Id", partial=False),
    }
    lines = [c.text for c in _describe_ingested(rec, bindings, [])]
    assert lines[1:] == ["# Imports:", "#   Item via Item,", "#   ship via Ship_Date."]


@pytest.mark.parametrize(
    "datatype", [DataType.FLOAT, DataType.DOUBLE, DataType.NUMERIC]
)
def test_coordinates_detected_for_fractional_types(datatype: DataType):
    assert detect_rich_type("latitude", datatype) == ("std.geography", "latitude")
    assert detect_rich_type("lon", datatype) == ("std.geography", "longitude")
