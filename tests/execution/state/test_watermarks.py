from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from sqlalchemy.exc import ProgrammingError

from trilogy import Dialects, Executor
from trilogy.core.models.datasource.freshness import (
    UpdateKey,
    UpdateKeys,
    UpdateKeyType,
)
from trilogy.execution.state import BaseStateStore
from trilogy.execution.state.exceptions import (
    is_corrupt_source_error,
    is_missing_source_error,
    is_schema_mismatch_error,
)
from trilogy.execution.state.state_store import UNREADABLE_SOURCE_REASON
from trilogy.execution.state.watermarks import (
    _compare_watermark_values,
    _execute_raw_sql_scalar,
    get_concept_max_watermark_abstract,
    get_concept_max_watermarks,
    get_freshness_watermarks,
    get_incremental_key_watermarks,
    get_last_update_time_watermarks,
    get_unique_key_hash_watermarks,
    is_missing_local_file,
    run_freshness_probe,
)


class TestCompareWatermarkValues:
    """Tests for _compare_watermark_values function."""

    @pytest.mark.parametrize(
        "a,b,expected",
        [
            (1, 2, -1),
            (2, 1, 1),
            (5, 5, 0),
            (0, 0, 0),
            (-1, 1, -1),
            (100, 50, 1),
        ],
    )
    def test_same_type_int(self, a: int, b: int, expected: int) -> None:
        assert _compare_watermark_values(a, b) == expected

    @pytest.mark.parametrize(
        "a,b,expected",
        [
            (1.0, 2.0, -1),
            (2.5, 1.5, 1),
            (3.14, 3.14, 0),
            (0.0, 0.0, 0),
            (-1.5, 1.5, -1),
        ],
    )
    def test_same_type_float(self, a: float, b: float, expected: int) -> None:
        assert _compare_watermark_values(a, b) == expected

    @pytest.mark.parametrize(
        "a,b,expected",
        [
            ("apple", "banana", -1),
            ("zebra", "apple", 1),
            ("same", "same", 0),
            ("", "", 0),
            ("a", "b", -1),
        ],
    )
    def test_same_type_string(self, a: str, b: str, expected: int) -> None:
        assert _compare_watermark_values(a, b) == expected

    @pytest.mark.parametrize(
        "a,b,expected",
        [
            (date(2024, 1, 1), date(2024, 1, 2), -1),
            (date(2024, 12, 31), date(2024, 1, 1), 1),
            (date(2024, 6, 15), date(2024, 6, 15), 0),
        ],
    )
    def test_same_type_date(self, a: date, b: date, expected: int) -> None:
        assert _compare_watermark_values(a, b) == expected

    def test_different_types_int_string(self) -> None:
        # "1" < "2" as strings
        assert _compare_watermark_values(1, "2") == -1
        assert _compare_watermark_values("1", 2) == -1
        # "2" > "1" as strings
        assert _compare_watermark_values(2, "1") == 1
        assert _compare_watermark_values("2", 1) == 1
        # "1" == "1" as strings
        assert _compare_watermark_values(1, "1") == 0
        assert _compare_watermark_values("1", 1) == 0

    def test_different_types_int_float(self) -> None:
        assert _compare_watermark_values(1, 1.0) == 0
        assert _compare_watermark_values(9, 10.0) == -1

    def test_different_types_date_string(self) -> None:
        d = date(2024, 1, 15)
        # String representation is "2024-01-15"
        assert _compare_watermark_values(d, "2024-01-15") == 0
        assert _compare_watermark_values(d, "2024-01-16") == -1
        assert _compare_watermark_values(d, "2024-01-14") == 1


class TestIsMissingSourceError:
    """Tests for is_missing_source_error function."""

    class MockDialect:
        TABLE_NOT_FOUND_PATTERN = "Catalog Error: Table with name"
        HTTP_NOT_FOUND_PATTERN = "HTTP 404"

    class MockDialectNoPatterns:
        TABLE_NOT_FOUND_PATTERN = None
        HTTP_NOT_FOUND_PATTERN = None

    def test_table_not_found_programming_error(self) -> None:
        exc = ProgrammingError(
            "stmt", {}, Exception("Catalog Error: Table with name foo")
        )
        assert is_missing_source_error(exc, self.MockDialect()) is True

    def test_http_404_error(self) -> None:
        exc = Exception("HTTP 404: Not Found")
        assert is_missing_source_error(exc, self.MockDialect()) is True

    def test_unrelated_programming_error(self) -> None:
        exc = ProgrammingError("stmt", {}, Exception("Some other error"))
        assert is_missing_source_error(exc, self.MockDialect()) is False

    def test_unrelated_exception(self) -> None:
        exc = Exception("Random error")
        assert is_missing_source_error(exc, self.MockDialect()) is False

    def test_no_patterns_configured(self) -> None:
        exc = ProgrammingError(
            "stmt", {}, Exception("Catalog Error: Table with name foo")
        )
        assert is_missing_source_error(exc, self.MockDialectNoPatterns()) is False

        exc2 = Exception("HTTP 404: Not Found")
        assert is_missing_source_error(exc2, self.MockDialectNoPatterns()) is False


class TestDuckDBMissingSourcePatterns:
    """Driver wording for a remote 404 changed in duckdb 1.5; both must match."""

    @pytest.mark.parametrize(
        "message",
        [
            'HTTP Error: Unable to connect to URL "https://x/y.parquet": 404 (Not Found)',
            "HTTP Error: HTTP GET error on 'https://x/y.parquet' (HTTP 404 Not Found)",
        ],
    )
    def test_http_404_wordings(self, message: str) -> None:
        dialect = Dialects.DUCK_DB.default_renderer()
        assert is_missing_source_error(Exception(message), dialect) is True
        assert (
            is_missing_source_error(
                ProgrammingError("stmt", {}, Exception(message)), dialect
            )
            is True
        )

    def test_other_http_status_not_suppressed(self) -> None:
        exc = Exception(
            "HTTP Error: HTTP GET error on 'https://x/404/y.parquet' (HTTP 403 Forbidden)"
        )
        assert (
            is_missing_source_error(exc, Dialects.DUCK_DB.default_renderer()) is False
        )

    def test_table_not_found(self) -> None:
        exc = ProgrammingError(
            "stmt", {}, Exception("Catalog Error: Table with name foo does not exist!")
        )
        assert is_missing_source_error(exc, Dialects.DUCK_DB.default_renderer()) is True


_PUBLISHED = "https://storage.googleapis.com/b/full_tree_info_v2.parquet"

#: Every way duckdb reports a parquet whose bytes it cannot parse. The first is
#: the reported one: a publish died mid-upload, leaving an object at the address
#: with no footer, and every probe against it aborted the run.
CORRUPT_PARQUET_WORDINGS = [
    (
        "Invalid Input Error: No magic bytes found at end of file"
        f" '{_PUBLISHED}?cache_bust=478163328'"
    ),
    f"Invalid Input Error: File '{_PUBLISHED}' too small to be a Parquet file",
    "TProtocolException: Invalid data",
]


class TestDuckDBCorruptSourcePatterns:
    @pytest.mark.parametrize("message", CORRUPT_PARQUET_WORDINGS)
    def test_corrupt_wordings(self, message: str) -> None:
        dialect = Dialects.DUCK_DB.default_renderer()
        assert is_corrupt_source_error(Exception(message), dialect) is True
        assert (
            is_corrupt_source_error(
                ProgrammingError("stmt", {}, Exception(message)), dialect
            )
            is True
        )

    @pytest.mark.parametrize("message", CORRUPT_PARQUET_WORDINGS)
    def test_corrupt_is_not_missing(self, message: str) -> None:
        """Separate verdicts: a missing file is the normal pre-build state, an
        unparseable one is an anomaly the probe reports."""
        dialect = Dialects.DUCK_DB.default_renderer()
        assert is_missing_source_error(Exception(message), dialect) is False

    @pytest.mark.parametrize(
        "message",
        [
            "HTTP Error: HTTP GET error on 'https://x/y.parquet' (HTTP 404 Not Found)",
            "Catalog Error: Table with name foo does not exist!",
            "Out of Memory Error: failed to allocate block of 262144 bytes",
        ],
    )
    def test_other_failures_are_not_corruption(self, message: str) -> None:
        dialect = Dialects.DUCK_DB.default_renderer()
        assert is_corrupt_source_error(Exception(message), dialect) is False


class StubProbeExecutor:
    """Only what _execute_raw_sql_scalar touches."""

    def __init__(self, dialect, error: Exception):
        self.generator = dialect
        self.connection = self
        self._error = error

    def execute_raw_sql(self, query: str):
        raise self._error

    def rollback(self) -> None:
        return None


#: (dialect, missing-column wordings, missing-source wordings, must-still-raise).
#: A probe naming a column the physical table lacks has to read as stale, or a
#: model change that outruns the warehouse fails the run instead of rebuilding.
PROBE_ERROR_CASES = [
    (
        Dialects.BIGQUERY,
        [
            "400 Unrecognized name: updated_at at [1:12]",
            "400 Name updated_at not found inside base at [1:12]",
        ],
        [
            "404 Not found: Table proj:ds.orders was not found in location US",
            "404 Not found: Dataset proj:ds was not found in location US",
        ],
        [
            "403 Access Denied: Table proj:ds.orders: User does not have permission",
            "400 Syntax error: Unexpected keyword SELECT at [1:20]",
            "403 Quota exceeded: Your project exceeded quota for free query bytes",
            "404 Not found: Job proj:US.job_abc123",
        ],
    ),
    (
        Dialects.POSTGRES,
        [
            'column "updated_at" does not exist',
            "column base.updated_at does not exist",
        ],
        [
            'relation "orders" does not exist',
            'schema "analytics" does not exist',
        ],
        [
            'type "geography" does not exist',
            "function max(text) does not exist",
            "permission denied for table orders",
            'syntax error at or near "SELECT"',
        ],
    ),
    (
        Dialects.SQL_SERVER,
        ["[42S22] [SQL Server]Invalid column name 'updated_at'. (207)"],
        ["[42S02] [SQL Server]Invalid object name 'dbo.orders'. (208)"],
        [
            "[42000] [SQL Server]The SELECT permission was denied on the object 'orders'",
            "[42000] [SQL Server]Incorrect syntax near 'SELECT'. (102)",
            "[08S01] [SQL Server]Communication link failure",
        ],
    ),
    (
        Dialects.PRESTO,
        ["line 1:12: Column 'updated_at' cannot be resolved"],
        ["line 1:15: Table 'hive.default.orders' does not exist"],
        [
            "Access Denied: Cannot select from table hive.default.orders",
            "line 1:1: mismatched input 'SELEC'",
            "Query exceeded per-node memory limit",
        ],
    ),
    (
        Dialects.TRINO,
        [
            "TrinoUserError(type=USER_ERROR, name=COLUMN_NOT_FOUND, message=\"line 1:12: Column 'updated_at' cannot be resolved\")"
        ],
        [
            "TrinoUserError(type=USER_ERROR, name=TABLE_NOT_FOUND, message=\"line 1:15: Table 'hive.default.orders' does not exist\")"
        ],
        [
            'TrinoUserError(type=USER_ERROR, name=PERMISSION_DENIED, message="Access Denied")'
        ],
    ),
]


def _flatten(index: int) -> list[tuple]:
    return [
        pytest.param(dialect, message, id=f"{dialect.value}-{message[:40]}")
        for case in PROBE_ERROR_CASES
        for dialect in [case[0]]
        for message in case[index]
    ]


MISSING_COLUMN_CASES = _flatten(1)
MISSING_SOURCE_CASES = _flatten(2)
UNRELATED_CASES = _flatten(3)


class TestProbeErrorClassification:
    """Every engine trilogy can probe must classify its own missing-column and
    missing-source wordings, and nothing else."""

    @pytest.mark.parametrize("dialect,message", MISSING_COLUMN_CASES)
    def test_missing_column_is_a_schema_mismatch(self, dialect, message: str) -> None:
        assert (
            is_schema_mismatch_error(Exception(message), dialect.default_renderer())
            is True
        )

    @pytest.mark.parametrize("dialect,message", MISSING_SOURCE_CASES)
    def test_missing_source_is_recognized(self, dialect, message: str) -> None:
        assert (
            is_missing_source_error(Exception(message), dialect.default_renderer())
            is True
        )

    @pytest.mark.parametrize("dialect,message", UNRELATED_CASES)
    def test_real_failures_are_not_absorbed(self, dialect, message: str) -> None:
        renderer = dialect.default_renderer()
        exc = Exception(message)
        assert is_schema_mismatch_error(exc, renderer) is False
        assert is_missing_source_error(exc, renderer) is False
        assert is_corrupt_source_error(exc, renderer) is False

    @pytest.mark.parametrize(
        "dialect,message", MISSING_COLUMN_CASES + MISSING_SOURCE_CASES
    )
    def test_probe_reports_no_watermark(self, dialect, message: str) -> None:
        """The reported failure: repointing freshness at a column the physical
        table does not have yet failed the run instead of reading as stale."""
        executor = StubProbeExecutor(dialect.default_renderer(), Exception(message))
        probe = _execute_raw_sql_scalar("SELECT MAX(updated_at)", executor)
        assert probe.value is None
        assert probe.unreadable is False

    @pytest.mark.parametrize("dialect,message", UNRELATED_CASES)
    def test_probe_still_raises_on_an_unrelated_failure(
        self, dialect, message: str
    ) -> None:
        sentinel = RuntimeError(message)
        executor = StubProbeExecutor(dialect.default_renderer(), sentinel)
        with pytest.raises(RuntimeError) as exc_info:
            _execute_raw_sql_scalar("SELECT MAX(updated_at)", executor)
        assert exc_info.value is sentinel

    @pytest.mark.parametrize("message", CORRUPT_PARQUET_WORDINGS)
    def test_probe_reports_an_unreadable_source(self, message: str) -> None:
        executor = StubProbeExecutor(
            Dialects.DUCK_DB.default_renderer(), Exception(message)
        )
        probe = _execute_raw_sql_scalar("SELECT MAX(updated_at)", executor)
        assert probe.value is None
        assert probe.unreadable is True


def test_last_update_time_watermarks(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key user_id int;
        property user_id.name string;
        property user_id.created_at datetime;

        datasource users (
            user_id: user_id,
            name: name,
            created_at: created_at
        )
        grain (user_id)
        query '''
        SELECT 1 as user_id, 'Alice' as name, '2024-01-01 10:00:00' as created_at
        UNION ALL
        SELECT 2 as user_id, 'Bob' as name, '2024-01-02 11:00:00' as created_at
        ''';
        """)

    datasource = duckdb_engine.environment.datasources["users"]
    watermarks = get_last_update_time_watermarks(datasource, duckdb_engine)

    assert "update_time" in watermarks.keys
    assert watermarks.keys["update_time"].type == UpdateKeyType.UPDATE_TIME
    assert watermarks.keys["update_time"].value is None


def test_incremental_key_watermarks(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key order_id int;
        property order_id.amount float;
        property order_id.order_date datetime;

        datasource orders (
            order_id: order_id,
            amount: amount,
            order_date: order_date
        )
        grain (order_id)
        query '''
        SELECT 1 as order_id, 100.0 as amount, '2024-01-01 10:00:00' as order_date
        UNION ALL
        SELECT 2 as order_id, 200.0 as amount, '2024-01-05 11:00:00' as order_date
        UNION ALL
        SELECT 3 as order_id, 150.0 as amount, '2024-01-10 12:00:00' as order_date
        '''
        incremental by order_date;
        """)

    datasource = duckdb_engine.environment.datasources["orders"]
    watermarks = get_incremental_key_watermarks(datasource, duckdb_engine)

    assert "local.order_date" in watermarks.keys
    assert watermarks.keys["local.order_date"].type == UpdateKeyType.INCREMENTAL_KEY
    assert watermarks.keys["local.order_date"].value is not None


def test_unique_key_hash_watermarks(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key product_id int;
        key store_id int;
        property product_id.product_name string;
        property store_id.store_name string;
        property product_id.stock_count int;

        datasource inventory (
            product_id: product_id,
            store_id: store_id,
            product_name: product_name,
            store_name: store_name,
            stock_count: stock_count
        )
        grain (product_id, store_id)
        query '''
        SELECT 1 as product_id, 1 as store_id, 'Widget' as product_name, 'Store A' as store_name, 10 as stock_count
        UNION ALL
        SELECT 2 as product_id, 1 as store_id, 'Gadget' as product_name, 'Store A' as store_name, 5 as stock_count
        UNION ALL
        SELECT 1 as product_id, 2 as store_id, 'Widget' as product_name, 'Store B' as store_name, 8 as stock_count
        ''';
        """)

    datasource = duckdb_engine.environment.datasources["inventory"]
    watermarks = get_unique_key_hash_watermarks(datasource, duckdb_engine)

    assert "local.product_id" in watermarks.keys
    assert "local.store_id" in watermarks.keys
    assert watermarks.keys["local.product_id"].type == UpdateKeyType.KEY_HASH
    assert watermarks.keys["local.store_id"].type == UpdateKeyType.KEY_HASH
    assert watermarks.keys["local.product_id"].value is not None
    assert watermarks.keys["local.store_id"].value is not None


def test_base_state_store_incremental_by(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key transaction_id int;
        property transaction_id.timestamp datetime;
        property transaction_id.amount float;

        datasource transactions (
            transaction_id: transaction_id,
            timestamp: timestamp,
            amount: amount
        )
        grain (transaction_id)
        query '''
        SELECT 1 as transaction_id, '2024-01-01 10:00:00' as timestamp, 50.0 as amount
        UNION ALL
        SELECT 2 as transaction_id, '2024-01-02 11:00:00' as timestamp, 75.0 as amount
        '''
        incremental by timestamp;
        """)

    datasource = duckdb_engine.environment.datasources["transactions"]
    state_store = BaseStateStore()

    watermarks = state_store.watermark_asset(datasource, duckdb_engine)

    assert watermarks is not None
    assert "local.timestamp" in watermarks.keys
    assert watermarks.keys["local.timestamp"].type == UpdateKeyType.INCREMENTAL_KEY

    retrieved = state_store.get_datasource_watermarks(datasource)
    assert retrieved == watermarks
    assert state_store.check_datasource_state(datasource) is True


def test_base_state_store_key_hash(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key customer_id int;
        property customer_id.name string;
        property customer_id.email string;

        datasource customers (
            customer_id: customer_id,
            name: name,
            email: email
        )
        grain (customer_id)
        query '''
        SELECT 1 as customer_id, 'Alice' as name, 'alice@example.com' as email
        UNION ALL
        SELECT 2 as customer_id, 'Bob' as name, 'bob@example.com' as email
        ''';
        """)

    datasource = duckdb_engine.environment.datasources["customers"]
    state_store = BaseStateStore()

    watermarks = state_store.watermark_asset(datasource, duckdb_engine)

    assert watermarks is not None
    assert "local.customer_id" in watermarks.keys
    assert watermarks.keys["local.customer_id"].type == UpdateKeyType.KEY_HASH


def test_base_state_store_update_time(duckdb_engine: Executor):
    # Create a physical table so we can test UPDATE_TIME watermarks
    # UPDATE_TIME is only available for physical tables, not queries
    duckdb_engine.execute_text("""
        key event_row int;
        property event_row.event_type string;
        property event_row.event_count int;

        datasource events (
            event_row: event_row,
            event_type: event_type,
            event_count: event_count
        )
        grain (event_row)
        address events_table;

        CREATE IF NOT EXISTS DATASOURCE events;

        RAW_SQL('''
        INSERT INTO events_table VALUES (1, 'login', 100), (2, 'logout', 95)
        ''');
        """)

    datasource = duckdb_engine.environment.datasources["events"]
    state_store = BaseStateStore()

    watermarks = state_store.watermark_asset(datasource, duckdb_engine)

    # Since there's a key column, it will use KEY_HASH watermark type
    assert watermarks is not None
    assert "local.event_row" in watermarks.keys
    assert watermarks.keys["local.event_row"].type == UpdateKeyType.KEY_HASH


def test_empty_incremental_by(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key simple_id int;

        datasource simple (
            simple_id: simple_id
        )
        grain (simple_id)
        query '''
        SELECT 1 as simple_id
        ''';
        """)

    datasource = duckdb_engine.environment.datasources["simple"]
    watermarks = get_incremental_key_watermarks(datasource, duckdb_engine)

    assert watermarks.keys == {}


def test_no_key_columns(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key metric_id int;
        property metric_id.metric_name string;
        property metric_id.metric_value float;

        datasource metrics (
            metric_id: metric_id,
            metric_name: metric_name,
            metric_value: metric_value
        )
        grain (metric_id)
        query '''
        SELECT 1 as metric_id, 'cpu_usage' as metric_name, 75.5 as metric_value
        ''';
        """)

    datasource = duckdb_engine.environment.datasources["metrics"]
    watermarks = get_unique_key_hash_watermarks(datasource, duckdb_engine)

    # Now has a key column, so we get KEY_HASH
    assert "local.metric_id" in watermarks.keys
    assert watermarks.keys["local.metric_id"].type == UpdateKeyType.KEY_HASH


def test_multiple_incremental_keys(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key record_id int;
        property record_id.updated_at datetime;
        property record_id.version int;

        datasource versioned_records (
            record_id: record_id,
            updated_at: updated_at,
            version: version
        )
        grain (record_id)
        query '''
        SELECT 1 as record_id, '2024-01-01 10:00:00' as updated_at, 1 as version
        UNION ALL
        SELECT 2 as record_id, '2024-01-02 11:00:00' as updated_at, 2 as version
        UNION ALL
        SELECT 3 as record_id, '2024-01-03 12:00:00' as updated_at, 3 as version
        '''
        incremental by updated_at, version;
        """)

    datasource = duckdb_engine.environment.datasources["versioned_records"]
    watermarks = get_incremental_key_watermarks(datasource, duckdb_engine)

    assert "local.updated_at" in watermarks.keys
    assert "local.version" in watermarks.keys
    assert watermarks.keys["local.updated_at"].type == UpdateKeyType.INCREMENTAL_KEY
    assert watermarks.keys["local.version"].type == UpdateKeyType.INCREMENTAL_KEY


def test_watermark_all_assets(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key item_id int;
        property item_id.value string;

        datasource items (
            item_id: item_id,
            value: value
        )
        grain (item_id)
        query '''
        SELECT 1 as item_id, 'a' as value
        ''';

        datasource items_copy (
            item_id: item_id,
            value: value
        )
        grain (item_id)
        query '''
        SELECT 1 as item_id, 'a' as value
        ''';
        """)

    state_store = BaseStateStore()
    watermarks = state_store.watermark_all_assets(
        duckdb_engine.environment, duckdb_engine
    )

    assert "items" in watermarks
    assert "items_copy" in watermarks


def test_get_stale_assets_incremental(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key event_id int;
        property event_id.event_ts datetime;

        datasource source_events (
            event_id: event_id,
            event_ts: event_ts
        )
        grain (event_id)
        query '''
        SELECT 1 as event_id, TIMESTAMP '2024-01-10 12:00:00' as event_ts
        UNION ALL
        SELECT 2 as event_id, TIMESTAMP '2024-01-15 12:00:00' as event_ts
        UNION ALL
        SELECT 3 as event_id, TIMESTAMP '2024-01-20 12:00:00' as event_ts
        '''
        incremental by event_ts;

        datasource target_events (
            event_id: event_id,
            event_ts: event_ts
        )
        grain (event_id)
        address target_events_table
        incremental by event_ts;

        CREATE IF NOT EXISTS DATASOURCE target_events;

        RAW_SQL('''
        INSERT INTO target_events_table
        SELECT 1 as event_id, TIMESTAMP '2024-01-10 12:00:00' as event_ts
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(
        duckdb_engine.environment,
        duckdb_engine,
        root_assets={"source_events"},
    )

    assert len(stale) == 1
    assert stale[0].datasource_id == "target_events"
    assert "event_ts" in stale[0].reason
    assert "behind" in stale[0].reason


def test_get_stale_assets_up_to_date(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key sync_id int;
        property sync_id.sync_ts datetime;

        datasource sync_source (
            sync_id: sync_id,
            sync_ts: sync_ts
        )
        grain (sync_id)
        query '''
        SELECT 1 as sync_id, TIMESTAMP '2024-01-10 12:00:00' as sync_ts
        '''
        incremental by sync_ts;

        datasource sync_target (
            sync_id: sync_id,
            sync_ts: sync_ts
        )
        grain (sync_id)
        address sync_target_table
        incremental by sync_ts;

        CREATE IF NOT EXISTS DATASOURCE sync_target;

        RAW_SQL('''
        INSERT INTO sync_target_table
        SELECT 1 as sync_id, TIMESTAMP '2024-01-10 12:00:00' as sync_ts
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(
        duckdb_engine.environment,
        duckdb_engine,
        root_assets={"sync_source"},
    )

    assert len(stale) == 0


def test_get_stale_assets_empty_target(duckdb_engine: Executor):
    duckdb_engine.execute_text("""
        key log_id int;
        property log_id.log_ts datetime;

        datasource log_source (
            log_id: log_id,
            log_ts: log_ts
        )
        grain (log_id)
        query '''
        SELECT 1 as log_id, TIMESTAMP '2024-01-10 12:00:00' as log_ts
        '''
        incremental by log_ts;

        datasource log_target (
            log_id: log_id,
            log_ts: log_ts
        )
        grain (log_id)
        address log_target_table
        incremental by log_ts;

        CREATE IF NOT EXISTS DATASOURCE log_target;
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(
        duckdb_engine.environment,
        duckdb_engine,
        root_assets={"log_source"},
    )

    assert len(stale) == 1
    assert stale[0].datasource_id == "log_target"
    assert stale[0].filters.keys == {}


def test_update_datasource_full_refresh(duckdb_engine: Executor):
    """Test update_datasource with no filters (full refresh)."""
    duckdb_engine.execute_text("""
        key item_id int;
        property item_id.item_name string;

        datasource source_items (
            item_id: item_id,
            item_name: item_name
        )
        grain (item_id)
        query '''
        SELECT 1 as item_id, 'Widget' as item_name
        UNION ALL
        SELECT 2 as item_id, 'Gadget' as item_name
        ''';

        datasource target_items (
            item_id: item_id,
            item_name: item_name
        )
        grain (item_id)
        address target_items_table;

        CREATE IF NOT EXISTS DATASOURCE target_items;
        """)

    datasource = duckdb_engine.environment.datasources["target_items"]
    duckdb_engine.update_datasource(datasource)

    result = duckdb_engine.execute_raw_sql(
        "SELECT COUNT(*) as cnt FROM target_items_table"
    ).fetchone()
    assert result[0] == 2


def test_update_datasource_with_incremental_filter():

    duckdb_engine = Dialects.DUCK_DB.default_executor()
    duckdb_engine.execute_text("""
        key record_id int;
        property record_id.created_ts datetime;
        property record_id.value string;

        datasource source_records (
            record_id: record_id,
            created_ts: created_ts,
            value: value
        )
        grain (record_id)
        query '''
        SELECT 1 as record_id, TIMESTAMP '2024-01-01 10:00:00' as created_ts, 'old' as value
        UNION ALL
        SELECT 2 as record_id, TIMESTAMP '2024-01-15 10:00:00' as created_ts, 'new1' as value
        UNION ALL
        SELECT 3 as record_id, TIMESTAMP '2024-01-20 10:00:00' as created_ts, 'new2' as value
        '''
        incremental by created_ts;

        datasource target_records (
            record_id: record_id,
            created_ts: created_ts,
            value: value
        )
        grain (record_id)
        address target_records_table
        incremental by created_ts;

        CREATE IF NOT EXISTS DATASOURCE target_records;

        RAW_SQL('''
        INSERT INTO target_records_table
        SELECT 1 as record_id, TIMESTAMP '2024-01-01 10:00:00' as created_ts, 'old' as value
        ''');
        """)

    # Create UpdateKeys with filter for records after the existing one
    keys = UpdateKeys(
        keys={
            "created_ts": UpdateKey(
                concept_name="local.created_ts",
                type=UpdateKeyType.INCREMENTAL_KEY,
                value=datetime(2024, 1, 1, 10, 0, 0),
            )
        }
    )

    datasource = duckdb_engine.environment.datasources["target_records"]
    duckdb_engine.update_datasource(datasource, keys)

    result = duckdb_engine.execute_raw_sql(
        "SELECT COUNT(*) as cnt FROM target_records_table"
    ).fetchone()
    # Should have original 1 + 2 new records = 3
    assert result[0] == 3


def test_update_datasource_integration_with_stale_assets():
    duckdb_engine = Dialects.DUCK_DB.default_executor()
    duckdb_engine.execute_text("""
        key event_id int;
        property event_id.event_ts datetime;
        property event_id.event_data string;

        datasource events_source (
            event_id: event_id,
            event_ts: event_ts,
            event_data: event_data
        )
        grain (event_id)
        query '''
        SELECT 1 as event_id, TIMESTAMP '2024-01-01 10:00:00' as event_ts, 'data1' as event_data
        UNION ALL
        SELECT 2 as event_id, TIMESTAMP '2024-01-10 10:00:00' as event_ts, 'data2' as event_data
        UNION ALL
        SELECT 3 as event_id, TIMESTAMP '2024-01-20 10:00:00' as event_ts, 'data3' as event_data
        '''
        incremental by event_ts;

        datasource events_target (
            event_id: event_id,
            event_ts: event_ts,
            event_data: event_data
        )
        grain (event_id)
        address events_target_table
        incremental by event_ts;

        CREATE IF NOT EXISTS DATASOURCE events_target;

        RAW_SQL('''
        INSERT INTO events_target_table
        SELECT 1 as event_id, TIMESTAMP '2024-01-01 10:00:00' as event_ts, 'data1' as event_data
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(
        duckdb_engine.environment,
        duckdb_engine,
        root_assets={"events_source"},
    )

    assert len(stale) == 1
    assert stale[0].datasource_id == "events_target"

    # Use the stale asset's filters to do an incremental update
    datasource = duckdb_engine.environment.datasources["events_target"]
    duckdb_engine.update_datasource(datasource, stale[0].filters)

    result = duckdb_engine.execute_raw_sql(
        "SELECT COUNT(*) as cnt FROM events_target_table"
    ).fetchone()
    # Original 1 + 2 incremental = 3
    assert result[0] == 3


def test_update_keys_to_where_clause(duckdb_engine: Executor):
    """Test UpdateKeys.to_where_clause conversion."""
    duckdb_engine.execute_text("""
        key id int;
        property id.ts datetime;
        """)

    keys = UpdateKeys(
        keys={
            "ts": UpdateKey(
                concept_name="ts",
                type=UpdateKeyType.INCREMENTAL_KEY,
                value=datetime(2024, 1, 15, 0, 0, 0),
            )
        }
    )

    where = keys.to_where_clause(duckdb_engine.environment)
    assert where is not None
    assert "ts" in str(where.conditional)


def test_update_keys_to_where_clause_empty(duckdb_engine: Executor):
    """Test UpdateKeys.to_where_clause with no values returns None."""
    duckdb_engine.execute_text("""
        key id int;
        property id.ts datetime;
        """)

    keys = UpdateKeys(
        keys={
            "ts": UpdateKey(
                concept_name="ts",
                type=UpdateKeyType.INCREMENTAL_KEY,
                value=None,
            )
        }
    )

    where = keys.to_where_clause(duckdb_engine.environment)
    assert where is None


def test_update_keys_to_where_clause_multiple(duckdb_engine: Executor):
    """Test UpdateKeys.to_where_clause with multiple keys."""
    duckdb_engine.execute_text("""
        key id int;
        property id.ts datetime;
        property id.version int;
        """)

    keys = UpdateKeys(
        keys={
            "ts": UpdateKey(
                concept_name="ts",
                type=UpdateKeyType.INCREMENTAL_KEY,
                value=datetime(2024, 1, 15, 0, 0, 0),
            ),
            "version": UpdateKey(
                concept_name="version",
                type=UpdateKeyType.INCREMENTAL_KEY,
                value=5,
            ),
        }
    )

    where = keys.to_where_clause(duckdb_engine.environment)
    assert where is not None
    # Should contain AND for multiple conditions
    where_str = str(where.conditional)
    assert "ts" in where_str
    assert "version" in where_str


def test_freshness_watermarks():
    """Test get_freshness_watermarks returns max value of freshness column."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key user_id int;
        property user_id.name string;
        property user_id.updated_at datetime;

        datasource users (
            user_id: user_id,
            name: name,
            updated_at: updated_at
        )
        grain (user_id)
        query '''
        SELECT 1 as user_id, 'Alice' as name, TIMESTAMP '2024-01-01 10:00:00' as updated_at
        UNION ALL
        SELECT 2 as user_id, 'Bob' as name, TIMESTAMP '2024-01-02 11:00:00' as updated_at
        '''
        freshness by updated_at;
        """)

    datasource = executor.environment.datasources["users"]
    watermarks = get_freshness_watermarks(datasource, executor)

    assert "local.updated_at" in watermarks.keys
    assert watermarks.keys["local.updated_at"].type == UpdateKeyType.UPDATE_TIME
    assert watermarks.keys["local.updated_at"].value is not None


def test_freshness_stale_assets():
    """Test that freshness by correctly identifies stale assets."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key record_id int;
        property record_id.data string;
        property record_id.updated_at datetime;

        root datasource source_records (
            record_id: record_id,
            data: data,
            updated_at: updated_at
        )
        grain (record_id)
        query '''
        SELECT 1 as record_id, 'a' as data, TIMESTAMP '2024-01-10 12:00:00' as updated_at
        UNION ALL
        SELECT 2 as record_id, 'b' as data, TIMESTAMP '2024-01-15 12:00:00' as updated_at
        UNION ALL
        SELECT 3 as record_id, 'c' as data, TIMESTAMP '2024-01-20 12:00:00' as updated_at
        ''';

        datasource target_records (
            record_id: record_id,
            data: data,
            updated_at: updated_at
        )
        grain (record_id)
        address target_records_table
        freshness by updated_at;

        CREATE IF NOT EXISTS DATASOURCE target_records;

        RAW_SQL('''
        INSERT INTO target_records_table
        SELECT 1 as record_id, 'a' as data, TIMESTAMP '2024-01-10 12:00:00' as updated_at
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 1
    assert stale[0].datasource_id == "target_records"
    assert "freshness" in stale[0].reason
    assert "updated_at" in stale[0].reason
    assert "behind" in stale[0].reason


def test_freshness_up_to_date():
    """Test that freshness by does not flag up-to-date assets."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key item_id int;
        property item_id.modified_at datetime;

        root datasource source_items (
            item_id: item_id,
            modified_at: modified_at
        )
        grain (item_id)
        query '''
        SELECT 1 as item_id, TIMESTAMP '2024-01-10 12:00:00' as modified_at
        ''';

        datasource target_items (
            item_id: item_id,
            modified_at: modified_at
        )
        grain (item_id)
        address target_items_table
        freshness by modified_at;

        CREATE IF NOT EXISTS DATASOURCE target_items;

        RAW_SQL('''
        INSERT INTO target_items_table
        SELECT 1 as item_id, TIMESTAMP '2024-01-10 12:00:00' as modified_at
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 0


def test_freshness_empty_target():
    """Test that freshness by flags empty target as stale."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key log_id int;
        property log_id.log_time datetime;

        root datasource source_logs (
            log_id: log_id,
            log_time: log_time
        )
        grain (log_id)
        query '''
        SELECT 1 as log_id, TIMESTAMP '2024-01-10 12:00:00' as log_time
        ''';

        datasource target_logs (
            log_id: log_id,
            log_time: log_time
        )
        grain (log_id)
        address target_logs_table
        freshness by log_time;

        CREATE IF NOT EXISTS DATASOURCE target_logs;
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 1
    assert stale[0].datasource_id == "target_logs"


def test_freshness_watermarks_no_freshness_by():
    """Test get_freshness_watermarks returns empty when datasource has no freshness_by."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key user_id int;
        property user_id.name string;

        datasource users (
            user_id: user_id,
            name: name
        )
        grain (user_id)
        query '''
        SELECT 1 as user_id, 'Alice' as name
        ''';
        """)

    datasource = executor.environment.datasources["users"]
    # Datasource has no freshness_by
    assert datasource.freshness_by is None or len(datasource.freshness_by) == 0

    watermarks = get_freshness_watermarks(datasource, executor)
    assert watermarks.keys == {}


def test_freshness_watermarks_missing_table():
    """Test get_freshness_watermarks handles missing table gracefully."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key record_id int;
        property record_id.updated_at datetime;

        datasource missing_records (
            record_id: record_id,
            updated_at: updated_at
        )
        grain (record_id)
        address nonexistent_table
        freshness by updated_at;
        """)

    datasource = executor.environment.datasources["missing_records"]
    watermarks = get_freshness_watermarks(datasource, executor)

    # Should return watermark with None value instead of raising
    assert "local.updated_at" in watermarks.keys
    assert watermarks.keys["local.updated_at"].value is None
    assert watermarks.keys["local.updated_at"].type == UpdateKeyType.UPDATE_TIME


def test_incremental_watermarks_missing_table():
    """Test get_incremental_key_watermarks handles missing table gracefully."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key event_id int;
        property event_id.event_ts datetime;

        datasource missing_events (
            event_id: event_id,
            event_ts: event_ts
        )
        grain (event_id)
        address nonexistent_events_table
        incremental by event_ts;
        """)

    datasource = executor.environment.datasources["missing_events"]
    watermarks = get_incremental_key_watermarks(datasource, executor)

    # Should return watermark with None value instead of raising
    assert "local.event_ts" in watermarks.keys
    assert watermarks.keys["local.event_ts"].value is None
    assert watermarks.keys["local.event_ts"].type == UpdateKeyType.INCREMENTAL_KEY


def test_unique_key_hash_watermarks_missing_table():
    """Test get_unique_key_hash_watermarks handles missing table gracefully."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key item_id int;
        property item_id.name string;

        datasource missing_items (
            item_id: item_id,
            name: name
        )
        grain (item_id)
        address nonexistent_items_table;
        """)

    datasource = executor.environment.datasources["missing_items"]
    watermarks = get_unique_key_hash_watermarks(datasource, executor)

    # Should return watermark with None value instead of raising
    assert "local.item_id" in watermarks.keys
    assert watermarks.keys["local.item_id"].value is None
    assert watermarks.keys["local.item_id"].type == UpdateKeyType.KEY_HASH


def test_get_concept_max_watermarks():
    """get_concept_max_watermarks fetches MAX for given concept refs from a datasource."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key gcm_id int;
        property gcm_id.gcm_ts datetime;

        root datasource gcm_source (
            gcm_id: gcm_id,
            gcm_ts: gcm_ts
        )
        grain (gcm_id)
        query '''
        SELECT 1 as gcm_id, TIMESTAMP '2024-01-10 12:00:00' as gcm_ts
        UNION ALL
        SELECT 2 as gcm_id, TIMESTAMP '2024-01-20 12:00:00' as gcm_ts
        ''';
        """)

    datasource = executor.environment.datasources["gcm_source"]
    watermarks = get_concept_max_watermarks(
        datasource, list(datasource.output_concepts), executor
    )

    assert "local.gcm_ts" in watermarks.keys
    assert watermarks.keys["local.gcm_ts"].type == UpdateKeyType.INCREMENTAL_KEY
    assert watermarks.keys["local.gcm_ts"].value is not None


def test_root_auto_watermark_stale():
    """Root without freshness_by/incremental_by is auto-watermarked for consumer concepts."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key raw_id int;
        property raw_id.raw_ts datetime;
        property raw_id.raw_data string;

        root datasource raw_source (
            raw_id: raw_id,
            raw_ts: raw_ts,
            raw_data: raw_data
        )
        grain (raw_id)
        query '''
        SELECT 1 as raw_id, TIMESTAMP '2024-01-10 12:00:00' as raw_ts, 'a' as raw_data
        UNION ALL
        SELECT 2 as raw_id, TIMESTAMP '2024-01-20 12:00:00' as raw_ts, 'b' as raw_data
        ''';

        datasource raw_target (
            raw_id: raw_id,
            raw_ts: raw_ts,
            raw_data: raw_data
        )
        grain (raw_id)
        address raw_target_table
        incremental by raw_ts;

        CREATE IF NOT EXISTS DATASOURCE raw_target;

        RAW_SQL('''
        INSERT INTO raw_target_table
        SELECT 1 as raw_id, TIMESTAMP '2024-01-10 12:00:00' as raw_ts, 'a' as raw_data
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 1
    assert stale[0].datasource_id == "raw_target"
    assert "raw_ts" in stale[0].reason
    assert "behind" in stale[0].reason


def test_root_auto_watermark_up_to_date():
    """Root without freshness_by/incremental_by is auto-watermarked; up-to-date target is not flagged."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key rau_id int;
        property rau_id.rau_ts datetime;

        root datasource rau_source (
            rau_id: rau_id,
            rau_ts: rau_ts
        )
        grain (rau_id)
        query '''
        SELECT 1 as rau_id, TIMESTAMP '2024-01-10 12:00:00' as rau_ts
        ''';

        datasource rau_target (
            rau_id: rau_id,
            rau_ts: rau_ts
        )
        grain (rau_id)
        address rau_target_table
        incremental by rau_ts;

        CREATE IF NOT EXISTS DATASOURCE rau_target;

        RAW_SQL('''
        INSERT INTO rau_target_table
        SELECT 1 as rau_id, TIMESTAMP '2024-01-10 12:00:00' as rau_ts
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 0


# --- run_freshness_probe unit tests ---


@pytest.mark.parametrize("output", ["true", "1", "yes", "TRUE", "YES"])
def test_run_freshness_probe_truthy(tmp_path, output):
    probe = tmp_path / f"probe_{output}.py"
    probe.write_text(f'print("{output}")')
    assert run_freshness_probe(str(probe)) is True


@pytest.mark.parametrize("output", ["false", "0", "no", "FALSE", "maybe"])
def test_run_freshness_probe_falsy(tmp_path, output):
    probe = tmp_path / f"probe_{output}.py"
    probe.write_text(f'print("{output}")')
    assert run_freshness_probe(str(probe)) is False


def test_run_freshness_probe_nonzero_exit(tmp_path):
    probe = tmp_path / "probe_fail.py"
    probe.write_text("import sys; sys.exit(1)")
    with pytest.raises(RuntimeError, match="exit 1"):
        run_freshness_probe(str(probe))


def test_run_freshness_probe_nonzero_exit_message(tmp_path):
    probe = tmp_path / "probe_fail_msg.py"
    probe.write_text("import sys; print('bad', file=sys.stderr); sys.exit(2)")
    with pytest.raises(RuntimeError, match="bad"):
        run_freshness_probe(str(probe))


# --- get_stale_assets probe integration tests ---


def test_get_stale_assets_probe_stale():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key pb_id int;

        datasource pb_source (pb_id: pb_id)
        grain (pb_id)
        address pb_source_table;

        CREATE IF NOT EXISTS DATASOURCE pb_source;
        """)

    ds = executor.environment.datasources["pb_source"]
    executor.environment.datasources["pb_source"] = replace(
        ds, freshness_probe="/fake/probe.py"
    )

    with patch("trilogy.execution.state.state_store.run_freshness_probe") as mock_probe:
        mock_probe.return_value = False
        state_store = BaseStateStore()
        stale = state_store.get_stale_assets(executor.environment, executor)
        mock_probe.assert_called_once_with("/fake/probe.py")

    assert len(stale) == 1
    assert stale[0].datasource_id == "pb_source"
    assert "freshness probe" in stale[0].reason
    assert stale[0].filters.keys == {}


def test_get_stale_assets_probe_up_to_date():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key pb2_id int;

        datasource pb2_source (pb2_id: pb2_id)
        grain (pb2_id)
        address pb2_source_table;

        CREATE IF NOT EXISTS DATASOURCE pb2_source;
        """)

    ds = executor.environment.datasources["pb2_source"]
    executor.environment.datasources["pb2_source"] = replace(
        ds, freshness_probe="/fake/probe2.py"
    )

    with patch("trilogy.execution.state.state_store.run_freshness_probe") as mock_probe:
        mock_probe.return_value = True
        state_store = BaseStateStore()
        stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 0


def test_get_stale_assets_probe_skipped_for_root():
    """Probe is not run for root datasources."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key pb3_id int;

        root datasource pb3_source (pb3_id: pb3_id)
        grain (pb3_id)
        query '''SELECT 1 as pb3_id''';
        """)

    ds = executor.environment.datasources["pb3_source"]
    executor.environment.datasources["pb3_source"] = replace(
        ds, freshness_probe="/fake/probe3.py"
    )

    with patch("trilogy.execution.state.state_store.run_freshness_probe") as mock_probe:
        state_store = BaseStateStore()
        state_store.get_stale_assets(executor.environment, executor)
        mock_probe.assert_not_called()


# --- timezone mismatch tests ---


def test_compare_watermark_values_tz_mismatch():
    """Comparing offset-naive and offset-aware datetimes raises TypeError with clear message."""
    from datetime import datetime

    aware = datetime(2024, 1, 20, 12, 0, 0, tzinfo=UTC)
    naive = datetime(2024, 1, 10, 12, 0, 0)

    with pytest.raises(TypeError, match="offset-naive and offset-aware datetimes"):
        _compare_watermark_values(aware, naive)

    with pytest.raises(TypeError, match="offset-naive and offset-aware datetimes"):
        _compare_watermark_values(naive, aware)


def test_get_stale_assets_timezone_mismatch_incremental():
    """get_stale_assets raises TypeError with field and datasource when tz types are mixed."""
    from datetime import datetime
    from unittest.mock import MagicMock, patch

    from trilogy.execution.state.watermarks import DatasourceWatermark

    state_store = BaseStateStore()
    state_store.watermarks = {
        "tz_source": DatasourceWatermark(
            keys={
                "synced_at": UpdateKey(
                    concept_name="synced_at",
                    type=UpdateKeyType.INCREMENTAL_KEY,
                    value=datetime(2024, 1, 20, 12, 0, 0, tzinfo=UTC),
                )
            }
        ),
        "tz_target": DatasourceWatermark(
            keys={
                "synced_at": UpdateKey(
                    concept_name="synced_at",
                    type=UpdateKeyType.INCREMENTAL_KEY,
                    value=datetime(2024, 1, 10, 12, 0, 0),
                )
            }
        ),
    }

    src_ds = MagicMock()
    src_ds.identifier = "tz_source"
    src_ds.is_root = True
    src_ds.refresh_script = None
    src_ds.freshness_probe = None
    # Derived properties auto-mock truthy; state on a bare MagicMock for both.
    src_ds.is_refreshable_root = False
    src_ds.is_managed = False
    tgt_ds = MagicMock()
    tgt_ds.identifier = "tz_target"
    tgt_ds.is_root = False
    tgt_ds.refresh_script = None
    tgt_ds.freshness_probe = None
    tgt_ds.is_refreshable_root = False
    tgt_ds.is_managed = True
    tgt_ds.freshness_by = []
    tgt_ds.incremental_by = [MagicMock()]
    tgt_ds.non_partial_for = None

    mock_env = MagicMock()
    mock_env.datasources = {"tz_source": src_ds, "tz_target": tgt_ds}

    with (
        patch.object(state_store, "watermark_all_assets"),
        patch("trilogy.execution.state.state_store.schema_mismatch", return_value=None),
        patch(
            "trilogy.execution.state.state_store.is_missing_file",
            return_value=False,
        ),
        pytest.raises(TypeError) as exc_info,
    ):
        state_store.get_stale_assets(
            mock_env,
            MagicMock(),
            root_assets={"tz_source"},
        )

    msg = str(exc_info.value)
    assert "synced_at" in msg
    assert "tz_target" in msg


# --- derived concept watermark tests ---


_DERIVED_TS_SETUP = """
key drv_id int;
property drv_id.ts_a datetime;
property drv_id.ts_b datetime;

auto drv_max_ts <- greatest(ts_a, ts_b);

root datasource drv_root (
    drv_id: drv_id,
    ts_a: ts_a,
    ts_b: ts_b
)
grain (drv_id)
query '''
SELECT 1 as drv_id,
       TIMESTAMP '2024-01-20 00:00:00' as ts_a,
       TIMESTAMP '2024-01-15 00:00:00' as ts_b
''';

datasource drv_target (
    drv_id: drv_id,
    drv_max_ts: drv_max_ts
)
grain (drv_id)
address drv_target_table
freshness by drv_max_ts;

CREATE IF NOT EXISTS DATASOURCE drv_target;
"""


def test_derived_freshness_missing_table():
    """Derived freshness concept: empty target is stale (compared against root-computed value)."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_DERIVED_TS_SETUP)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 1
    assert stale[0].datasource_id == "drv_target"
    assert "drv_max_ts" in stale[0].reason


def test_derived_freshness_stale():
    """Derived freshness concept: target behind roots -> stale."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_DERIVED_TS_SETUP)
    executor.execute_text("""
        RAW_SQL('''
        INSERT INTO drv_target_table
        VALUES (1, TIMESTAMP '2024-01-10 00:00:00')
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 1
    assert stale[0].datasource_id == "drv_target"
    assert "behind" in stale[0].reason
    assert "drv_max_ts" in stale[0].reason


def test_derived_freshness_up_to_date():
    """Derived freshness concept: target matches roots -> not stale."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_DERIVED_TS_SETUP)
    executor.execute_text("""
        RAW_SQL('''
        INSERT INTO drv_target_table
        VALUES (1, TIMESTAMP '2024-01-20 00:00:00')
        ''');
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert len(stale) == 0


_SCOPED_TS_SETUP = """
key sc_id int;
property sc_id.city string;
property sc_id.ts datetime;

auto ts_late <- greatest(ts, ts);

root partial datasource sc_root_x (sc_id: sc_id, city: city, ts: ts)
grain (sc_id)
complete where city = 'X'
query '''SELECT 1 as sc_id, 'X' as city, TIMESTAMP '2024-01-20 00:00:00' as ts''';

root partial datasource sc_root_y (sc_id: sc_id, city: city, ts: ts)
grain (sc_id)
complete where city = 'Y'
query '''SELECT 2 as sc_id, 'Y' as city, TIMESTAMP '2024-01-25 00:00:00' as ts''';

partial datasource sc_target (sc_id: sc_id, city: city, {key}: {key})
grain (sc_id)
complete where city = 'X'
address sc_target_table
freshness by {key};

CREATE IF NOT EXISTS DATASOURCE sc_target;
"""


@pytest.mark.parametrize("key", ["ts", "ts_late"])
@pytest.mark.parametrize("built, stale", [("2024-01-20", False), ("2024-01-10", True)])
def test_partial_target_is_judged_inside_its_scope(key, built, stale):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_SCOPED_TS_SETUP.format(key=key))
    executor.execute_raw_sql(
        f"INSERT INTO sc_target_table VALUES (1, 'X', TIMESTAMP '{built} 00:00:00')"
    )
    found = BaseStateStore().get_stale_assets(executor.environment, executor)
    assert [a.datasource_id for a in found] == (["sc_target"] if stale else [])
    if stale:
        assert "2024-01-20" in found[0].reason


_UNSCOPABLE_SCALAR_SETUP = """
key us_id int;
property us_id.city string;
property <*>.updated_through datetime;

root datasource us_probe (updated_through: updated_through)
query '''SELECT TIMESTAMP '2024-01-20 00:00:00' as updated_through''';

root datasource us_rows (us_id: us_id, city: city)
query '''SELECT 1 as us_id, 'A' as city UNION ALL SELECT 2 as us_id, 'B' as city''';

partial datasource us_target (us_id: us_id, city: city, updated_through: updated_through)
complete where city = 'A'
address us_target_table
freshness by updated_through;

CREATE IF NOT EXISTS DATASOURCE us_target;
"""


@pytest.mark.parametrize("built, stale", [("2024-01-20", False), ("2024-01-10", True)])
def test_partial_target_scoped_freshness_on_abstract_scalar(built, stale):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(_UNSCOPABLE_SCALAR_SETUP)
    executor.execute_raw_sql(
        f"INSERT INTO us_target_table VALUES (1, 'A', TIMESTAMP '{built} 00:00:00')"
    )
    found = BaseStateStore().get_stale_assets(executor.environment, executor)
    assert [a.datasource_id for a in found] == (["us_target"] if stale else [])
    if stale:
        assert "2024-01-20" in found[0].reason


def test_is_missing_local_file_nonexistent(tmp_path):
    from unittest.mock import MagicMock

    from trilogy.core.enums import AddressType
    from trilogy.core.models.datasource.address import Address

    ds = MagicMock()
    ds.address = Address(
        location=str(tmp_path / "nonexistent.parquet"), type=AddressType.PARQUET
    )
    assert is_missing_local_file(ds) is True


def test_is_missing_local_file_exists(tmp_path):
    from unittest.mock import MagicMock

    from trilogy.core.enums import AddressType
    from trilogy.core.models.datasource.address import Address

    f = tmp_path / "data.parquet"
    f.write_bytes(b"")
    ds = MagicMock()
    ds.address = Address(location=str(f), type=AddressType.PARQUET)
    assert is_missing_local_file(ds) is False


def test_is_missing_local_file_cloud_uri():
    from unittest.mock import MagicMock

    from trilogy.core.enums import AddressType
    from trilogy.core.models.datasource.address import Address

    ds = MagicMock()
    ds.address = Address(
        location="gcs://bucket/path/file.parquet", type=AddressType.PARQUET
    )
    assert is_missing_local_file(ds) is False


def test_is_missing_local_file_non_file_address():
    from unittest.mock import MagicMock

    ds = MagicMock()
    ds.address = "some_table"
    assert is_missing_local_file(ds) is False


def test_get_stale_assets_missing_parquet(tmp_path):
    """A parquet datasource whose file doesn't exist should be reported as stale, not error."""
    executor = Dialects.DUCK_DB.default_executor()
    parquet_path = str(tmp_path / "output.parquet").replace("\\", "/")

    executor.execute_text(f"""
        key row_id int;

        root datasource src (
            row_id
        )
        grain (row_id)
        query '''SELECT 1 as row_id''';

        datasource out (
            row_id
        )
        grain (row_id)
        file `{parquet_path}`;
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(
        executor.environment,
        executor,
        root_assets={"src"},
    )

    assert len(stale) == 1
    assert stale[0].datasource_id == "out"
    assert stale[0].reason == "file not found"


MISSING_TABLE_MODELS = {
    "aggregate": """
        key row_id int;
        property row_id.val int;
        metric total <- sum(val);
        root datasource src (row_id, val) grain (row_id)
        query '''SELECT 1 as row_id, 2 as val''';
        datasource out (total) address {address};
        """,
    "keyed": """
        key row_id int;
        root datasource src (row_id) grain (row_id)
        query '''SELECT 1 as row_id''';
        datasource out (row_id) grain (row_id) address {address};
        """,
}


@pytest.mark.parametrize("model", MISSING_TABLE_MODELS)
def test_get_stale_assets_missing_table(model: str):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(MISSING_TABLE_MODELS[model].format(address="out_table"))

    stale = BaseStateStore().get_stale_assets(
        executor.environment, executor, root_assets={"src"}
    )

    assert [(s.datasource_id, s.reason) for s in stale] == [("out", "table not found")]


@pytest.mark.parametrize("model", MISSING_TABLE_MODELS)
def test_get_stale_assets_existing_schema_qualified_table(model: str):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_raw_sql("CREATE SCHEMA analytics")
    executor.execute_raw_sql(
        "CREATE TABLE analytics.out_table AS SELECT 1 as row_id, 2 as total"
    )
    executor.execute_text(
        MISSING_TABLE_MODELS[model].format(address="analytics.out_table")
    )

    stale = BaseStateStore().get_stale_assets(
        executor.environment, executor, root_assets={"src"}
    )

    assert all(s.reason != "table not found" for s in stale)


def _write_corrupt_parquet(executor: Executor, path: str, kind: str) -> None:
    """Something exists at the address, but it is not a readable parquet."""
    file = Path(path)
    if kind == "empty":
        file.write_bytes(b"")
        return
    if kind == "error_page":
        file.write_bytes(b"<?xml version='1.0'?><Error><Code>NoSuchKey</Code></Error>")
        return
    executor.execute_raw_sql(
        f"COPY (SELECT 1 as event_id, TIMESTAMP '2024-06-01' as updated_at)"
        f" TO '{path}' (FORMAT PARQUET)"
    )
    written = file.read_bytes()
    file.write_bytes(written[: len(written) // 2])


CORRUPT_KINDS = ["truncated", "empty", "error_page"]

CORRUPT_TARGET_MODEL = """
key event_id int;
property event_id.updated_at datetime;

root datasource root_src (
    event_id,
    updated_at
)
grain (event_id)
file `{root}`;

datasource target_events (
    event_id,
    updated_at
)
grain (event_id)
file `{target}`
freshness by updated_at;
"""


@pytest.mark.parametrize("kind", CORRUPT_KINDS)
def test_get_stale_assets_corrupt_parquet(tmp_path, kind: str):
    """The reported failure: a publish that died mid-upload left a parquet with
    no footer, and probing it aborted the whole run instead of rebuilding it."""
    executor = Dialects.DUCK_DB.default_executor()
    parquet_path = str(tmp_path / "events.parquet").replace("\\", "/")
    root_parquet_path = str(tmp_path / "root.parquet").replace("\\", "/")

    executor.execute_raw_sql(
        f"COPY (SELECT 1 as event_id, TIMESTAMP '2024-06-01' as updated_at)"
        f" TO '{root_parquet_path}' (FORMAT PARQUET)"
    )
    _write_corrupt_parquet(executor, parquet_path, kind)

    executor.execute_text(
        CORRUPT_TARGET_MODEL.format(root=root_parquet_path, target=parquet_path)
    )

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert [a.datasource_id for a in stale] == ["target_events"]
    assert stale[0].reason == UNREADABLE_SOURCE_REASON


def test_corrupt_parquet_stale_without_an_expectation(tmp_path):
    """No root can answer the freshness concept, so there is nothing to compare
    a null watermark against - unreadable has to be its own verdict, or a
    corrupt asset reads as fresh and is never rebuilt."""
    executor = Dialects.DUCK_DB.default_executor()
    parquet_path = str(tmp_path / "events.parquet").replace("\\", "/")
    root_parquet_path = str(tmp_path / "root.parquet").replace("\\", "/")

    executor.execute_raw_sql(
        f"COPY (SELECT 1 as event_id) TO '{root_parquet_path}' (FORMAT PARQUET)"
    )
    _write_corrupt_parquet(executor, parquet_path, "truncated")

    executor.execute_text(f"""
        key event_id int;
        property event_id.updated_at datetime;

        root datasource root_src (
            event_id
        )
        grain (event_id)
        file `{root_parquet_path}`;

        datasource target_events (
            event_id,
            updated_at
        )
        grain (event_id)
        file `{parquet_path}`
        freshness by updated_at;
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert [a.datasource_id for a in stale] == ["target_events"]
    assert stale[0].reason == UNREADABLE_SOURCE_REASON


def test_corrupt_parquet_watermark_marks_unreadable(tmp_path):
    executor = Dialects.DUCK_DB.default_executor()
    parquet_path = str(tmp_path / "events.parquet").replace("\\", "/")
    _write_corrupt_parquet(executor, parquet_path, "truncated")

    executor.execute_text(f"""
        key event_id int;
        property event_id.updated_at datetime;

        datasource target_events (
            event_id,
            updated_at
        )
        grain (event_id)
        file `{parquet_path}`
        freshness by updated_at;
        """)

    watermarks = get_freshness_watermarks(
        executor.environment.datasources["target_events"], executor
    )

    assert watermarks.unreadable is True
    assert watermarks.keys["local.updated_at"].value is None


def test_healthy_parquet_is_not_unreadable(tmp_path):
    executor = Dialects.DUCK_DB.default_executor()
    parquet_path = str(tmp_path / "events.parquet").replace("\\", "/")
    executor.execute_raw_sql(
        f"COPY (SELECT 1 as event_id, TIMESTAMP '2024-06-01' as updated_at)"
        f" TO '{parquet_path}' (FORMAT PARQUET)"
    )

    executor.execute_text(f"""
        key event_id int;
        property event_id.updated_at datetime;

        datasource target_events (
            event_id,
            updated_at
        )
        grain (event_id)
        file `{parquet_path}`
        freshness by updated_at;
        """)

    watermarks = get_freshness_watermarks(
        executor.environment.datasources["target_events"], executor
    )

    assert watermarks.unreadable is False
    assert watermarks.keys["local.updated_at"].value == datetime(2024, 6, 1)


class TestIsSchemasMismatchError:
    """Tests for is_schema_mismatch_error function."""

    class MockDialect:
        COLUMN_NOT_FOUND_PATTERN = "does not have a column named"

    class MockDialectNoPattern:
        COLUMN_NOT_FOUND_PATTERN = None

    def test_column_not_found(self) -> None:
        exc = Exception('Binder Error: Table "t" does not have a column named "x"')
        assert is_schema_mismatch_error(exc, self.MockDialect()) is True

    def test_unrelated_error(self) -> None:
        exc = Exception("Some other error")
        assert is_schema_mismatch_error(exc, self.MockDialect()) is False

    def test_no_pattern_configured(self) -> None:
        exc = Exception('Table "t" does not have a column named "x"')
        assert is_schema_mismatch_error(exc, self.MockDialectNoPattern()) is False


def test_freshness_watermarks_missing_column_parquet(tmp_path):
    """Freshness watermark query against parquet with missing column returns None, not exception."""
    executor = Dialects.DUCK_DB.default_executor()
    parquet_path = str(tmp_path / "data.parquet").replace("\\", "/")
    # Write parquet with 'id' and 'value' but no 'updated_at'
    executor.execute_raw_sql(
        f"COPY (SELECT 1 as id, 'hello' as value) TO '{parquet_path}' (FORMAT PARQUET)"
    )

    executor.execute_text(f"""
        key rec_id int;
        property rec_id.updated_at datetime;

        datasource parquet_src (
            rec_id: rec_id,
            updated_at: updated_at
        )
        grain (rec_id)
        file `{parquet_path}`
        freshness by updated_at;
        """)

    datasource = executor.environment.datasources["parquet_src"]
    watermarks = get_freshness_watermarks(datasource, executor)

    assert "local.updated_at" in watermarks.keys
    assert watermarks.keys["local.updated_at"].value is None


def test_get_stale_assets_parquet_missing_column(tmp_path):
    """Parquet datasource with freshness column missing from file is marked stale."""
    executor = Dialects.DUCK_DB.default_executor()
    parquet_path = str(tmp_path / "events.parquet").replace("\\", "/")
    root_parquet_path = str(tmp_path / "root.parquet").replace("\\", "/")

    # Root has updated_at, target parquet has wrong column name
    executor.execute_raw_sql(
        f"COPY (SELECT 1 as event_id, TIMESTAMP '2024-06-01' as updated_at) TO '{root_parquet_path}' (FORMAT PARQUET)"
    )
    executor.execute_raw_sql(
        f"COPY (SELECT 1 as event_id, TIMESTAMP '2024-06-01' as wrong_col) TO '{parquet_path}' (FORMAT PARQUET)"
    )

    executor.execute_text(f"""
        key event_id int;
        property event_id.updated_at datetime;

        root datasource root_src (
            event_id,
            updated_at
        )
        grain (event_id)
        file `{root_parquet_path}`;

        datasource target_events (
            event_id,
            updated_at
        )
        grain (event_id)
        file `{parquet_path}`
        freshness by updated_at;
        """)

    state_store = BaseStateStore()
    stale = state_store.get_stale_assets(executor.environment, executor)

    assert any(a.datasource_id == "target_events" for a in stale)


class TestAbstractWatermarkWithoutRoots:
    """A project that declares no `root` datasource must still report state.

    The probe hides every non-root datasource, so with nothing marked root it
    hides everything and is unanswerable by construction. It used to raise,
    taking the whole snapshot down with "No datasource exists for root concept".
    """

    MODEL = """
key id int;
key session_id string;
property id.created_at datetime;

datasource events (
    id: id,
    session_id: session_id,
    created_at: created_at,
)
grain (id)
query '''
SELECT 1 AS id, 's1' AS session_id, TIMESTAMP '2024-01-01 10:00:00' AS created_at
UNION ALL SELECT 2, 's2', TIMESTAMP '2024-01-02 11:00:00'
''';

auto session_count <- count(session_id) by created_at.date;

datasource daily (
    date: created_at.date,
    session_count: session_count,
)
grain (created_at.date)
address daily
incremental by created_at.date
;
"""

    def _executor(self) -> Executor:
        executor = Dialects.DUCK_DB.default_executor()
        executor.execute_text(self.MODEL)
        return executor

    def test_no_roots_does_not_raise(self) -> None:
        executor = self._executor()
        assert not any(ds.is_root for ds in executor.environment.datasources.values())

        # The regression: this call raised a resolution error.
        BaseStateStore().get_stale_assets(executor.environment, executor)

    def test_unanswerable_expectation_is_recorded_as_absent(self) -> None:
        """Not merely "does not crash" — the concept must be left out entirely.

        The caller keeps a key only `if wm.value is not None`, so a null is how
        "no expectation" is spelled; a bogus value would judge every dependent
        against a number nothing measured.
        """
        executor = self._executor()
        store = BaseStateStore()
        store.get_stale_assets(executor.environment, executor)

        assert store.concept_max_watermarks == {}

    def test_a_warehouse_failure_is_not_swallowed(self) -> None:
        """The distinction the narrow catch exists to preserve: absorbing a
        broken warehouse would empty the expected side, and an asset with
        nothing expected of it reads as FRESH.

        Injected — a real connection failure is not reproducible on demand.
        """
        executor = self._executor()
        boom = RuntimeError("connection reset by peer")

        with (
            patch.object(executor, "execute_ephemeral", side_effect=boom),
            pytest.raises(RuntimeError, match="connection reset"),
        ):
            get_concept_max_watermark_abstract("local.created_at.date", executor, set())

    def test_hidden_datasources_are_restored_after_a_failure(self) -> None:
        """The `finally` must outlive the new `except`: a probe that raises still
        has to put the environment back, or every later probe sees a model with
        no datasources in it."""
        executor = self._executor()
        before = dict(executor.environment.datasources)

        with (
            patch.object(executor, "execute_ephemeral", side_effect=RuntimeError("x")),
            pytest.raises(RuntimeError),
        ):
            get_concept_max_watermark_abstract("local.created_at.date", executor, set())

        assert executor.environment.datasources == before

    def test_a_declared_root_still_produces_an_expectation(self) -> None:
        """The swallow must not hide a working probe: mark the source `root`
        and the same model resolves an expected value."""
        executor = Dialects.DUCK_DB.default_executor()
        executor.execute_text(
            self.MODEL.replace("datasource events (", "root datasource events (", 1)
        )

        store = BaseStateStore()
        store.get_stale_assets(executor.environment, executor)

        assert store.concept_max_watermarks, "a root model must still be measurable"
        assert any(
            wm.value == date(2024, 1, 2) for wm in store.concept_max_watermarks.values()
        )


def test_derived_property_watermark_key_is_its_address(
    duckdb_engine: Executor,
):
    """A derived-property incremental key (``created_at.date``) is emitted
    under its full concept address, and the snapshot's column-binding match is
    an exact address lookup — so the one watermark a reader most wants carries
    both the qualified ``concept_address`` and the physical column that binds
    it, deterministically. A dotted *name* previously fell between the
    exact-address and bare-name rules and rendered unattached.
    """
    from trilogy.execution.state.snapshot import _match_column_binding

    duckdb_engine.execute_text("""
        key order_id int;
        property order_id.created_at datetime;

        datasource orders (
            order_id: order_id,
            order_creation_date: created_at.date
        )
        grain (order_id)
        query '''
        SELECT 1 as order_id, date '2024-01-01' as order_creation_date
        UNION ALL
        SELECT 2 as order_id, date '2024-01-05' as order_creation_date
        '''
        incremental by created_at.date;
        """)

    datasource = duckdb_engine.environment.datasources["orders"]
    watermarks = get_incremental_key_watermarks(datasource, duckdb_engine)

    bound = next(
        col for col in datasource.columns if str(col.alias) == "order_creation_date"
    )
    (key,) = watermarks.keys
    assert key == bound.concept.address == "local.created_at.date"
    assert watermarks.keys[key].type == UpdateKeyType.INCREMENTAL_KEY

    assert _match_column_binding(key, datasource) == (key, "order_creation_date")

    # A key with no bound column keeps its address but reports no column; the
    # table-level sentinel has neither.
    assert _match_column_binding("local.unbound.thing", datasource) == (
        "local.unbound.thing",
        None,
    )
    assert _match_column_binding("update_time", datasource) == (None, None)
