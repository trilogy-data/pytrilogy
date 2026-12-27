import datetime
import json
import os
import random
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import replace as dc_replace
from pathlib import Path
from typing import Any, TypeVar, cast

from trilogy.constants import (
    BUILT_THROUGH_METADATA,
    CONFIG,
    MagicConstants,
    Parsing,
    Rendering,
    logger,
)
from trilogy.core.address_inputs import collect_source_addresses, provider_cte
from trilogy.core.enums import (
    AddressType,
    ComparisonOperator,
    CreateMode,
    FunctionType,
    Granularity,
    IOType,
    PersistMode,
    ValidationScope,
)
from trilogy.core.exceptions import ConfigurationException, QueryTimeoutException
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.author.conditions import Comparison
from trilogy.core.models.author.functions import Function
from trilogy.core.models.author.lineage import Comment
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.core import DataType, ListWrapper, MapWrapper
from trilogy.core.models.datasource.address import Address, StorageValue
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.datasource.freshness import UpdateKeys
from trilogy.core.models.datasource.template import DatasourceTemplate
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.cte import CTE
from trilogy.core.processing.join_padding import may_pad
from trilogy.core.statements.author import (
    STATEMENT_TYPES,
    CallStatement,
    ChartStatement,
    ConceptDeclarationStatement,
    ConceptDerivationStatement,
    CopyStatement,
    CreateStatement,
    FunctionDeclaration,
    ImportStatement,
    KeyMergeStatement,
    MergeStatementV2,
    MockStatement,
    MultiSelectStatement,
    NaturalSelectStatement,
    PersistStatement,
    PropertiesDeclarationStatement,
    PublishStatement,
    RawSQLStatement,
    RowsetDerivationStatement,
    SelectStatement,
    ShowStatement,
    TypeDeclaration,
    ValidateNaturalStatement,
    ValidateStatement,
    call_arg_name,
)
from trilogy.core.statements.execute import (
    PROCESSED_STATEMENT_TYPES,
    MaterializedDataset,
    ProcessedCallStatement,
    ProcessedChartCopyStatement,
    ProcessedChartStatement,
    ProcessedCopyStatement,
    ProcessedCreateStatement,
    ProcessedMockStatement,
    ProcessedNaturalSelectStatement,
    ProcessedPublishStatement,
    ProcessedQuery,
    ProcessedQueryPersist,
    ProcessedRawSQLStatement,
    ProcessedShowStatement,
    ProcessedValidateNaturalStatement,
    ProcessedValidateStatement,
)
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.cancel import resolve_query_canceller
from trilogy.dialect.config import DialectConfig, RetryPolicy
from trilogy.dialect.enums import Dialects
from trilogy.dialect.metadata import (
    handle_concept_declaration,
    handle_datasource,
    handle_import_statement,
    handle_merge_statement,
    handle_processed_show_statement,
    handle_processed_validate_statement,
    handle_publish_statement,
    handle_show_statement_outputs,
)
from trilogy.dialect.mock import handle_processed_mock_statement
from trilogy.dialect.profile import QueryProfiler, profiler_for
from trilogy.dialect.results import BufferedResult, ChartResult, MockResult
from trilogy.engine import (
    EngineConnection,
    ExecutionEngine,
    ResultProtocol,
    SupportsNativePartitionMerge,
    SupportsNativePersist,
    escape_literal_colons,
)
from trilogy.execution.staged_write import is_remote_target, staged_write
from trilogy.execution.validation.common import (
    ValidationTest,
)
from trilogy.hooks.base_hook import BaseHook
from trilogy.parser import parse_text
from trilogy.render import get_dialect_generator
from trilogy.staging import StagingConfig
from trilogy.telemetry.model import (
    DB_SYSTEM,
    QUERY_OPERATORS,
    ROWS_AFFECTED,
    ROWS_IN,
    ROWS_OUT,
    SQL_BYTES,
    Detail,
    Location,
    Operation,
    Span,
    encode_operators,
)
from trilogy.telemetry.tracer import (
    Tracer,
    get_tracer,
    planning_span,
    span,
    statement_span,
    traced_fetch,
)
from trilogy.utility import safe_open, singledispatchmethod

ValidationDatasourceT = TypeVar("ValidationDatasourceT", Datasource, BuildDatasource)

#: Partition values inlined into one refresh filter before it is split across
#: statements. A rendering limit (engines cap statement size and IN-list length),
#: not a scheduling knob — how wide to fan out is the orchestrator's call.
MAX_PARTITION_FILTER_VALUES = 500

# Statement types that produce output (and so are "executable"). Everything else
# parsed from a file (rowset/concept/import/datasource definitions) registers into
# the environment but yields nothing on its own.
GENERATABLE_STATEMENT_TYPES = (
    SelectStatement,
    PersistStatement,
    MultiSelectStatement,
    ShowStatement,
    RawSQLStatement,
    CopyStatement,
    CallStatement,
    ValidateStatement,
    ValidateNaturalStatement,
    NaturalSelectStatement,
    CreateStatement,
    PublishStatement,
    MockStatement,
    ChartStatement,
)

# Human labels for the non-executable (definition) statement kinds, used by CLI
# summaries of files that parse but produce nothing to run.
DEFINITION_STATEMENT_LABELS: tuple[tuple[type, str], ...] = (
    (RowsetDerivationStatement, "rowset"),
    (ConceptDeclarationStatement, "concept"),
    (ConceptDerivationStatement, "concept"),
    (PropertiesDeclarationStatement, "property"),
    (ImportStatement, "import"),
    (Datasource, "datasource"),
    (MergeStatementV2, "merge"),
    (KeyMergeStatement, "merge"),
    (FunctionDeclaration, "function"),
    (TypeDeclaration, "type"),
)


def label_definition_statement(statement: object) -> str:
    for cls, label in DEFINITION_STATEMENT_LABELS:
        if isinstance(statement, cls):
            return label
    return "definition"


def serialize_call_arg(value: Any) -> str | None:
    """A call arg as an argv token; None omits the flag so script defaults apply."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    if isinstance(value, (datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, (list, tuple, dict)):
        return json.dumps(value, default=str)
    return str(value)


_CHART_COPY_SIZE_KEYS = {"width", "height"}
_CHART_COPY_SAVE_KEYS = {"scale": "scale_factor", "ppi": "ppi"}
_CHART_COPY_STYLE_KEYS = {"theme", "background"}
_CHART_COPY_ALLOWED = (
    _CHART_COPY_SIZE_KEYS | _CHART_COPY_SAVE_KEYS.keys() | _CHART_COPY_STYLE_KEYS
)


def _chart_copy_options(
    options: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], str | None, str | None]:
    if not options:
        return {}, {}, None, None
    unknown = set(options) - _CHART_COPY_ALLOWED
    if unknown:
        raise ValueError(
            f"Unknown copy option(s) for chart output: {sorted(unknown)}."
            f" Allowed: {sorted(_CHART_COPY_ALLOWED)}"
        )
    size_props = {k: options[k] for k in _CHART_COPY_SIZE_KEYS if k in options}
    save_kwargs = {
        dest: options[src]
        for src, dest in _CHART_COPY_SAVE_KEYS.items()
        if src in options
    }
    return size_props, save_kwargs, options.get("theme"), options.get("background")


# DuckDB aborts the loser of a concurrent catalog write with this marker. It is
# reachable from ordinary use: a directory-wide probe or refresh evaluates
# scripts on a thread pool, and every executor runs the same DuckDB setup DDL on
# connect. Against an in-memory database each executor owns a private catalog so
# they never meet; against an on-disk one they all write the same catalog.
_CATALOG_WRITE_CONFLICT = "write-write conflict"
_SETUP_CONFLICT_ATTEMPTS = 5


# INSTALL and CREATE EXTENSION REPOSITORY write shared files under
# ~/.duckdb, outside any catalog, so concurrent executors on a cold extension
# directory race on them ("Could not remove file ...repo.json") whatever
# database they use. Serializing setup in-process settles it; after the first
# executor installs, the rest only LOAD, so the lock is held briefly.
_DUCKDB_SETUP_LOCK = threading.RLock()


def _is_catalog_write_conflict(error: BaseException) -> bool:
    return _CATALOG_WRITE_CONFLICT in str(error)


# The physical type a managed parquet write pins each numeric kind to. Integers
# go to BIGINT, not the declared `int`, so a wide id or count cannot overflow.
_PARQUET_WRITE_TYPES: dict[DataType, str] = {
    DataType.INTEGER: "BIGINT",
    DataType.BIGINT: "BIGINT",
    DataType.FLOAT: "DOUBLE",
    DataType.DOUBLE: "DOUBLE",
}


def _copy_format_options(
    target_type: IOType, storage: Mapping[str, StorageValue] | None = None
) -> str:
    if target_type == IOType.PARQUET:
        # Option names in STORAGE_OPTIONS are DuckDB's own COPY options.
        return ", ".join(
            ["FORMAT PARQUET"]
            + [
                f"{k.upper()} {_copy_option_value(v)}"
                for k, v in (storage or {}).items()
            ]
        )
    if target_type == IOType.CSV:
        return "FORMAT CSV, HEADER"
    if target_type == IOType.JSON:
        return "FORMAT JSON, ARRAY true"
    raise NotImplementedError(f"Unsupported IO Type {target_type}")


def _copy_option_value(value: StorageValue) -> str:
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value).lower() if isinstance(value, bool) else str(value)


def _local_stage_reader(target_type: IOType, path: str) -> str:
    """Read an audited local file back for the write-through, typed so the
    published bytes say what the audited ones did: CSV is read as text, since
    sniffing would turn '001' into 1."""
    if target_type == IOType.PARQUET:
        return f"read_parquet('{path}')"
    if target_type == IOType.CSV:
        return f"read_csv('{path}', header = true, all_varchar = true)"
    return f"read_json('{path}', format = 'array')"


def _affected_rows(result: ResultProtocol) -> int | None:
    """Rows a write changed, where the driver counted them."""
    from sqlalchemy.engine import CursorResult

    if not isinstance(result, CursorResult) or result.returns_rows:
        return None
    return result.rowcount if result.rowcount >= 0 else None


def _fire_cancel(fired: threading.Event, cancel: Callable[[], None]) -> None:
    """Timer body for a query timeout: record that we cancelled, then cancel.

    The flag is set first so the executing thread can never see the driver's
    abort error without also seeing why it happened."""
    fired.set()
    cancel()


class Executor:
    def __init__(
        self,
        dialect: Dialects,
        engine: ExecutionEngine,
        environment: Environment | None = None,
        rendering: Rendering | None = None,
        hooks: list[BaseHook] | None = None,
        config: DialectConfig | None = None,
        staging: StagingConfig | None = None,
        chart_theme: str | None = None,
        datasource_transform: Callable[[Datasource], None] | None = None,
        query_timeout: float | None = None,
        parquet_options: Mapping[str, StorageValue] | None = None,
    ):

        self.dialect: Dialects = dialect
        # Seconds a single statement may run before the driver is asked to
        # cancel it. None (the default) means unbounded. Read by connect(), so
        # it has to be set before the connection is opened.
        self.query_timeout = query_timeout
        self._cancel_query: Callable[[], None] | None = None
        self.engine = engine
        self.environment = environment or Environment()
        # Physical-address rewrite (e.g. deployment-env prefixing) applied to
        # every datasource after parse, before statement processing.
        self.datasource_transform = datasource_transform
        self.generator: BaseDialect
        self.logger = logger
        self.hooks = hooks
        self.config = config
        self.staging = staging or StagingConfig()
        # Project-wide parquet write options (trilogy.toml [parquet]); a
        # datasource's own `storage (...)` wins key by key.
        self.parquet_options = dict(parquet_options or {})
        # default theme for chart copy output (from trilogy.toml [report].theme);
        # a per-statement copy (theme=...) overrides it
        self.chart_theme = chart_theme
        self._instance_id = str(uuid.uuid4())
        # transaction this executor implicitly opened (see _flush_transaction)
        self._owned_transaction: Any = None
        self.generator = get_dialect_generator(
            self.dialect,
            rendering,
            config,
            staging=self.staging,
            instance_id=self._instance_id,
        )
        self.connection = self.connect()
        # rendered source SQL -> temp table holding its rows
        self._validation_datasource_cache: dict[str, str] | None = None
        self._validation_temp_tables: list[str] = []
        # True while a build runs with its datasource's `assert` clauses
        # deliberately skipped (refresh --skip-validation).
        self._assertions_suspended = False
        # targets whose build in progress can pad a row (`may_pad`), with the
        # select of their keys alone
        self._padded_builds: dict[str, SelectStatement | None] = {}
        # What a parquet asset being built is current to (see stamping_builds).
        self._built_through: str | None = None
        # None until telemetry first asks for operator detail; then whether
        # the engine agreed to keep profiles for this connection.
        self._profiling: bool | None = None
        self._pending_profile: tuple[Tracer, Span, QueryProfiler] | None = None
        # TODO: make generic
        if self.dialect == Dialects.DATAFRAME:
            self.engine.setup(self.environment, self.connection)
        # Setup DuckDB extensions
        if self.dialect == Dialects.DUCK_DB:
            self._setup_duckdb_python_datasources()
            self._setup_duckdb_gcs()
            self._setup_duckdb_spatial()
            self._setup_duckdb_sandbox()

    def connect(self) -> EngineConnection:
        self.connection = self.engine.connect()
        self.connected = True
        self._owned_transaction = None
        if self.query_timeout is not None:
            self._cancel_query = resolve_query_canceller(self.connection)
            if self._cancel_query is None:
                raise ConfigurationException(
                    f"A query timeout was requested, but the {self.dialect.value} "
                    "driver exposes no way to cancel a running statement. Remove "
                    "the timeout rather than let it silently not apply."
                )
        return self.connection

    def commit(self) -> None:
        """Commit the open transaction on this executor's connection."""
        self.connection.commit()
        self._owned_transaction = None

    def _flush_transaction(self) -> None:
        """Commit work in a transaction this executor implicitly opened.

        Drivers auto-begin on the first statement and roll back on close, so
        without this every CREATE/persist would be discarded when the executor
        closes. A transaction the caller opened themselves is left alone."""
        owned = self._owned_transaction
        self._owned_transaction = None
        if owned is None or not owned.is_active:
            return
        if self.connection.get_transaction() is not owned:
            return
        self.connection.commit()

    def _rollback_transaction(self) -> None:
        """Discard work in a transaction this executor implicitly opened.

        A statement that fails mid-write leaves the transaction aborted on
        engines with transactional DDL (DuckDB, postgres): every later statement
        on the connection errors until it is rolled back, and the DDL that ran
        before the failure (an OVERWRITE's CREATE OR REPLACE) must not ride
        along with whatever commits next. Rolling back is what keeps the
        previous table intact on those engines."""
        owned = self._owned_transaction
        self._owned_transaction = None
        if owned is None or not owned.is_active:
            return
        if self.connection.get_transaction() is not owned:
            return
        self.connection.rollback()

    def _execute_setup_ddl(self, sql: str) -> None:
        """Run connect-time DuckDB setup, retrying a lost catalog race.

        Every executor issues this same DDL on connect, so N of them sharing one
        on-disk warehouse collide and DuckDB aborts all but the winner. The
        statements are idempotent, so retrying settles it. The whole block is
        re-run rather than the conflict being swallowed: the rollback also drops
        session state set alongside the DDL (the per-instance ``uv_run`` temp
        dir variable), which the macro body then reads at query time.
        """
        for attempt in range(_SETUP_CONFLICT_ATTEMPTS):
            try:
                with _DUCKDB_SETUP_LOCK:
                    self.execute_raw_sql(sql)
                    self.commit()
                return
            except Exception as e:
                if not _is_catalog_write_conflict(e):
                    raise
                self.connection.rollback()
                self._owned_transaction = None
                if attempt == _SETUP_CONFLICT_ATTEMPTS - 1:
                    raise
                # Jittered, or the same losers collide again on every retry.
                time.sleep(random.uniform(0.01, 0.05) * (attempt + 1))

    def _duckdb_macro_exists(self, name: str, marker: str) -> bool:
        """Whether a macro is already defined with a body containing ``marker``.

        Read-only, so it never joins the catalog write contention it exists to
        avoid. A failed lookup reports False: the caller then attempts the write
        and finds out for real.

        Leaves the connection's transactional state exactly as it found it. A
        read that implicitly opens a transaction and leaves it open is not
        harmless here: ``_execute_with_retry`` claims ownership of a transaction
        only when the statement itself began one, so an already-open transaction
        makes every later write look caller-managed, and ``_flush_transaction``
        then declines to commit and ``close`` discards the lot. That failure is
        silent — a refresh reports success having written nothing.
        """
        from sqlalchemy import text

        # Everything is inside the guard, including reading and restoring the
        # transaction state: this is only an optimization, and every way it can
        # fail — a connection that does not expose transactions, an unreadable
        # catalog — has the same right answer, which is to go do the write.
        try:
            implicit = not self.connection.in_transaction()
            try:
                rows = self.connection.execute(
                    text(
                        "select macro_definition from duckdb_functions() "
                        "where function_name = :name"
                    ),
                    {"name": name},
                ).fetchall()
            finally:
                if implicit and self.connection.in_transaction():
                    self.connection.rollback()
        except Exception:
            return False
        return any(row[0] and marker in row[0] for row in rows)

    def _duckdb_in_memory(self) -> bool:
        from sqlalchemy.engine import Engine

        return isinstance(self.engine, Engine) and self.engine.url.database in (
            None,
            "",
            ":memory:",
        )

    def _setup_duckdb_python_datasources(self) -> None:
        """Setup DuckDB macro for Python script datasources."""
        import sys

        from trilogy.dialect.config import DuckDBConfig, PythonDatasourceTransport
        from trilogy.dialect.duckdb import (
            PYTHON_DATASOURCE_GUARD_MARKER,
            get_python_datasource_setup_sql,
            loaded_vgi_version,
            vgi_setup_sql,
        )

        # A read-only handle can't CREATE the guard macro — and python
        # datasources (which need write access) are unusable anyway, so skip it.
        if isinstance(self.config, DuckDBConfig) and self.config.read_only:
            return
        enabled = (
            isinstance(self.config, DuckDBConfig)
            and self.config.enable_python_datasources
        )
        # The disabled form is a pure error guard: no extensions to load and no
        # session state to establish, so an already-defined one is correct as it
        # stands and the write can be skipped outright. That is the default and
        # the overwhelmingly common case, so concurrent executors sharing an
        # on-disk warehouse normally never contend for the catalog at all.
        # The enabled form cannot take this shortcut — it must LOAD extensions
        # and SET the per-instance temp dir variable in every new session.
        # A fresh in-memory catalog cannot hold the macro yet, so skip the lookup.
        if (
            not enabled
            and not self._duckdb_in_memory()
            and self._duckdb_macro_exists("uv_run", PYTHON_DATASOURCE_GUARD_MARKER)
        ):
            return
        is_windows = sys.platform == "win32"
        if (
            enabled
            and isinstance(self.config, DuckDBConfig)
            and self.config.python_datasource_transport == PythonDatasourceTransport.VGI
        ):
            # Checked under the lock, or two cold executors both FORCE INSTALL.
            with _DUCKDB_SETUP_LOCK:
                installed = loaded_vgi_version(self.connection, "installed")
                self._execute_setup_ddl(vgi_setup_sql(installed))
            return
        self._execute_setup_ddl(
            get_python_datasource_setup_sql(
                enabled, is_windows, self._instance_id, self.staging
            )
        )

    def _setup_duckdb_gcs(self) -> None:
        """Setup DuckDB GCS extension with application default credentials."""
        from trilogy.dialect.config import DuckDBConfig
        from trilogy.dialect.duckdb import get_gcs_setup_sql

        enabled = isinstance(self.config, DuckDBConfig) and self.config.enable_gcs
        if not enabled:
            return
        sql = get_gcs_setup_sql(enabled)
        if sql:
            # CREATE SECRET is a catalog write, so it races the same way.
            self._execute_setup_ddl(sql)

    def _setup_duckdb_spatial(self) -> None:
        """Setup DuckDB spatial extension for geospatial functions."""
        from trilogy.dialect.config import DuckDBConfig

        enabled = isinstance(self.config, DuckDBConfig) and self.config.enable_spatial
        if not enabled:
            return
        with _DUCKDB_SETUP_LOCK:
            self.execute_raw_sql("INSTALL spatial;")
            self.execute_raw_sql("LOAD spatial;")
            self.commit()

    def _setup_duckdb_sandbox(self) -> None:
        """Last setup step: later statements cannot touch files outside the
        root or undo these settings (lock_configuration)."""
        from trilogy.dialect.config import DuckDBConfig

        if not isinstance(self.config, DuckDBConfig) or not self.config.sandbox_root:
            return
        root = Path(self.config.sandbox_root).as_posix().rstrip("/").replace("'", "''")
        self.execute_raw_sql(f"SET allowed_directories = ['{root}/'];")
        self.execute_raw_sql("SET enable_external_access = false;")
        self.execute_raw_sql("SET lock_configuration = true;")
        self.commit()

    def close(self) -> None:
        self.generator.teardown()
        if self.connected:
            self.collect_query_profile()
            self._flush_transaction()
            self.connection.close()
        self.engine.dispose(close=True)
        if self.dialect == Dialects.DUCK_DB and CONFIG.collect_on_close:
            import gc

            gc.collect()
        self.connected = False

    @contextmanager
    def validation_scope(self) -> Generator[None, None, None]:
        if self._validation_datasource_cache is not None:
            yield
            return

        self._validation_datasource_cache = {}
        self._validation_temp_tables = []
        try:
            yield
        finally:
            quote = self.generator.QUOTE_CHARACTER
            for table_name in reversed(self._validation_temp_tables):
                try:
                    self.execute_raw_sql(
                        f"DROP TABLE IF EXISTS {quote}{table_name}{quote}"
                    )
                except Exception as e:
                    self.logger.debug(
                        "Failed to drop validation temp table %s: %s", table_name, e
                    )
            self._validation_datasource_cache = None
            self._validation_temp_tables = []

    def get_validation_cached_datasource(
        self, datasource: ValidationDatasourceT
    ) -> ValidationDatasourceT:
        cache = self._validation_datasource_cache
        if cache is None or self.dialect != Dialects.DUCK_DB:
            return datasource

        address = datasource.address
        if not isinstance(address, Address) or not address.type.is_program:
            return datasource

        # Keyed by the rendered source, not the datasource: one script imported
        # under many aliases runs once per validation scope.
        source_sql = self.generator.render_address(address)
        table_name = cache.get(source_sql)
        if table_name is None:
            table_name = f"__trilogy_validation_cache_{len(cache)}"
            quote = self.generator.QUOTE_CHARACTER
            self.execute_raw_sql(
                f"CREATE TEMP TABLE {quote}{table_name}{quote} AS SELECT * FROM {source_sql}"
            )
            cache[source_sql] = table_name
            self._validation_temp_tables.append(table_name)

        cached_address = Address(location=table_name, type=AddressType.TABLE)
        cached_datasource: Datasource | BuildDatasource
        if isinstance(datasource, Datasource):
            cached_datasource = datasource.duplicate()
            cached_datasource.address = cached_address
        else:
            cached_datasource = dc_replace(datasource, address=cached_address)
        return cast(ValidationDatasourceT, cached_datasource)

    def update_datasource(
        self,
        datasource: Datasource,
        keys: UpdateKeys | None = None,
        dry_run: bool = False,
        partitions: list | None = None,
        check_assertions: bool = True,
    ) -> str | None:
        """Update a datasource with optional filtering based on update keys.

        Returns the compiled persist SQL, or None if not applicable.

        ``partitions`` narrows the refresh to specific slices of a partitioned
        datasource (see ``StaleAsset.partitions``). The staged partitioned append
        replaces exactly the keys the select produces, so N slices cost one
        statement and healthy neighbours are untouched — a hole in the middle of
        a range is filled without rebuilding the range. Slice count is chunked
        only to keep the rendered filter within statement-size limits; how wide
        to fan out is the orchestrator's call, not this method's.

        ``check_assertions=False`` builds without evaluating the datasource's
        ``assert`` clauses (``refresh --skip-validation``); it is logged, since
        overriding a guard must never be silent.
        """
        if not check_assertions and datasource.assertions and not dry_run:
            self.logger.warning(
                "Skipping %d assertion(s) on %s: validation disabled for this build",
                len(datasource.assertions),
                datasource.identifier,
            )
        with self._assertions_suspended_if(not check_assertions):
            chunks = self._partition_chunks(partitions)
            if chunks is not None:
                rendered = [
                    sql
                    for chunk in chunks
                    if (
                        sql := self._update_datasource_once(
                            datasource, None, dry_run, chunk
                        )
                    )
                ]
                # No chunks means no stale slices, which means nothing to
                # refresh — never an unfiltered rebuild.
                return "\n".join(rendered) if rendered else None
            return self._update_datasource_once(datasource, keys, dry_run, None)

    @contextmanager
    def _assertions_suspended_if(self, suspend: bool) -> Generator[None, None, None]:
        previous = self._assertions_suspended
        self._assertions_suspended = previous or suspend
        try:
            yield
        finally:
            self._assertions_suspended = previous

    @contextmanager
    def stamping_builds(self, built_through: str | None) -> Generator[None, None, None]:
        """Record this in the footer of a parquet asset built inside the block,
        where a build of no rows leaves it nowhere else to be read from."""
        previous = self._built_through
        self._built_through = built_through
        try:
            yield
        finally:
            self._built_through = previous

    def _partition_chunks(self, partitions: list | None) -> list[list] | None:
        """Split a slice list into statement-sized chunks, or None if unsliced.

        An empty list is NOT unsliced: "no stale slices" must never render as
        "no filter", which would rebuild the whole table."""
        if partitions is None:
            return None
        cap = MAX_PARTITION_FILTER_VALUES
        return [partitions[i : i + cap] for i in range(0, len(partitions), cap)]

    def _update_datasource_once(
        self,
        datasource: Datasource,
        keys: UpdateKeys | None,
        dry_run: bool,
        partitions: list | None,
    ) -> str | None:
        from trilogy.execution.state.partitions import partition_filter

        if partitions is not None:
            # Slices REPLACE the incremental filter rather than narrowing it: a
            # missing slice may hold rows older than the watermark, and ANDing
            # the two would exclude the rows the refresh exists to write.
            where = partition_filter(datasource, self.environment, partitions)
            if where is None:
                return None
        else:
            where = keys.to_where_clause(self.environment) if keys else None
        # Skip CREATE for file-backed datasources (parquet, csv, etc.) - the file is the source
        is_file_backed = (
            isinstance(datasource.address, Address) and datasource.address.is_file
        )
        if not dry_run and not is_file_backed:
            create_stmt = CreateStatement(
                scope=ValidationScope.DATASOURCES,
                # Identifier, not name: the target is looked up in
                # ``environment.datasources``, which is keyed by identifier, so a
                # bare name misses every imported datasource.
                targets=[datasource.identifier],
                create_mode=CreateMode.CREATE_IF_NOT_EXISTS,
            )
            self.execute_statement(create_stmt)
        select_stmt = datasource.create_update_statement(
            self.environment, where, line_no=None
        )
        # APPEND when the refresh is scoped — to incremental keys, or to slices.
        # OVERWRITE on a scoped refresh would drop everything outside the scope.
        persist_mode = (
            PersistMode.APPEND
            if ((keys and keys.keys) or partitions)
            else PersistMode.OVERWRITE
        )
        statement = PersistStatement(
            datasource=datasource,
            select=select_stmt,
            persist_mode=persist_mode,
            # A declared partitioning makes an incremental append idempotent per
            # slice: the dialect replaces the partitions this select covers
            # instead of blindly adding rows to them.
            partition_by=(
                datasource.partition_by if persist_mode == PersistMode.APPEND else []
            ),
        )
        generated = self._generate([statement])
        if not generated:
            return None
        processed = generated[0]
        if not dry_run:
            self.execute_query(processed)
        if isinstance(processed, ProcessedQueryPersist):
            return self.generator.compile_statement(processed)
        return None

    def _generate(
        self, statements: Sequence[STATEMENT_TYPES]
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        """Process author statements against this executor's environment/hooks.
        Non-generatable members of the union are rejected by the generator."""
        if len(statements) != 1:
            with span("plan", Operation.PLAN):
                return self._generate_queries(statements)
        with planning_span() as planned:
            output = self._generate_queries(statements)
            planned(output)
        return output

    def _generate_queries(
        self, statements: Sequence[STATEMENT_TYPES]
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        return self.generator.generate_queries(
            self.environment, statements, hooks=self.hooks  # type: ignore[arg-type]
        )

    def _generate_sql(self, statements: Sequence[STATEMENT_TYPES]) -> list[str]:
        return [self.generator.compile_statement(x) for x in self._generate(statements)]

    def execute_statement(
        self,
        statement: PROCESSED_STATEMENT_TYPES | STATEMENT_TYPES,
    ) -> ResultProtocol | None:
        with statement_span(type(statement).__name__, statement):
            if isinstance(statement, STATEMENT_TYPES):
                generate = self._generate([statement])
                if not generate:
                    return None
                statement = generate[0]

            if not isinstance(statement, PROCESSED_STATEMENT_TYPES):
                return None

            return self.execute_query(statement)

    @singledispatchmethod
    def execute_query(self, query) -> ResultProtocol | None:
        raise NotImplementedError(f"Cannot execute type {type(query)}")

    @execute_query.register
    def _(self, query: Comment) -> ResultProtocol | None:
        return None

    @execute_query.register
    def _(self, query: ConceptDeclarationStatement) -> ResultProtocol | None:
        return handle_concept_declaration(query)

    @execute_query.register
    def _(self, query: Datasource) -> ResultProtocol | None:
        return handle_datasource(query)

    @execute_query.register
    def _(self, query: DatasourceTemplate) -> ResultProtocol | None:
        return MockResult([{"name": query.name}], ["name"])

    @execute_query.register
    def _(self, query: str) -> ResultProtocol | None:
        results = self.execute_text(query)
        if results:
            return results[-1]
        return None

    # Author statements with a SQL form: generate, then execute the processed
    # statement the generator produced.
    @execute_query.register(SelectStatement)
    @execute_query.register(PersistStatement)
    @execute_query.register(ShowStatement)
    @execute_query.register(ValidateNaturalStatement)
    @execute_query.register(NaturalSelectStatement)
    def _(
        self,
        query: (
            SelectStatement
            | PersistStatement
            | ShowStatement
            | ValidateNaturalStatement
            | NaturalSelectStatement
        ),
    ) -> ResultProtocol | None:
        return self.execute_query(self._generate([query])[0])

    @execute_query.register
    def _(self, query: RawSQLStatement) -> ResultProtocol | None:
        return self.execute_write_sql(query.text)

    @execute_query.register
    def _(self, query: ProcessedShowStatement) -> ResultProtocol | None:
        return handle_processed_show_statement(
            query,
            [
                self.generator.compile_statement(x)
                for x in query.output_values
                if isinstance(x, (ProcessedQuery, ProcessedQueryPersist))
            ],
        )

    @execute_query.register
    def _(self, query: ProcessedValidateStatement) -> ResultProtocol | None:
        return handle_processed_validate_statement(
            query, self.generator, self.validate_environment
        )

    @execute_query.register
    def _(self, query: ProcessedValidateNaturalStatement) -> ResultProtocol | None:
        # The expected select was compiled at generate time (the free tier);
        # the LLM loop only runs under `trilogy unit/integration --include-type
        # agent`, never during normal execution.
        return MockResult(
            values=[
                {
                    "label": query.name or "",
                    "question": query.question,
                    "status": (
                        "skipped - agent validation runs under trilogy "
                        "unit/integration --include-type agent"
                    ),
                }
            ],
            columns=["label", "question", "status"],
        )

    @execute_query.register
    def _(self, query: ProcessedNaturalSelectStatement) -> ResultProtocol | None:
        from trilogy.scripts.validate_agent import execute_natural_select

        return execute_natural_select(self, query.question)

    @execute_query.register
    def _(self, query: ProcessedMockStatement) -> ResultProtocol | None:

        return handle_processed_mock_statement(query, self.environment, self)

    @execute_query.register
    def _(self, query: ProcessedCreateStatement) -> ResultProtocol | None:
        return self.execute_write_statements(self.generator.compile_statements(query))

    @execute_query.register
    def _(self, query: ProcessedPublishStatement) -> ResultProtocol | None:
        return handle_publish_statement(query, self.environment)

    @execute_query.register
    def _(self, query: ImportStatement) -> ResultProtocol | None:
        return handle_import_statement(query)

    @execute_query.register
    def _(self, query: MergeStatementV2) -> ResultProtocol | None:
        return handle_merge_statement(query, self.environment)

    @execute_query.register
    def _(self, query: ProcessedRawSQLStatement) -> ResultProtocol | None:
        return self.execute_write_sql(query.text)

    def _prepare_query_sources(self, query: ProcessedQuery) -> None:
        """Let the dialect materialize sources it can only reference by name.

        DuckDB reads python scripts and files lazily in the query itself;
        BigQuery has to stage them first. Runs before compilation because
        rendering the source assumes the staged artifact's name.
        """
        if not self.generator.REQUIRES_SOURCE_PREPARATION:
            return
        addresses = collect_source_addresses(query.ctes)
        if addresses:
            self.generator.prepare_sources(addresses, self)

    def compile_for_execution(self, query: ProcessedQuery) -> str:
        """Compile a statement that is about to run, rather than be displayed.

        The only place the dialect's ``prepare_sources`` hook fires, so every
        path that turns a processed statement into SQL it then executes — plain
        selects, persists, copies, chart layers — must come through here.
        ``generator.compile_statement`` stays side-effect free for the paths
        that only render SQL (``generate_sql``, `show`, metadata)."""
        with span("compile", Operation.COMPILE):
            self._read_input_values(query)
            self._prepare_query_sources(query)
            return self.generator.compile_statement(query)

    def _read_input_values(self, query: ProcessedQuery) -> None:
        """Read the distinct values a joined source supplies a source's inputs
        with, where the source cannot be called per row in the query itself
        (a program, or a table function without ``LATERAL``): it is then
        called once per value."""
        for cte in query.ctes:
            if not isinstance(cte, CTE) or cte.input_provider is None:
                continue
            address = cte.source_address
            if not isinstance(address, Address) or self.generator.calls_laterally(
                address
            ):
                continue
            provider = cte.input_provider
            if self.generator.REQUIRES_SOURCE_PREPARATION and isinstance(
                provider.datasource.address, Address
            ):
                self.generator.prepare_sources([provider.datasource.address], self)
            sql = self.generator.render_cte(
                provider_cte(provider, f"{cte.name}_inputs")
            ).statement
            result = self.execute_raw_sql(sql)
            column_for = {c.safe_address: column for column, c in provider.columns}
            keys = result.keys()
            names = [column_for[key] for key in keys]
            cte.input_values = [dict(zip(names, row)) for row in result.fetchall()]

    @execute_query.register
    def _(self, query: ProcessedQuery) -> ResultProtocol | None:
        sql = self.compile_for_execution(query)
        output = self.execute_raw_sql(sql, local_concepts=query.local_concepts)
        return output

    def _address_type_to_io_type(self, addr_type: AddressType) -> IOType:
        if addr_type == AddressType.PARQUET:
            return IOType.PARQUET
        elif addr_type == AddressType.CSV:
            return IOType.CSV
        raise NotImplementedError(f"File persist not supported for type {addr_type}")

    @execute_query.register
    def _(self, query: ProcessedQueryPersist) -> ResultProtocol | None:
        # a select that can pad a row is audited for the NULL key it would write
        padded = may_pad(query.ctes) and bool(query.datasource.grain.components)
        key = query.datasource.identifier
        if padded:
            self._padded_builds[key] = query.key_rows
        try:
            return self._persist(query)
        finally:
            self._padded_builds.pop(key, None)

    def _persist(self, query: ProcessedQueryPersist) -> ResultProtocol | None:
        # Check if target is a file - convert to CopyStatement
        addr = query.output_to.address
        if addr.is_file:
            io_type = self._address_type_to_io_type(addr.type)
            appending = query.persist_mode == PersistMode.APPEND
            if appending and query.partition_by:
                raise NotImplementedError(
                    "Cannot append to a partitioned file target"
                    f" '{addr.location}': replacing one slice means rewriting"
                    " the whole file, and the partition keys are columns in it"
                    " rather than a directory layout. Persist to a table, or"
                    " drop the `partition by` clause."
                )
            # Build column alias mapping from datasource columns
            column_aliases: dict[str, str] = {}
            for col in query.datasource.columns:
                if col.is_concrete and isinstance(col.alias, str):
                    column_aliases[col.concept.address] = col.alias
            copy_statement = ProcessedCopyStatement(
                output_columns=query.output_columns,
                ctes=query.ctes,
                base=query.base,
                hidden_columns=query.hidden_columns,
                limit=query.limit,
                order_by=query.order_by,
                local_concepts=query.local_concepts,
                locally_derived=query.locally_derived,
                target=addr.write_location or addr.location,
                target_type=io_type,
                column_aliases=column_aliases,
                append_to=addr if appending else None,
                datasource=query.datasource,
            )
            prior = self._collect_prior_values(query.datasource)
            verify: Callable[[str], None] | None = None
            if self._audits(query.datasource):
                verify = lambda staged: self._check_assertions(
                    query.datasource, Address(location=staged, type=addr.type), prior
                )
            self._execute_copy(copy_statement, verify=verify)
            if query.persist_mode == PersistMode.OVERWRITE:
                self.environment.add_datasource(query.datasource)
            return None

        output = self._execute_persist(query)

        if query.persist_mode == PersistMode.OVERWRITE:
            self.environment.add_datasource(query.datasource)
        return output

    def _audits(self, datasource: Datasource) -> bool:
        return (
            bool(datasource.assertions) or datasource.identifier in self._padded_builds
        ) and not self._assertions_suspended

    def _collect_prior_values(self, datasource: Datasource):
        """The ``prior(...)`` side of the datasource's assertions, read before
        the write replaces the asset. None when there is nothing to check."""
        if not self._audits(datasource):
            return None
        from trilogy.execution.assertions import collect_prior_values

        return collect_prior_values(self, datasource)

    def _check_assertions(
        self, datasource: Datasource, new_address: Address, prior
    ) -> None:
        if not self._audits(datasource):
            return
        from trilogy.execution.assertions import check_assertions, check_grain_keys

        if datasource.identifier in self._padded_builds:
            check_grain_keys(
                self,
                datasource,
                new_address,
                self._padded_builds[datasource.identifier],
            )
        if datasource.assertions:
            check_assertions(self, datasource, new_address, prior)

    def _write_persist(self, query: ProcessedQueryPersist, verify) -> ResultProtocol:
        """Offer the write to the engine's own API, then fall back to SQL.

        ``verify`` runs after the rows are written and before the SQL path
        commits. A native writer has already committed by the time it returns,
        so there it can only report; it still raises so the run fails."""
        if isinstance(self.engine, SupportsNativePersist):
            native = self.engine.execute_persist(query, self)
            if native is not None:
                verify()
                return native
        return self.execute_write_statements(
            self.generator.compile_statements(query),
            local_concepts=query.local_concepts,
            verify=verify,
        )

    def _execute_persist(self, query: ProcessedQueryPersist) -> ResultProtocol:
        """Write, audit, publish.

        Source preparation runs first either way — a native writer still reads
        through whatever the dialect had to stage (BigQuery's python datasources
        land in GCS before any job can name them), and it renders its select
        from the same processed statement.

        On an engine with transactional DDL an audited build is checked inside
        the write transaction, so a failure rolls the write back. Elsewhere the
        build is written to a staging table, checked there, and swapped in
        (``_execute_staged_persist``); an unaudited build runs as before."""
        datasource = query.datasource
        prior = self._collect_prior_values(datasource)
        self._prepare_query_sources(query)
        if self._audits(datasource) and not self.generator.TRANSACTIONAL_DDL:
            return self._execute_staged_persist(query, prior)
        return self._write_persist(
            query,
            lambda: self._check_assertions(datasource, query.output_to.address, prior),
        )

    def _staged_address(self, address: Address, suffix: str = "") -> Address:
        return dc_replace(
            address,
            location=self.generator.staged_table_location(
                address.location, uuid.uuid4().hex[:8] + suffix
            ),
        )

    def _execute_staged_persist(
        self, query: ProcessedQueryPersist, prior
    ) -> ResultProtocol:
        """Land the build in a staging table beside the target, audit it there,
        then publish with the dialect's swap. The ordinary write machinery runs
        unchanged against the retargeted statement; only the destination
        differs. An unpartitioned append is applied to a clone of the target
        so the audit sees the whole new asset; a partitioned one must publish
        only its own slices, and takes ``_execute_staged_partition_append``.

        The staging table is dropped whatever happens; a failed drop is logged
        rather than raised, so it never masks the result of the build."""
        if query.persist_mode == PersistMode.APPEND and query.partition_by:
            return self._execute_staged_partition_append(query, prior)
        dialect = self.generator
        datasource = query.datasource
        address = query.output_to.address
        staged = self._staged_address(address)
        retargeted = dc_replace(
            query,
            output_to=MaterializedDataset(address=staged),
            datasource=datasource.duplicate().repoint(staged),
        )
        try:
            if query.persist_mode == PersistMode.APPEND:
                self.execute_write_statements(
                    dialect.render_table_clone(address.location, staged.location)
                )
            result = self._write_persist(retargeted, lambda: None)
            self._check_assertions(datasource, staged, prior)
            self.execute_write_statements(
                dialect.render_table_swap(
                    address.location,
                    staged.location,
                    replace=query.create_mode != CreateMode.CREATE,
                )
            )
        finally:
            self._drop_staged_table(staged.location)
        return result

    def _execute_staged_partition_append(
        self, query: ProcessedQueryPersist, prior
    ) -> ResultProtocol:
        """An audited partitioned append: the select lands once in a rows
        table shaped like the target, is merged into a clone of the target
        for the audit, and is then merged into the target itself. The publish
        touches only the slices the select produced, so a slice another writer
        published between the clone and the merge is kept rather than
        overwritten by the clone's snapshot of it."""
        dialect = self.generator
        datasource = query.datasource
        address = query.output_to.address
        rows = self._staged_address(address, "_rows")
        clone = self._staged_address(address)
        try:
            self.execute_write_statements(
                [
                    *dialect.render_empty_copy(address.location, rows.location),
                    dialect.render_insert_into(query, rows.location),
                ],
                local_concepts=query.local_concepts,
            )
            self.execute_write_statements(
                dialect.render_table_clone(address.location, clone.location)
            )
            self._merge_partitions(rows.location, clone.location, query.partition_by)
            self._check_assertions(datasource, clone, prior)
            self._merge_partitions(rows.location, address.location, query.partition_by)
        finally:
            self._drop_staged_table(clone.location)
            self._drop_staged_table(rows.location)
        return BufferedResult([], [])

    def _merge_partitions(self, rows: str, into: str, partition_by: list[str]) -> None:
        if isinstance(
            self.engine, SupportsNativePartitionMerge
        ) and self.engine.merge_partitions(rows, into, partition_by, self):
            return
        self.execute_write_statements(
            self.generator.render_partition_merge(into, rows, partition_by)
        )

    def _drop_staged_table(self, location: str) -> None:
        try:
            self.execute_write_statements([self.generator.render_drop_table(location)])
        except Exception as exc:
            self.logger.warning(
                "Could not drop staging table %s after the build: %s", location, exc
            )

    def _build_aliased_copy_sql(self, query: ProcessedCopyStatement) -> str:
        """Build SQL with column aliases and declared-type casts for file output."""
        base_sql = self.compile_for_execution(query)
        casts = self._copy_casts(query)
        if not query.column_aliases and not casts:
            return base_sql
        quote = self.generator.QUOTE_CHARACTER
        alias_clauses = []
        for col in query.output_columns:
            if col.address in query.hidden_columns:
                continue
            ref = f"{quote}{col.safe_address}{quote}"
            cast = casts.get(col.address)
            name = query.column_aliases.get(col.address, col.safe_address)
            expr = f"CAST({ref} AS {cast})" if cast else ref
            alias_clauses.append(f"{expr} as {quote}{name}{quote}")
        select_clause = ", ".join(alias_clauses)
        return f"SELECT {select_clause} FROM ({base_sql}) as _copy_source"

    def _copy_casts(self, query: ProcessedCopyStatement) -> dict[str, str]:
        """Physical types for a managed parquet write's numeric columns.

        DuckDB widens on its own (a re-aggregated count is HUGEINT, which its
        parquet writer stores as DOUBLE), so a file would not match its
        declaration and every refresh would see schema drift and rebuild."""
        if (
            query.datasource is None
            or query.target_type != IOType.PARQUET
            or self.dialect != Dialects.DUCK_DB
        ):
            return {}
        casts: dict[str, str] = {}
        concepts = self.environment.concepts
        for col in query.output_columns:
            # The persist's build columns can be untyped; the declaration is not.
            declared = concepts.get(col.address)
            physical = declared and _PARQUET_WRITE_TYPES.get(
                declared.datatype.data_type
            )
            if physical:
                casts[col.address] = physical
        return casts

    def _drop_external_file_cache(self) -> None:
        """A file this connection read was just replaced, and DuckDB's external
        file cache (1.4+) still holds its blocks: a same-size rewrite within
        its mtime resolution passes `validate_external_file_cache`, and the
        next read gets the old bytes against the new footer (`don't know what
        type:`, or stale rows). Switching the cache off drops what it holds."""
        result = self.execute_raw_sql(
            "SELECT value FROM duckdb_settings()"
            " WHERE name = 'enable_external_file_cache'"
        )
        row = result.fetchone() if result is not None else None
        if row is None or str(row[0]).lower() != "true":
            return
        self.execute_raw_sql("SET enable_external_file_cache = false")
        self.execute_raw_sql("SET enable_external_file_cache = true")

    def _swap_staging_root(self) -> str:
        """Where ``copy into`` stages a local target before swapping it in:
        this executor's scratch subdir under ``[staging] path``, cleaned at
        exit. ``staged_write`` falls back to a sibling of the target when
        the root is remote or on another filesystem."""
        return self.staging.prepare_executor_subdir(self._instance_id)

    def _resolve_copy_target(self, target: str) -> str:
        """Resolve copy target path, making relative paths relative to working_path."""
        target_path = Path(target)
        if not target_path.is_absolute() and not is_remote_target(target):
            return str(self.environment.working_path / target_path)
        return target

    def _with_existing_rows(self, sql: str, existing: Address) -> str:
        """The select an append to a file writes: its new rows plus the ones
        already in the file, which a whole-file rewrite would otherwise drop.

        Unified by name rather than position — the target's column order is
        whatever the last write left it, not the select's — and read through
        the dialect's own reader for the type. Nothing to union before the
        first build."""
        if existing.is_missing_locally:
            return sql
        return (
            f"SELECT * FROM {self.generator.render_source(existing)}"
            "\nUNION ALL BY NAME\n"
            f"SELECT * FROM ({sql}) as _trilogy_appended"
        )

    @execute_query.register
    def _(self, query: ProcessedCopyStatement) -> ResultProtocol | None:
        return self._execute_copy(query, verify=None)

    def _execute_copy(
        self,
        query: ProcessedCopyStatement,
        verify: Callable[[str], None] | None,
    ) -> ResultProtocol | None:
        """Write the copy through a staged path; ``verify`` sees the staged
        file before it replaces the target, and a raise there discards it."""
        native = self.dialect == Dialects.DUCK_DB
        if not native and query.append_to is not None:
            raise NotImplementedError(
                f"Appending to a file is not supported for dialect {self.dialect}"
            )
        sql = self._build_aliased_copy_sql(query)
        target = self._resolve_copy_target(query.target)
        if query.append_to is not None:
            # Only the file being rewritten: an address that also names sibling
            # locations reads them all, and folding those in would duplicate
            # their rows into this one.
            sql = self._with_existing_rows(
                sql,
                dc_replace(
                    query.append_to,
                    location=target,
                    write_location=None,
                    additional_locations=[],
                ),
            )
        datasource = query.datasource
        if datasource is not None and datasource.order_by is not None:
            from trilogy.execution.write_order import sorted_rows_sql

            sql = sorted_rows_sql(self, datasource, sql)
        if not native:
            self._copy_client_side(sql, target, query, verify)
        else:
            # Check for GCS write credentials if target is a GCS path
            if target.startswith(("gcs://", "gs://")):
                from trilogy.dialect.duckdb import check_gcs_write_credentials

                check_gcs_write_credentials()

            format_options = _copy_format_options(
                query.target_type, self._write_storage(query)
            )
            if (
                self._built_through is not None
                and query.datasource is not None
                and query.target_type == IOType.PARQUET
            ):
                stamp = self._built_through.replace("'", "''")
                format_options += (
                    f", KV_METADATA {{{BUILT_THROUGH_METADATA}: '{stamp}'}}"
                )
            # The staged path is already the safety copy, so DuckDB's own
            # tmp_-and-rename step (on by default over an existing file) is
            # redundant and would leave its tmp_ file behind on failure.
            options = format_options
            if not is_remote_target(target):
                options += ", USE_TMP_FILE false"
            with staged_write(target, self._swap_staging_root()) as staged:
                if verify is not None and staged == target:
                    self._copy_through_local_stage(
                        sql, target, format_options, query, verify
                    )
                else:
                    self.execute_raw_sql(
                        f"COPY ({sql}) TO '{staged}' ({options})",
                        local_concepts=query.local_concepts,
                    )
                    if verify is not None:
                        verify(staged)
            self._drop_external_file_cache()
        return MockResult(
            [{"query": self.generator.compile_statement(query)}],
            ["query"],
        )

    def _write_storage(self, query: ProcessedCopyStatement) -> dict[str, StorageValue]:
        own = query.datasource.storage if query.datasource else {}
        if query.target_type != IOType.PARQUET:
            return dict(own)
        return {**self.parquet_options, **own}

    def _copy_client_side(
        self,
        sql: str,
        target: str,
        query: ProcessedCopyStatement,
        verify: Callable[[str], None] | None,
    ) -> None:
        """A dialect with no `COPY` to a file: fetch the rows and write the
        file here, through the same staged swap."""
        from trilogy.execution.client_copy import write_rows

        if is_remote_target(target):
            raise NotImplementedError(
                f"copy into a remote target ({target}) is not supported for"
                f" dialect {self.dialect}; write to a local path."
            )
        result = self.execute_raw_sql(sql, local_concepts=query.local_concepts)
        assert result is not None, "a select always returns a result set"
        columns = list(result.keys())
        rows = result.fetchall()
        storage = self._write_storage(query)
        with staged_write(target, self._swap_staging_root()) as staged:
            write_rows(staged, query.target_type, columns, rows, storage)
            if verify is not None:
                verify(staged)

    def _local_staging_root(self) -> str:
        root = self._swap_staging_root()
        if not is_remote_target(root):
            return root
        from trilogy.staging import StagingConfig

        return StagingConfig().prepare_executor_subdir(self._instance_id)

    def _copy_through_local_stage(
        self,
        sql: str,
        target: str,
        format_options: str,
        query: ProcessedCopyStatement,
        verify: Callable[[str], None],
    ) -> None:
        """A target that ``staged_write`` could not stage (an object store with
        no credentials for a server-side copy, or a scheme without one) would
        otherwise be written in place, publishing the build before its audit.
        The build lands in a local file instead, the audit reads that, and
        only then is it written through to the target: the final write is not
        atomic, but an asset is never replaced by a build that failed its
        check. The write-through re-reads the audited file rather than
        re-running the select, so what is published is what was audited."""
        name = os.path.basename(target)
        local = Path(self._local_staging_root()) / f"{name}.{uuid.uuid4().hex[:8]}.tmp"
        try:
            self.execute_raw_sql(
                f"COPY ({sql}) TO '{local.as_posix()}'"
                f" ({format_options}, USE_TMP_FILE false)",
                local_concepts=query.local_concepts,
            )
            verify(str(local))
            reader = self._audited_rows(query, local.as_posix())
            self.execute_raw_sql(f"COPY ({reader}) TO '{target}' ({format_options})")
        finally:
            local.unlink(missing_ok=True)

    def _audited_rows(self, query: ProcessedCopyStatement, path: str) -> str:
        """The audited local file's rows for the write-through, in the order
        they were written when the target declares one."""
        reader = _local_stage_reader(query.target_type, path)
        ordered = query.datasource is not None and query.datasource.order_by
        if not ordered:
            return f"SELECT * FROM {reader}"
        if query.target_type == IOType.PARQUET:
            return (
                f"SELECT * EXCLUDE (file_row_number) FROM"
                f" read_parquet('{path}', file_row_number = true)"
                " ORDER BY file_row_number"
            )
        # A text format has no row number to sort by; a single file reads back
        # in file order unless the session lets DuckDB reorder.
        result = self.execute_raw_sql(
            "SELECT current_setting('preserve_insertion_order')"
        )
        row = result.fetchone() if result is not None else None
        if row is None or not row[0]:
            raise ValueError(
                f"Cannot keep the `order by` of {query.target} through a local"
                " stage with `preserve_insertion_order` off."
            )
        return f"SELECT * FROM {reader}"

    @execute_query.register
    def _(self, query: ProcessedCallStatement) -> ResultProtocol | None:
        from trilogy.dialect.python_source import build_script_command
        from trilogy.execution.outputs import (
            is_output_line,
            record_outputs,
            scan_outputs,
        )

        arg_pairs: list[tuple[str, Any]] = []
        if query.query is not None:
            sql = self.compile_for_execution(query.query)
            result = self.execute_raw_sql(
                sql, local_concepts=query.query.local_concepts
            )
            if result is None:
                raise ValueError(
                    f"call script '{query.target}': argument select returned no result set"
                )
            rows = result.fetchall()
            if len(rows) != 1:
                raise ValueError(
                    f"call script '{query.target}': argument select must return "
                    f"exactly one row, got {len(rows)}"
                )
            visible = [
                c
                for c in query.query.output_columns
                if c.address not in query.query.hidden_columns
            ]
            row = rows[0]
            if len(row) != len(visible):
                raise ValueError(
                    f"call script '{query.target}': argument select returned "
                    f"{len(row)} columns for {len(visible)} visible outputs"
                )
            for ref, value in zip(visible, row):
                arg_pairs.append((call_arg_name(ref.address), value))
        # Absolute: the subprocess also runs from working_path, so a relative
        # working_path would otherwise be applied a second time.
        script = Path(self._resolve_copy_target(query.target)).resolve()
        command = build_script_command(str(script))
        for name, value in arg_pairs:
            serialized = serialize_call_arg(value)
            if serialized is None:
                continue
            command.extend([f"--{name}", serialized])
        completed = subprocess.run(
            command,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            cwd=str(self.environment.working_path),
            check=False,
        )
        # Outputs are kept even when the script then fails: a repair script
        # that opened an issue and died still reported where the issue is.
        record_outputs(scan_outputs(completed.stdout or "", source=query.target))
        stdout = "\n".join(
            line
            for line in (completed.stdout or "").splitlines()
            if not is_output_line(line)
        ).strip()
        if stdout:
            logger.info(f"call script '{query.target}' stdout: {stdout}")
        if completed.returncode != 0:
            detail = (completed.stderr or "").strip() or (
                completed.stdout or ""
            ).strip()
            raise RuntimeError(
                f"call script '{query.target}' failed "
                f"(exit {completed.returncode}): {detail}"
            )
        return MockResult(
            [{"target": query.target, "status": "success"}], ["target", "status"]
        )

    def _run_chart_layers(self, query: ProcessedChartStatement) -> list[list[dict]]:
        layer_data: list[list[dict]] = []
        for layer in query.layers:
            if layer.query is None:
                layer_data.append([])
                continue
            sql = self.compile_for_execution(layer.query)
            result = self.execute_raw_sql(
                sql, local_concepts=layer.query.local_concepts
            )
            if result is None:
                layer_data.append([])
                continue
            layer_data.append(
                [dict(zip(result.keys(), row)) for row in result.fetchall()]
            )
        return layer_data

    def _resolve_chart_theme(self, override: str | None = None):
        from trilogy.rendering.theme import DEFAULT_THEME, get_theme

        return get_theme(override or self.chart_theme or DEFAULT_THEME.name)

    @execute_query.register
    def _(self, query: ProcessedChartStatement) -> ResultProtocol | None:
        from trilogy.rendering.altair_renderer import ALTAIR_AVAILABLE, AltairRenderer

        layer_data = self._run_chart_layers(query)
        chart = None
        if ALTAIR_AVAILABLE:
            renderer = AltairRenderer(theme=self._resolve_chart_theme())
            chart = renderer.render(query, layer_data)

        return ChartResult(chart=chart, data=layer_data, statement=query)

    @execute_query.register
    def _(self, query: ProcessedChartCopyStatement) -> ResultProtocol | None:
        from trilogy.rendering.altair_renderer import (
            ALTAIR_AVAILABLE,
            AltairRenderer,
            chart_dependency_message,
        )
        from trilogy.rendering.chart_theme import theme_chart

        if not ALTAIR_AVAILABLE:
            raise RuntimeError(
                chart_dependency_message("Copying a chart to a file")
                + " Saving to png also requires vl-convert-python."
            )
        size_props, save_kwargs, theme_name, background = _chart_copy_options(
            query.options
        )
        theme = self._resolve_chart_theme(theme_name)
        layer_data = self._run_chart_layers(query.chart)
        renderer = AltairRenderer(theme=theme)
        chart = renderer.render(query.chart, layer_data)
        if chart is None:
            raise RuntimeError("Chart renderer returned no chart to save.")
        chart = theme_chart(chart, theme)
        if background:
            chart = chart.properties(background=background)
        if size_props:
            chart = chart.properties(**size_props)
        target = self._resolve_copy_target(query.target)
        with staged_write(target, self._swap_staging_root()) as staged:
            chart.save(staged, format=query.target_type.value, **save_kwargs)
        return MockResult([{"target": target}], ["target"])

    @singledispatchmethod
    def generate_sql(self, command) -> list[str]:
        raise NotImplementedError(f"Cannot generate sql for type {type(command)}")

    # Already-processed statements: compiling is all that's left.
    @generate_sql.register(ProcessedQuery)
    @generate_sql.register(ProcessedCopyStatement)
    @generate_sql.register(ProcessedCallStatement)
    @generate_sql.register(ProcessedCreateStatement)
    @generate_sql.register(ProcessedPublishStatement)
    def _(
        self,
        command: (
            ProcessedQuery
            | ProcessedCopyStatement
            | ProcessedCallStatement
            | ProcessedCreateStatement
            | ProcessedPublishStatement
        ),
    ) -> list[str]:
        return [self.generator.compile_statement(command)]

    @generate_sql.register(ProcessedChartStatement)
    @generate_sql.register(ProcessedChartCopyStatement)
    def _(
        self, command: ProcessedChartStatement | ProcessedChartCopyStatement
    ) -> list[str]:
        """A chart is a rendering of one query per layer; those queries are the
        only thing about it that reaches the warehouse."""
        chart = (
            command.chart
            if isinstance(command, ProcessedChartCopyStatement)
            else command
        )
        return [
            self.generator.compile_statement(layer.query)
            for layer in chart.layers
            if layer.query is not None
        ]

    @generate_sql.register
    def _(self, command: ProcessedRawSQLStatement) -> list[str]:
        # The statement IS its SQL; rendering it is a passthrough, and without
        # this a whole-script render silently stops at the first raw block.
        return [command.text]

    @generate_sql.register
    def _(self, command: ProcessedShowStatement) -> list[str]:
        output = []
        for statement in command.output_values:
            if isinstance(statement, (ProcessedQuery, ProcessedQueryPersist)):
                compiled_sql = self.generator.compile_statement(statement)
                output.append(compiled_sql)
        return output

    @generate_sql.register(SelectStatement)
    @generate_sql.register(MultiSelectStatement)
    def _(self, command: SelectStatement | MultiSelectStatement) -> list[str]:
        return self._generate_sql([command])

    @generate_sql.register
    def _(self, command: str) -> list[str]:
        # Same statement set parse_text executes, so text in and statements in
        # produce the same SQL — a narrower filter here silently drops DDL.
        return [
            self.generator.compile_statement(x)
            for x in self.parse_text_generator(command)
        ]

    def parse_file(
        self, file: str | Path, persist: bool = False
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        return list(self.parse_file_generator(file, persist=persist))

    def parse_file_generator(
        self, file: str | Path, persist: bool = False
    ) -> Generator[
        PROCESSED_STATEMENT_TYPES,
        None,
        None,
    ]:
        file = Path(file)
        candidates = [file, self.environment.working_path / file]
        err = None
        for file in candidates:
            try:
                with safe_open(file) as f:
                    command = f.read()
                    return self.parse_text_generator(
                        command, persist=persist, root=file
                    )
            except FileNotFoundError as e:
                if not err:
                    err = e
                continue
        if err:
            raise err
        raise FileNotFoundError(f"File {file} not found")

    def parse_text(
        self,
        command: str,
        persist: bool = False,
        root: Path | None = None,
        parse_config: Parsing | None = None,
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        return list(
            self.parse_text_generator(
                command, persist=persist, root=root, parse_config=parse_config
            )
        )

    def _apply_datasource_transform(self, parsed: Sequence[Any]) -> None:
        """Run the installed physical-address rewrite over everything a parse
        produced: registered datasources plus not-yet-registered persist
        targets. Must run before ``_generate`` so processed statements bake
        the rewritten addresses."""
        if not self.datasource_transform:
            return
        for ds in self.environment.datasources.values():
            self.datasource_transform(ds)
        for statement in parsed:
            if isinstance(statement, PersistStatement):
                self.datasource_transform(statement.datasource)

    def parse_text_with_definitions(
        self, command: str, persist: bool = False, root: Path | None = None
    ) -> tuple[list[PROCESSED_STATEMENT_TYPES], list[Any]]:
        """Parse, returning both the executable queries and the non-executable
        definition statements (rowsets, concepts, imports, datasources, ...).
        Lets callers warn when a file parses cleanly but has no statement that
        produces output (a definitions-only file does nothing on its own)."""
        with span("parse", Operation.PARSE):
            _, parsed = parse_text(command, self.environment, root=root)
        self._apply_datasource_transform(parsed)
        definitions = [
            x
            for x in parsed
            if not isinstance(x, GENERATABLE_STATEMENT_TYPES)
            and not isinstance(x, Comment)
        ]
        queries: list[PROCESSED_STATEMENT_TYPES] = []
        for t in parsed:
            if not isinstance(t, GENERATABLE_STATEMENT_TYPES):
                continue
            for x in self._generate([t]):
                if persist and isinstance(x, ProcessedQueryPersist):
                    self.environment.add_datasource(x.datasource)
                queries.append(x)
        return queries, definitions

    def parse_text_generator(
        self,
        command: str,
        persist: bool = False,
        root: Path | None = None,
        parse_config: Parsing | None = None,
    ) -> Generator[
        PROCESSED_STATEMENT_TYPES,
        None,
        None,
    ]:
        """Process a preql text command"""
        with span("parse", Operation.PARSE):
            _, parsed = parse_text(
                command, self.environment, root=root, parse_config=parse_config
            )
        self._apply_datasource_transform(parsed)
        generatable = [x for x in parsed if isinstance(x, GENERATABLE_STATEMENT_TYPES)]
        while generatable:
            t = generatable.pop(0)
            # One author statement can process into several: `create ... with
            # data` yields a persist per target.
            for x in self._generate([t]):
                yield x

                if persist and isinstance(x, ProcessedQueryPersist):
                    self.environment.add_datasource(x.datasource)

    def _atom_to_value(self, val: Any) -> Any:
        if val == MagicConstants.NULL:
            return None
        return val

    def _concept_to_value(
        self,
        concept: Concept,
        local_concepts: Mapping[str, Concept] | None = None,
    ) -> Any:
        if not concept.granularity == Granularity.SINGLE_ROW:
            raise SyntaxError(
                f"Cannot bind non-singleton concept {concept.address} ({concept.granularity}, lineage {concept.lineage}) to a parameter."
            )
        # TODO: to get rid of function here - need to figure out why it's getting passed in
        if (
            isinstance(concept.lineage, (BuildFunction, Function))
            and concept.lineage.operator == FunctionType.CONSTANT
        ):
            rval = concept.lineage.arguments[0]
            if isinstance(rval, ListWrapper):
                return [self._atom_to_value(x) for x in rval]
            if isinstance(rval, MapWrapper):
                # duckdb expects maps in this format as variables
                if self.dialect == Dialects.DUCK_DB:
                    return {
                        "key": [self._atom_to_value(x) for x in rval],
                        "value": [self._atom_to_value(rval[x]) for x in rval],
                    }
                return {k: self._atom_to_value(v) for k, v in rval.items()}
            # if isinstance(rval, ConceptRef):
            #     return self._concept_to_value(self.environment.concepts[rval.address], local_concepts=local_concepts)
            return rval
        elif isinstance(concept.lineage, Comparison):
            # evaluate the comparison to get the value
            left_value = self._atom_to_value(concept.lineage.left)
            right_value = self._atom_to_value(concept.lineage.right)
            operator = concept.lineage.operator
            if operator == ComparisonOperator.EQ:
                return left_value == right_value
            elif operator == ComparisonOperator.NE:
                return left_value != right_value
            elif operator == ComparisonOperator.LT:
                return left_value < right_value
            elif operator == ComparisonOperator.LTE:
                return left_value <= right_value
            elif operator == ComparisonOperator.GT:
                return left_value > right_value
            elif operator == ComparisonOperator.GTE:
                return left_value >= right_value
            elif operator == ComparisonOperator.IS:
                return left_value is right_value
            elif operator == ComparisonOperator.IS_NOT:
                return left_value is not right_value
            else:
                raise SyntaxError(
                    f"Cannot bind comparison with operator {operator} to a parameter."
                )

        else:
            results = self.execute_query(f"select {concept.name} limit 1;")
            if results:
                fetcher = results.fetchone()
                if fetcher:
                    return fetcher[0]
            return None

    def _hydrate_param(
        self, param: str, local_concepts: Mapping[str, Concept] | None = None
    ) -> Any:
        matched = [
            v
            for v in self.environment.concepts.values()
            if v.safe_address == param or v.address == param
        ]
        if local_concepts and not matched:
            matched = [
                v
                for v in local_concepts.values()
                if v.safe_address == param or v.address == param
            ]
        if not matched:
            raise SyntaxError(f"No concept found for parameter {param};")

        concept: Concept = matched.pop()
        return self._concept_to_value(concept, local_concepts=local_concepts)

    def _get_retry_policy(self, error: Exception) -> RetryPolicy | None:
        """Get retry policy for an error if configured."""
        if not self.config or not self.config.retry_config:
            return None
        return self.config.retry_config.get_policy_for_error(str(error))

    def _script_failure(self, error: Exception) -> Exception | None:
        if self.dialect != Dialects.DUCK_DB:
            return None
        from trilogy.dialect.duckdb import (
            python_datasource_failure,
            vgi_version_mismatch,
        )

        return vgi_version_mismatch(
            str(error), self.connection
        ) or python_datasource_failure(error)

    def _run_statement(
        self, statement: Any, final_params: dict | None
    ) -> ResultProtocol:
        if final_params:
            return self.connection.execute(statement, final_params)
        return self.connection.execute(statement)

    def _execute_now(self, statement: Any, final_params: dict | None) -> ResultProtocol:
        tracer = get_tracer()
        if tracer is None:
            if self._profiling:
                self._stop_profiling()
            return self._run_statement(statement, final_params)
        self.collect_query_profile()
        profiler = self._query_profiler(tracer.detail)
        deferred = profiler is not None
        with tracer.span("query", Operation.QUERY, Location.REMOTE, deferred) as opened:
            opened.set(DB_SYSTEM, self.dialect.value)
            opened.set(SQL_BYTES, len(str(statement)))
            tracer.watch_query(opened, str(statement))
            result = self._run_statement(statement, final_params)
            opened.set(ROWS_AFFECTED, _affected_rows(result))
        if profiler is not None:
            self._pending_profile = (tracer, opened, profiler)
            tracer.before_shutdown(self.collect_query_profile)
        return result

    def _query_profiler(self, detail: Detail) -> QueryProfiler | None:
        """The engine's profiler, switched on the first time it is wanted."""
        if detail != Detail.OPERATORS:
            if self._profiling:
                self._stop_profiling()
            return None
        if self._profiling is False:
            return None
        profiler = profiler_for(self.dialect)
        if profiler is None:
            self._profiling = False
            return None
        if self._profiling is None:
            try:
                self._profiling = profiler.enable(self.connection)
            except Exception as e:
                self.logger.debug("query profiling unavailable: %s", e)
                self._profiling = False
        return profiler if self._profiling else None

    def _stop_profiling(self) -> None:
        """Telemetry no longer wants profiles: stop the engine keeping them."""
        self._profiling = None
        profiler = profiler_for(self.dialect)
        if profiler is None:
            return
        try:
            profiler.disable(self.connection)
        except Exception as e:
            self.logger.debug("query profiling could not be disabled: %s", e)

    def collect_query_profile(self) -> None:
        """Attach the engine's profile of the last statement to its span.

        Deferred rather than read as the statement returns: an engine that
        streams its final pipeline only counts those rows as they are
        fetched. Runs before the next statement and on close; a caller that
        has finished fetching can call it to close the query's span sooner."""
        pending, self._pending_profile = self._pending_profile, None
        if pending is None:
            return
        tracer, query_span, profiler = pending
        try:
            profile = profiler.last_profile(self.connection)
        except Exception as e:
            self.logger.debug("query profile read failed: %s", e)
            profile = None
        if profile is not None:
            query_span.attributes.update(profile.attributes)
            query_span.set(ROWS_IN, profile.rows_in)
            query_span.set(ROWS_OUT, profile.rows_out)
            query_span.set(ROWS_AFFECTED, profile.rows_written)
            query_span.set(QUERY_OPERATORS, encode_operators(profile.operators))
        tracer.finish(query_span)

    def _execute_bounded(
        self,
        statement: Any,
        final_params: dict | None,
        timeout: float,
        cancel: Callable[[], None],
    ) -> ResultProtocol:
        """Run a statement, asking the driver to abort it once the timeout passes.

        Only the cancel runs off-thread; the statement itself stays here, so the
        failure surfaces at the call site and the connection is left rolled back
        and reusable rather than abandoned mid-cursor. A timer that fires just
        after the statement finished is harmless — every canceller in
        ``dialect/cancel.py`` is a no-op against an idle connection."""
        fired = threading.Event()
        timer = threading.Timer(timeout, _fire_cancel, args=(fired, cancel))
        timer.start()
        try:
            return self._execute_now(statement, final_params)
        except Exception as e:
            if not fired.is_set():
                raise
            self.connection.rollback()
            self._owned_transaction = None
            raise QueryTimeoutException(
                f"Query cancelled after exceeding the {timeout:g}s timeout."
            ) from e
        finally:
            timer.cancel()

    def _execute_with_retry(
        self,
        command: str,
        final_params: dict | None,
    ) -> ResultProtocol:
        """Execute SQL with retry logic based on configured retry policy."""
        import time

        from sqlalchemy import text

        attempt = 0

        while True:
            attempt += 1
            implicit = not self.connection.in_transaction()
            try:
                statement = text(command)
                cancel, timeout = self._cancel_query, self.query_timeout
                if cancel is None or timeout is None:
                    result = self._execute_now(statement, final_params)
                else:
                    result = self._execute_bounded(
                        statement, final_params, timeout, cancel
                    )
                if implicit and self.connection.in_transaction():
                    self._owned_transaction = self.connection.get_transaction()
                return result
            except QueryTimeoutException:
                raise
            except Exception as e:
                # A failed statement leaves the transaction aborted on DuckDB
                # (2.0+ even for parse/bind errors) and postgres; every later
                # statement, retries included, would fail until it is rolled
                # back. A transaction the caller opened is theirs to recover.
                if self.connection.in_transaction() and (
                    implicit
                    or self.connection.get_transaction() is self._owned_transaction
                ):
                    self.connection.rollback()
                    self._owned_transaction = None
                policy = self._get_retry_policy(e)
                if policy is None or attempt >= policy.max_attempts:
                    script_failure = self._script_failure(e)
                    if script_failure is not None:
                        raise script_failure from e
                    raise
                delay = policy.get_delay(attempt)
                self.logger.warning(
                    f"Query failed (attempt {attempt}/{policy.max_attempts}), "
                    f"retrying in {delay:.1f}s: {e}"
                )
                time.sleep(delay)

    def execute_raw_sql(
        self,
        command: str | Path,
        variables: dict | None = None,
        local_concepts: Mapping[str, Concept] | None = None,
    ) -> ResultProtocol:
        """Run a command against the raw underlying
        execution engine."""

        if isinstance(command, Path):
            with safe_open(command) as f:
                command = f.read()
        if variables:
            # Supplied bindings stand in for hydration: the markers need not
            # name concepts at all, so do not try to resolve them.
            return self._execute_with_retry(self._escape_colons(command), variables)
        return self._execute_with_retry(
            *self.prepare_sql(command, local_concepts=local_concepts)
        )

    def _escape_colons(self, command: str) -> str:
        return escape_literal_colons(
            command, self.generator.STRING_LITERAL_BACKSLASH_ESCAPES
        )

    def prepare_sql(
        self, command: str, local_concepts: Mapping[str, Concept] | None = None
    ) -> tuple[str, dict | None]:
        """Escape raw SQL and hydrate whatever bind markers it carries.

        Shared with writers that bypass ``execute_raw_sql`` to run a statement
        through an engine API instead (see ``SupportsNativePersist``): a
        rendered select can carry bind markers, and they have to be hydrated the
        same way whichever path ends up running it."""
        from sqlalchemy import text

        command = self._escape_colons(command)
        params = text(command).compile().params
        if not params:
            return command, None
        return command, {
            x: self._hydrate_param(x, local_concepts=local_concepts) for x in params
        }

    def execute_write_statements(
        self,
        statements: Sequence[str | Path],
        local_concepts: Mapping[str, Concept] | None = None,
        verify: Callable[[], None] | None = None,
    ) -> ResultProtocol:
        """Run statements that change database state, in order, then commit.

        One driver call per statement: sqlite3 rejects a multi-statement execute,
        so a persist's DDL and INSERT cannot be sent together. The last result is
        copied out before committing, which discards an unconsumed cursor on some
        drivers (duckdb among them). ``verify`` runs after the statements and
        before the commit; a raise there rolls the whole write back."""
        buffered = BufferedResult([], [])
        try:
            for statement in statements:
                result = self.execute_raw_sql(statement, local_concepts=local_concepts)
                if result.returns_rows:
                    buffered = BufferedResult(
                        list(result.keys()), list(traced_fetch(result.fetchall))
                    )
                    self.collect_query_profile()
                else:
                    buffered = BufferedResult([], [])
            if verify is not None:
                verify()
        except Exception:
            self._rollback_transaction()
            raise
        self._flush_transaction()
        return buffered

    def execute_write_sql(
        self,
        command: str | Path,
        local_concepts: Mapping[str, Concept] | None = None,
    ) -> ResultProtocol:
        return self.execute_write_statements([command], local_concepts=local_concepts)

    def execute_text(
        self, command: str, non_interactive: bool = False
    ) -> list[ResultProtocol]:
        """Run a trilogy query expressed as text."""
        if not self.connected:
            self.connect()
        return self.execute_parsed(self.parse_text_generator(command), non_interactive)

    def execute_parsed(
        self,
        statements: Iterable[PROCESSED_STATEMENT_TYPES],
        non_interactive: bool = False,
    ) -> list[ResultProtocol]:
        """Run already-parsed statements; ``execute_text`` is parse + this."""
        if not self.connected:
            self.connect()
        output: list[ResultProtocol] = []
        for statement in statements:
            if isinstance(statement, ProcessedShowStatement):
                results = handle_show_statement_outputs(
                    statement,
                    [
                        self.generator.compile_statement(x)
                        for x in statement.output_values
                        if isinstance(x, (ProcessedQuery, ProcessedQueryPersist))
                    ],
                    self.environment,
                    self.generator,
                )
                output.extend(results)
                continue
            elif isinstance(statement, ProcessedValidateStatement):
                validate_result = handle_processed_validate_statement(
                    statement, self.generator, self.validate_environment
                )
                if validate_result:
                    output.append(validate_result)
                continue
            if non_interactive and not isinstance(
                statement,
                (
                    ProcessedCopyStatement,
                    ProcessedCallStatement,
                    ProcessedQueryPersist,
                    ProcessedValidateStatement,
                    ProcessedRawSQLStatement,
                    ProcessedPublishStatement,
                ),
            ):
                continue
            result = self.execute_statement(statement)
            if result:
                output.append(result)
        return output

    def execute_ephemeral(self, command: str) -> ResultProtocol | None:
        """Plan and run select statements whose parse artifacts stay
        statement-local: nothing lands in the durable environment, so the
        content_version-stamped planning caches survive. State probes use this
        — they run one throwaway select per question against a long-lived
        session environment."""
        if not self.connected:
            self.connect()
        _, parsed = parse_text(command, self.environment, ephemeral=True)
        result: ResultProtocol | None = None
        for statement in parsed:
            if not isinstance(statement, GENERATABLE_STATEMENT_TYPES):
                continue
            for processed in self._generate([statement]):
                with statement_span(type(processed).__name__, processed):
                    result = self.execute_query(processed)
        return result

    def plan_ephemeral(self, command: str) -> ProcessedQuery:
        """The one select in ``command``, planned without its parse artifacts
        reaching the durable environment (see ``execute_ephemeral``)."""
        _, parsed = parse_text(command, self.environment, ephemeral=True)
        statements = [s for s in parsed if isinstance(s, GENERATABLE_STATEMENT_TYPES)]
        processed = self._generate(statements)
        if len(processed) != 1 or not isinstance(processed[0], ProcessedQuery):
            raise ValueError(f"Expected one select to plan, got {command!r}")
        return processed[0]

    def execute_file(
        self, file: str | Path, non_interactive: bool = False
    ) -> list[ResultProtocol]:
        file = Path(file)
        candidates = [file, self.environment.working_path / file]
        err = None
        for file in candidates:
            if not file.exists():
                continue
            with safe_open(file) as f:
                command = f.read()
            if file.suffix == ".sql":
                return [self.execute_write_sql(command)]
            else:
                return self.execute_text(command, non_interactive=non_interactive)
        if err:
            raise err
        raise FileNotFoundError(f"File {file} not found")

    def validate_environment(
        self,
        scope: ValidationScope = ValidationScope.ALL,
        targets: list[str] | None = None,
        generate_only: bool = False,
    ) -> list[ValidationTest]:
        from trilogy.execution.validation.environment import validate_environment

        return validate_environment(
            self.environment, scope, targets, exec=None if generate_only else self
        )
