"""What a dialect reads from its engine outside a query: schemas,
tables, samples and checksums, and its sources' setup and teardown."""

from collections.abc import Callable, Iterable, Sequence
from typing import TYPE_CHECKING, Any

from trilogy.core.models.core import CONCRETE_TYPES, DataType
from trilogy.core.models.datasource.address import Address
from trilogy.core.statements.execute import ProcessedQuery
from trilogy.dialect.base_datatypes import TableColumn, nullable_from_str
from trilogy.dialect.base_settings import DialectSettings

if TYPE_CHECKING:
    from trilogy.engine import ResultProtocol
    from trilogy.executor import Executor


class DialectCatalog(DialectSettings):
    """What a dialect reads from its engine outside a query: schemas,
    tables, samples and checksums, and its sources' setup and teardown."""

    def prepare_sources(
        self, addresses: Iterable[Address], executor: "Executor"
    ) -> None:
        """Materialize sources that generated SQL can only reference by name.

        Called with every source address a query touches, before that query
        executes. Dialects that can read a source lazily (DuckDB's ``uv_run``
        macro, file table functions) need nothing here.
        """
        return

    def teardown(self) -> None:
        """Release whatever ``prepare_sources`` created. Called on executor close."""
        return

    def make_table_column(
        self,
        column_name: str,
        raw_db_type: str,
        is_nullable: bool = True,
        comment: str | None = None,
    ) -> TableColumn:
        """Build a TableColumn, resolving ``trilogy_type`` via the dialect map."""
        return TableColumn(
            column_name=column_name,
            raw_db_type=raw_db_type,
            trilogy_type=self.normalize_db_type(raw_db_type),
            is_nullable=is_nullable,
            comment=comment,
        )

    def _columns_from_info_schema_rows(self, rows) -> list[TableColumn]:
        """Map (column_name, data_type, is_nullable, comment) rows to TableColumns."""
        return [
            self.make_table_column(r[0], r[1], nullable_from_str(r[2]), r[3])
            for r in rows
        ]

    def get_table_schema(
        self, executor, table_name: str, schema: str | None = None
    ) -> list[TableColumn]:
        """Return per-column schema info via information_schema."""
        query = f"""
        SELECT
            column_name,
            data_type,
            is_nullable,
            '' as column_comment
        FROM information_schema.columns
        WHERE table_name = '{table_name}'
        """
        if schema:
            query += f" AND table_schema = '{schema}'"
        query += " ORDER BY ordinal_position"
        return self._columns_from_info_schema_rows(
            executor.execute_raw_sql(query).fetchall()
        )

    def normalize_db_type(self, db_type: str) -> DataType:
        """Map a database type string (from information_schema) to a DataType enum."""
        if db_type.strip().endswith("[]"):
            # before the precision strip: DECIMAL(10,2)[] is a list, not a decimal
            return DataType.ARRAY
        key = db_type.lower().split("(")[0].strip()
        # Trino puts the precision inside the name: `timestamp(3) with time zone`
        if db_type.lower().endswith(") with time zone"):
            key += " with time zone"
        return self.DB_COLUMN_TYPE_MAP.get(key, DataType.UNKNOWN)

    def get_table_columns(
        self, executor, table_name: str, schema: str | None = None
    ) -> dict[str, DataType] | None:
        """Return a name→DataType mapping for an existing table, or None if not found.

        An empty result is treated as table-not-found since all real tables have at
        least one column.
        """
        rows = self.get_table_schema(executor, table_name, schema)
        if not rows:
            return None
        return {row.column_name.lower(): row.trilogy_type for row in rows}

    def get_file_columns(
        self, executor, address: Address
    ) -> dict[str, DataType] | None:
        """Name→DataType of a file source, or None where the engine cannot
        describe one. Only a dialect that reads files answers; the base has no
        information_schema row for a file, so it declines rather than guess."""
        return None

    def empty_build_watermark_sql(self, address: Address) -> str | None:
        """SQL for the watermark stamped on a file that holds no rows (see
        ``Executor.stamping_builds``), or None where none is written."""
        return None

    def list_tables(self, executor, schema: str | None = None) -> list[tuple[str, str]]:
        """Return (table_name, table_type) for tables and views via
        information_schema. System schemas are excluded unless ``schema`` is
        passed explicitly."""
        query = "SELECT table_name, table_type FROM information_schema.tables"
        if schema:
            query += f" WHERE table_schema = '{schema}'"
        else:
            query += (
                " WHERE table_schema NOT IN "
                "('information_schema', 'pg_catalog', 'pg_toast', 'system')"
            )
        query += " ORDER BY table_name"
        return [(r[0], r[1]) for r in executor.execute_raw_sql(query).fetchall()]

    def refine_runtime_value_type_for_validation(
        self,
        executor,
        value: Any,
        inferred_type: CONCRETE_TYPES,
        expected_type: CONCRETE_TYPES,
        result_type: CONCRETE_TYPES | None = None,
    ) -> CONCRETE_TYPES:
        return inferred_type

    def get_result_column_types_for_validation(
        self, result: Any
    ) -> dict[str, CONCRETE_TYPES] | None:
        return None

    def get_table_primary_keys(
        self, executor, table_name: str, schema: str | None = None
    ) -> list[str]:
        raise NotImplementedError

    def get_table_sample(
        self,
        executor,
        table_name: str,
        schema: str | None = None,
        sample_size: int = 10000,
    ) -> list[tuple]:
        if schema:
            qualified_name = f"{schema}.{table_name}"
        else:
            qualified_name = table_name

        sample_query = (
            f"SELECT * FROM {self.safe_quote(qualified_name)} LIMIT {sample_size}"
        )
        rows = executor.execute_raw_sql(sample_query).fetchall()
        return rows

    def get_table_last_modified(
        self, executor, table_name: str, schema: str | None = None
    ) -> str | None:
        """None means unknown; a dialect that can read a table's mtime overrides this."""
        return None

    def hash_column_value(self, column_name: str) -> str:
        return f"md5(CAST({self.safe_quote(column_name)} AS VARCHAR))"

    def row_hash(self, columns: Sequence[str]) -> str | None:
        """A non-negative integer hash of rendered ``columns``, equal for
        identical values, NULL included. Validation groups large tables by it
        rather than by their values; None keeps the plain GROUP BY.

        A dialect providing one must support ANY_VALUE and GROUPING SETS."""
        return None

    def hash_finds_equal_keys(self, executor, sql: str) -> bool:
        """Whether every two keys GROUP BY holds equal in ``sql`` share a
        ``row_hash``: a case-insensitive collation groups 'a' with 'A'."""
        return False

    def aggregate_checksum(self, hash_expr: str) -> str:
        return f"BIT_XOR(hash({hash_expr}))"

    def summarize_result(
        self, query: ProcessedQuery, run_sql: Callable[[str], "ResultProtocol"]
    ) -> "tuple[list[dict], int] | None":
        """Per-column stats (non_null / nulls / distinct / min / max) plus the
        row count over the FULL result (the query with its LIMIT removed), so a
        consumer reads true cardinality, not the LIMIT-bounded prefix.

        Gated by ``SUPPORTS_RESULT_SUMMARY``; the base implementation is not
        provided. ``run_sql`` runs a raw SQL string and returns a result with
        ``keys()`` / ``fetchall()``."""
        raise NotImplementedError(
            f"{type(self).__name__} does not implement summarize_result"
        )
