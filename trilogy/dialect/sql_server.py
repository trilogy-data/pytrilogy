from collections.abc import Callable
from typing import ClassVar

from trilogy.core.enums import FunctionType, NullSort
from trilogy.core.models.core import DataType
from trilogy.core.statements.execute import (
    PROCESSED_STATEMENT_TYPES,
    ProcessedQuery,
    ProcessedQueryPersist,
)
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.base_datatypes import TableColumn
from trilogy.dialect.base_functions import (
    render_ln_log,
    render_true_divide,
    render_unsupported,
)
from trilogy.dialect.common import (
    bool_from_text,
    cast_kind,
    render_window_substring,
    text_from_bool,
)
from trilogy.utility import string_to_hash


def render_contains(args: list[str]) -> str:
    """CHARINDEX finds no empty needle, so match `%needle%` with the needle's
    pattern characters escaped; NULL on either side stays NULL."""
    needle = f"LOWER({args[1]})"
    for char in ("\\", "%", "_", "["):
        needle = f"REPLACE({needle}, '{char}', '\\{char}')"
    return f"(LOWER({args[0]}) LIKE '%' + {needle} + '%' ESCAPE '\\')"


def render_cast(args: list[str], types: list) -> str:
    source, target = cast_kind(types)
    if source == DataType.BOOL and target == DataType.STRING:
        return text_from_bool(args[0])
    if source == DataType.STRING and target == DataType.BOOL:
        return bool_from_text(args[0], "CAST(1 AS bit)", "CAST(0 AS bit)")
    # a fraction cast to an integer truncates here; other engines round it
    if types[0].data_type in (
        DataType.FLOAT,
        DataType.DOUBLE,
        DataType.NUMERIC,
    ) and types[1].data_type in (DataType.INTEGER, DataType.BIGINT):
        return f"cast(round({args[0]}, 0) as {args[1]})"
    return f"cast({args[0]} as {args[1]})"


def date_diff(first: str, second: str, part: str) -> str:
    # DATEDIFF counts boundaries; its week boundary is Sunday, DuckDB's is 7 days
    if part == "week":
        return f"(DATEDIFF(day, {first}, {second}) / 7)"
    return f"DATEDIFF({part}, {first}, {second})"


# the ISO day, whatever @@DATEFIRST is, then 1 on Sunday as on DuckDB
DAY_OF_WEEK = "((DATEPART(weekday, {expr}) + @@DATEFIRST - 2) % 7 + 1) % 7 + 1"


# LEN ignores trailing spaces; a marker character keeps them counted
CHAR_LENGTH = "(LEN({} + 'x') - 1)"


def render_strpos(args: list[str]) -> str:
    # CHARINDEX finds no empty needle, which every other dialect finds at 1
    return (
        f"CASE WHEN {args[0]} IS NULL THEN NULL WHEN DATALENGTH({args[1]}) = 0"
        f" THEN 1 ELSE CHARINDEX({args[1]}, {args[0]}) END"
    )


FUNCTION_MAP = {
    FunctionType.CONTAINS: lambda x, types: render_contains(x),
    FunctionType.LENGTH: lambda x, types: CHAR_LENGTH.format(x[0]),
    FunctionType.SUBSTRING: lambda x, types: render_window_substring(
        "SUBSTRING", CHAR_LENGTH, x
    ),
    FunctionType.STRPOS: lambda x, types: render_strpos(x),
    # POWER returns its first argument's type: POWER(2, -1) is 0
    FunctionType.POWER: lambda x, types: f"POWER(CAST({x[0]} AS FLOAT), {x[1]})",
    # T-SQL has no `ln`: a one-argument LOG is the natural log
    FunctionType.LOG: lambda x, types: render_ln_log("LOG", x),
    FunctionType.CAST: lambda x, types: render_cast(x, types),
    FunctionType.DATE_DIFF: lambda x, types: date_diff(x[0], x[1], x[2]),
    FunctionType.DAY_OF_WEEK: lambda x, types: f"({DAY_OF_WEEK.format(expr=x[0])})",
    FunctionType.WEEK: lambda x, types: f"DATEPART(iso_week, {x[0]})",
    FunctionType.DIVIDE: lambda x, types: render_true_divide("float", x, types),
    # no fold over an array
    FunctionType.ARRAY_REDUCE: render_unsupported("array_reduce"),
    FunctionType.BIT_SHIFT_LEFT: lambda x, types: f"LEFT_SHIFT({x[0]}, {x[1]})",
    FunctionType.BIT_SHIFT_RIGHT: lambda x, types: f"RIGHT_SHIFT({x[0]}, {x[1]})",
    # CONCAT skips NULLs natively; `+` propagates (CONCAT_NULL_YIELDS_NULL ON)
    FunctionType.CONCAT: lambda args, types: f"CONCAT({', '.join(args)})",
    FunctionType.CONCAT_STRICT: lambda args, types: f"({' + '.join(args)})",
    FunctionType.CONCAT_WS: lambda args, types: f"CONCAT_WS({', '.join(args)})",
}

MAX_IDENTIFIER_LENGTH = 128


class SqlServerDialect(BaseDialect):
    NULL_SORT = NullSort.SMALLEST
    NULLS_ORDER_SYNTAX = False
    FUNCTION_MAP: ClassVar[dict[FunctionType, Callable[..., str]]] = {
        **BaseDialect.FUNCTION_MAP,
        **FUNCTION_MAP,
    }
    # T-SQL has no `string`, `bool`, `double` or `timestamptz`
    DATATYPE_MAP: ClassVar[dict[DataType, str]] = {
        **BaseDialect.DATATYPE_MAP,
        DataType.STRING: "NVARCHAR(MAX)",
        DataType.BYTES: "VARBINARY(MAX)",
        DataType.BOOL: "BIT",
        DataType.DOUBLE: "FLOAT",
        DataType.TIMESTAMP: "DATETIMEOFFSET",
    }
    QUOTE_CHARACTER = '"'
    ILIKE_AS_LOWER_LIKE = ("LOWER", "LIKE", "NOT ")
    # T-SQL reads `[...]` in a pattern as a character class
    LIKE_SPECIAL_CHARACTERS = "["
    LIMIT_STYLE = "TOP"
    RECURSIVE_KEYWORD = ""
    SUPPORTS_AGGREGATE_GROUPING_MODES = True
    SUPPORTS_ARRAYS = False
    # Msg 208: `Invalid object name 'dbo.orders'.`
    TABLE_NOT_FOUND_PATTERN = r"Invalid object name"
    # Msg 207: `Invalid column name 'updated_at'.` Msg 4104 (multi-part
    # identifier could not be bound) is deliberately excluded — the alias
    # trilogy emits always binds, so that would mean a generated-SQL bug.
    COLUMN_NOT_FOUND_PATTERN = r"Invalid column name"

    def staging_table_name(self, query) -> str:
        """T-SQL marks a session-local temp table with a leading ``#``; without
        it the staging table is a permanent one in the default schema."""
        return f"#{super().staging_table_name(query)}"

    def render_staging_create(self, target: str, staged: str) -> str:
        """T-SQL has no ``CREATE TABLE ... AS SELECT``; ``SELECT ... INTO``
        creates the table from the query's shape instead."""
        return f"SELECT * INTO {staged} FROM {target} WHERE 1=0"

    def get_table_schema(
        self, executor, table_name: str, schema: str | None = None
    ) -> list[TableColumn]:
        """Defaults to 'dbo' schema if none specified."""
        if not schema:
            schema = "dbo"

        column_query = f"""
        SELECT
            column_name,
            data_type,
            is_nullable,
            '' as column_comment
        FROM information_schema.columns
        WHERE table_name = '{table_name}'
        AND table_schema = '{schema}'
        ORDER BY ordinal_position
        """

        rows = executor.execute_raw_sql(column_query).fetchall()
        return self._columns_from_info_schema_rows(rows)

    def get_table_primary_keys(
        self, executor, table_name: str, schema: str | None = None
    ) -> list[str]:
        """Uses sys catalog views for more reliable constraint information."""
        if not schema:
            schema = "dbo"

        pk_query = f"""
        SELECT c.name
        FROM sys.indexes i
        INNER JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
        INNER JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
        INNER JOIN sys.tables t ON i.object_id = t.object_id
        INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
        WHERE i.is_primary_key = 1
        AND t.name = '{table_name}'
        AND s.name = '{schema}'
        ORDER BY ic.key_ordinal
        """

        rows = executor.execute_raw_sql(pk_query).fetchall()
        return [row[0] for row in rows]

    def compile_statement(self, query: PROCESSED_STATEMENT_TYPES) -> str:
        base = super().compile_statement(query)
        if isinstance(query, (ProcessedQuery, ProcessedQueryPersist)):
            for cte in query.ctes:
                if len(cte.name) > MAX_IDENTIFIER_LENGTH:
                    new_name = f"rhash_{string_to_hash(cte.name)}"
                    base = base.replace(cte.name, new_name)
        return base
