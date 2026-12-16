from collections.abc import Callable
from typing import ClassVar

from trilogy.core.enums import FunctionType, NullSort, UnnestMode
from trilogy.core.models.core import CONCRETE_TYPES, DataType
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.base_datatypes import TableColumn
from trilogy.dialect.base_functions import (
    is_array_arg,
    render_ln_log,
    render_present_extreme,
)
from trilogy.dialect.common import (
    CONCAT_COALESCE_UPPER,
    SQL_STANDARD_EXTRACT,
    sunday_first_from_iso,
)


def day_of_week(expr: str) -> str:
    # DAYOFWEEK follows the session's WEEK_START; the ISO form does not
    return sunday_first_from_iso(f"DAYOFWEEKISO({expr})")


def date_part(expr: str, part: str) -> str:
    if part == "day_of_week":
        return day_of_week(expr)
    if part == "week":
        return f"WEEKISO({expr})"
    return f"DATE_PART({part}, {expr})"


FUNCTION_MAP = {
    FunctionType.CONTAINS: lambda x, types: (
        f"ARRAY_CONTAINS({x[1]}::variant, {x[0]})"
        if is_array_arg(types)
        else f"CONTAINS(LOWER({x[0]}), LOWER({x[1]}))"
    ),
    # there is no STRPOS; POSITION takes the needle first
    FunctionType.STRPOS: lambda x, types: f"POSITION({x[1]}, {x[0]})",
    # there is no LOG10, and LOG(1, x) raises: change the base over LN
    FunctionType.LOG: lambda x, types: render_ln_log("LN", x),
    FunctionType.GREATEST: render_present_extreme("GREATEST"),
    FunctionType.LEAST: render_present_extreme("LEAST"),
    FunctionType.BIT_AND: lambda x, types: f"BITAND({x[0]}, {x[1]})",
    FunctionType.BIT_OR: lambda x, types: f"BITOR({x[0]}, {x[1]})",
    FunctionType.BIT_XOR: lambda x, types: f"BITXOR({x[0]}, {x[1]})",
    FunctionType.BIT_SHIFT_LEFT: lambda x, types: f"BITSHIFTLEFT({x[0]}, {x[1]})",
    FunctionType.BIT_SHIFT_RIGHT: lambda x, types: f"BITSHIFTRIGHT({x[0]}, {x[1]})",
    FunctionType.ARRAY_REDUCE: lambda x, types: f"REDUCE({x[0]}, {x[4]}, ({x[1]}, {x[2]}) -> {x[3]})",
    **SQL_STANDARD_EXTRACT,
    FunctionType.DAY_OF_WEEK: lambda x, types: day_of_week(x[0]),
    FunctionType.WEEK: lambda x, types: f"WEEKISO({x[0]})",
    # math
    FunctionType.POWER: lambda x, types: f"POWER({x[0]}, {x[1]})",
    FunctionType.UNNEST: lambda x, types: f"table(flatten({x[0]}))",
    FunctionType.ARRAY: lambda x, types: f"ARRAY_CONSTRUCT({', '.join(x)})",
    # no FILTER clause; ARRAY_AGG ignores NULL elements natively, and returns
    # an empty array where every other dialect's group of no values is NULL
    FunctionType.ARRAY_AGG: lambda x, types: (
        f"NULLIF(array_agg({x[0]}), ARRAY_CONSTRUCT())"
    ),
    FunctionType.CURRENT_DATETIME: lambda x, types: "LOCALTIMESTAMP()::TIMESTAMP_NTZ",
    FunctionType.CURRENT_DATE: lambda x, types: "CURRENT_DATE()",
    FunctionType.CURRENT_TIMESTAMP: lambda x, types: "CURRENT_TIMESTAMP()",
    # Snowflake date functions use different argument order
    FunctionType.DATE_TRUNCATE: lambda x, types: f"DATE_TRUNC({x[1]}, {x[0]})",
    FunctionType.DATE_PART: lambda x, types: date_part(x[0], x[1]),
    FunctionType.DATE_ADD: lambda x, types: f"DATEADD({x[1]}, {x[2]}, {x[0]})",
    FunctionType.DATE_SUB: lambda x, types: f"DATEADD({x[1]}, -({x[2]}), {x[0]})",
    FunctionType.DATE_DIFF: lambda x, types: f"DATEDIFF({x[2]}, {x[0]}, {x[1]})",
    # CONCAT_WS propagates NULL too; ARRAY_CONSTRUCT_COMPACT drops NULL elements.
    **CONCAT_COALESCE_UPPER,
    FunctionType.CONCAT_WS: lambda x, types: (
        f"ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT({', '.join(x[1:])}), {x[0]})"
    ),
}


MAX_IDENTIFIER_LENGTH = 50


class SnowflakeDialect(BaseDialect):
    NULL_SORT = NullSort.LARGEST
    FUNCTION_MAP: ClassVar[dict[FunctionType, Callable[..., str]]] = {
        **BaseDialect.FUNCTION_MAP,
        **FUNCTION_MAP,
    }
    DATATYPE_MAP: ClassVar[dict[DataType, str]] = {
        **BaseDialect.DATATYPE_MAP,
        DataType.DATETIME: "TIMESTAMP_NTZ",
        DataType.TIMESTAMP: "TIMESTAMP_TZ",
    }
    QUOTE_CHARACTER = '"'
    STRING_LITERAL_BACKSLASH_ESCAPES = True
    QUOTE_CTE_NAMES = True
    UNNEST_MODE = UnnestMode.SNOWFLAKE
    SUPPORTS_AGGREGATE_GROUPING_MODES = True
    SUPPORTS_QUALIFY = True
    TABLE_NOT_FOUND_PATTERN = "does not exist"
    COLUMN_NOT_FOUND_PATTERN = "invalid identifier"
    # Every DDL statement commits the transaction it runs in.
    TRANSACTIONAL_DDL = False

    def render_string_literal(self, value: str) -> str:
        # Snowflake treats backslash as an escape character in string literals.
        return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"

    def render_empty_copy(self, target: str, staged: str) -> list[str]:
        target, staged = self.safe_quote(target), self.safe_quote(staged)
        return [f"CREATE TABLE {staged} LIKE {target}"]

    def render_table_clone(self, target: str, staged: str) -> list[str]:
        """Zero-copy clone: the staging table shares the target's micro-partitions
        until the append writes to it."""
        return [
            f"CREATE TABLE {self.safe_quote(staged)} CLONE {self.safe_quote(target)}"
        ]

    def render_table_swap(self, target: str, staged: str, replace: bool) -> list[str]:
        """``COPY GRANTS`` keeps the privileges granted on the published name,
        which a plain replace would drop along with the old table."""
        target, staged = self.safe_quote(target), self.safe_quote(staged)
        if not replace:
            return [f"CREATE TABLE {target} CLONE {staged}"]
        return [f"CREATE OR REPLACE TABLE {target} CLONE {staged} COPY GRANTS"]

    def render_array_member_source(
        self, array_sql: str, from_clause: str | None, member_type: CONCRETE_TYPES
    ) -> tuple[str, str]:
        """FLATTEN is a table function; the element lands in its `value` column.

        That column is a VARIANT — `value` for the string element `24128` is
        the JSON text `"24128"`, which matches no VARCHAR probe — so it is cast
        back to what the probe presents. Casting the member rather than
        stringifying both sides keeps 1 and '1' distinct."""
        alias = self.ARRAY_MEMBER_SOURCE_ALIAS
        if from_clause:
            source = f"{from_clause}, lateral flatten(input => {array_sql}) as {alias}"
        else:
            source = f"table(flatten(input => {array_sql})) as {alias}"
        return source, f"cast({alias}.value as {self.render_expr(member_type)})"

    def get_table_schema(
        self, executor, table_name: str, schema: str | None = None
    ) -> list[TableColumn]:
        """Snowflake stores unquoted identifiers as UPPER and quoted as lowercase.
        Use UPPER() comparison to find tables regardless of how they were created.
        """
        table_name_upper = table_name.upper()

        column_query = f"""
        SELECT
            column_name,
            data_type,
            is_nullable,
            comment as column_comment
        FROM information_schema.columns
        WHERE UPPER(table_name) = '{table_name_upper}'
        """
        if schema:
            schema_upper = schema.upper()
            column_query += f" AND UPPER(table_schema) = '{schema_upper}'"
        column_query += " ORDER BY ordinal_position"

        rows = executor.execute_raw_sql(column_query).fetchall()
        return self._columns_from_info_schema_rows(rows)

    # Snowflake information_schema reports internal type names that differ from DDL tokens.
    # e.g. INTEGER/NUMBER → "NUMBER", VARCHAR/TEXT → "TEXT", TIMESTAMP_NTZ → "TIMESTAMP_NTZ".
    # Extends the shared base map; bare TIMESTAMP defaults to TIMESTAMP_NTZ semantics.
    DB_COLUMN_TYPE_MAP: ClassVar[dict[str, DataType]] = {
        **BaseDialect.DB_COLUMN_TYPE_MAP,
        "number": DataType.INTEGER,
        "timestamp": DataType.DATETIME,
        "timestamp_ntz": DataType.DATETIME,
        "timestamp_ltz": DataType.TIMESTAMP,
        "timestamp_tz": DataType.TIMESTAMP,
    }

    def get_table_primary_keys(
        self, executor, table_name: str, schema: str | None = None
    ) -> list[str]:
        """Uses SHOW PRIMARY KEYS; note Snowflake PKs are not enforced."""
        table_name_upper = table_name.upper()

        # Use SHOW PRIMARY KEYS command (column_name is at index 4)
        if schema:
            schema_upper = schema.upper()
            pk_query = f"SHOW PRIMARY KEYS IN {schema_upper}.{table_name_upper}"
        else:
            pk_query = f"SHOW PRIMARY KEYS IN {table_name_upper}"

        rows = executor.execute_raw_sql(pk_query).fetchall()
        return [row[4] for row in rows] if rows else []
