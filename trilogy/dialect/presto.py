from collections.abc import Callable
from typing import ClassVar

from trilogy.core.enums import FunctionType, GroupMode, UnnestMode
from trilogy.core.models.core import CONCRETE_TYPES, DataType
from trilogy.core.statements.execute import CreateTableInfo
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.base_functions import render_present_extreme, render_true_divide
from trilogy.dialect.common import (
    CONCAT_COALESCE_LOWER,
    SQL_STANDARD_EXTRACT,
    render_text_bool_cast,
    sunday_first_from_iso,
)

FUNCTION_MAP = {
    FunctionType.GREATEST: render_present_extreme("greatest"),
    FunctionType.LEAST: render_present_extreme("least"),
    FunctionType.BIT_AND: lambda x, types: f"bitwise_and({x[0]}, {x[1]})",
    FunctionType.BIT_OR: lambda x, types: f"bitwise_or({x[0]}, {x[1]})",
    FunctionType.BIT_XOR: lambda x, types: f"bitwise_xor({x[0]}, {x[1]})",
    FunctionType.BIT_SHIFT_LEFT: lambda x, types: f"bitwise_left_shift({x[0]}, {x[1]})",
    FunctionType.BIT_SHIFT_RIGHT: lambda x, types: f"bitwise_right_shift({x[0]}, {x[1]})",
    FunctionType.ARRAY_REDUCE: lambda x, types: f"reduce({x[0]}, {x[4]}, ({x[1]}, {x[2]}) -> {x[3]}, s -> s)",
    FunctionType.INDEX_ACCESS: lambda x, types: f"element_at({x[0]},{x[1]})",
    **SQL_STANDARD_EXTRACT,
    FunctionType.DAY_OF_WEEK: lambda x, types: sunday_first_from_iso(
        f"day_of_week({x[0]})"
    ),
    # math
    FunctionType.DIVIDE: lambda x, types: render_true_divide("double", x, types),
    FunctionType.DATE_ADD: lambda x, types: f"date_add({x[1]},{x[2]}, {x[0]})",
    FunctionType.DATE_SUB: lambda x, types: f"date_add({x[1]},-({x[2]}), {x[0]})",
    FunctionType.CURRENT_DATE: lambda x, types: "CURRENT_DATE",
    FunctionType.CURRENT_DATETIME: lambda x, types: "LOCALTIMESTAMP",
    FunctionType.CURRENT_TIMESTAMP: lambda x, types: "CURRENT_TIMESTAMP",
    # an offset in the literal is what makes it a timestamp with time zone
    FunctionType.DATETIME_LITERAL: lambda x, types: f"timestamp '{x}'",
    FunctionType.ARRAY: lambda x, types: f"ARRAY[{', '.join(x)}]",
    # regex
    FunctionType.REGEXP_CONTAINS: lambda x, types: f"REGEXP_LIKE({x[0]}, {x[1]})",
    # array_join omits NULL elements when no null_replacement is given.
    **CONCAT_COALESCE_LOWER,
    FunctionType.CAST: render_text_bool_cast,
    FunctionType.CONCAT_WS: lambda x, types: (
        f"array_join(ARRAY[{', '.join(x[1:])}], {x[0]})"
    ),
}

MAX_IDENTIFIER_LENGTH = 50


class PrestoDialect(BaseDialect):
    FUNCTION_MAP: ClassVar[dict[FunctionType, Callable[..., str]]] = {
        **BaseDialect.FUNCTION_MAP,
        **FUNCTION_MAP,
    }
    QUOTE_CHARACTER = '"'
    ILIKE_AS_LOWER_LIKE = ("LOWER", "LIKE", "NOT ")

    DATATYPE_MAP: ClassVar[dict[DataType, str]] = {
        **BaseDialect.DATATYPE_MAP,
        DataType.NUMERIC: "DECIMAL",
        # there is no `float`; REAL is 4 bytes
        DataType.FLOAT: "double",
        DataType.STRING: "VARCHAR",
        DataType.DATETIME: "timestamp",
        DataType.TIMESTAMP: "timestamp with time zone",
    }
    # `line 1:15: Table 'hive.default.orders' does not exist`; the client also
    # surfaces the engine's error name, which is matched for both forms.
    TABLE_NOT_FOUND_PATTERN = (
        r"(Table|Schema) '.+' does not exist|TABLE_NOT_FOUND|SCHEMA_NOT_FOUND"
    )
    # `line 1:12: Column 'updated_at' cannot be resolved`
    COLUMN_NOT_FOUND_PATTERN = r"Column '.+' cannot be resolved|COLUMN_NOT_FOUND"
    UNNEST_MODE = UnnestMode.PRESTO
    GROUP_MODE = GroupMode.BY_INDEX
    SUPPORTS_AGGREGATE_GROUPING_MODES = True
    SUPPORTS_QUALIFY = True
    ALIAS_ORDER_REFERENCING_ALLOWED = (
        False  # some complex presto functions don't support aliasing
    )
    # No transactional DDL; the publish is the base drop-and-rename.
    TRANSACTIONAL_DDL = False

    def render_empty_copy(self, target: str, staged: str) -> list[str]:
        """``LIKE ... INCLUDING PROPERTIES`` carries the connector properties
        (``partitioned_by`` above all) that a ``CREATE TABLE AS`` would drop,
        and that the published table has to keep after the rename."""
        target, staged = self.safe_quote(target), self.safe_quote(staged)
        return [f"CREATE TABLE {staged} (LIKE {target} INCLUDING PROPERTIES)"]

    def get_table_primary_keys(
        self, executor, table_name: str, schema: str | None = None
    ) -> list[str]:
        """Presto/Trino don't enforce PKs; rely on data-driven grain detection."""
        return []

    def render_array_member_source(
        self, array_sql: str, from_clause: str | None, member_type: CONCRETE_TYPES
    ) -> tuple[str, str]:
        """UNNEST is a relation here, and names its output column via an alias
        list rather than in a select list."""
        source = (
            f"unnest({array_sql}) as {self.ARRAY_MEMBER_SOURCE_ALIAS}"
            f"({self.ARRAY_MEMBER_COLUMN})"
        )
        if from_clause:
            source = f"{from_clause} cross join {source}"
        return source, self.ARRAY_MEMBER_COLUMN

    def render_partition_clause(self, target: CreateTableInfo) -> str:
        """Presto/Trino declare partitioning as a table property.

        The Hive connector requires partition columns to be the LAST columns in
        the table, in partition order — a column list that violates that is
        rejected at CREATE time, so it raises here rather than emitting DDL the
        engine will refuse. (Iceberg has no such rule, but the stricter check is
        the safe default: satisfying it is valid on both. Reordering the columns
        for the user is NOT safe — the persist INSERT is positional, so a table
        whose column order differs from the datasource's would be written to
        wrong.)
        """
        if not target.partition_keys:
            return ""
        names = [column.name for column in target.columns]
        if names[-len(target.partition_keys) :] != target.partition_keys:
            raise ValueError(
                f"{target.name} partitions by {', '.join(target.partition_keys)}, but"
                " Presto/Trino require partition columns to be the last columns of"
                f" the table, in partition order; got {', '.join(names)}."
            )
        keys = ", ".join(
            self.render_string_literal(key) for key in target.partition_keys
        )
        return f"WITH (partitioned_by = ARRAY[{keys}])"


class TrinoDialect(PrestoDialect):
    pass
