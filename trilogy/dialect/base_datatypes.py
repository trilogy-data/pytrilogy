"""Datatype names, the engine column types they read back from, and a
column a schema read returns."""

from dataclasses import dataclass

from trilogy.core.models.core import DataType


@dataclass
class TableColumn:
    """A single column from a table schema, as returned by ``get_table_schema``.

    ``raw_db_type`` is the dialect's own type string; ``trilogy_type`` is that
    string mapped through the dialect's type map (``normalize_db_type``), so
    callers never have to re-run the mapping themselves.
    """

    column_name: str
    raw_db_type: str
    trilogy_type: DataType
    is_nullable: bool = True
    comment: str | None = None


def nullable_from_str(value: object) -> bool:
    """Interpret an information_schema ``is_nullable`` value as a bool.

    Nullable unless the value is explicitly ``NO`` (case-insensitive)."""
    return str(value).strip().upper() != "NO"


# Datatypes whose CONSTANT values can be inlined into SQL without
# parameterisation. INTEGER / BOOL round-trip cleanly through engine
# parsing; FLOAT is excluded because DuckDB parses dotted literals as
# DECIMAL, which would change result types from float to Decimal.
INLINE_SAFE_PARAM_DATATYPES = frozenset({DataType.INTEGER, DataType.BOOL})


DATATYPE_MAP: dict[DataType, str] = {
    DataType.STRING: "string",
    DataType.BYTES: "bytes",
    DataType.INTEGER: "int",
    DataType.FLOAT: "float",
    DataType.DOUBLE: "double",
    DataType.BOOL: "bool",
    DataType.NUMERIC: "numeric",
    DataType.MAP: "map",
    DataType.DATE: "date",
    DataType.DATETIME: "datetime",
    DataType.TIMESTAMP: "timestamptz",
    DataType.ARRAY: "list",
}


COMPLEX_DATATYPE_MAP = {
    DataType.ARRAY: lambda x: f"{x}[]",
}


# Maps lowercased DB type names (as returned by information_schema, SQLite's
# PRAGMA table_info, or DuckDB's DESCRIBE) to DataType. `normalize_db_type`
# strips any "(...)" precision suffix before lookup. These are the cross-dialect
# standard SQL spellings, so dialects without an override (Postgres, SQLite,
# Presto, SQL Server) still resolve common columns; dialects with engine-specific
# spellings extend or override this map.
DB_COLUMN_TYPE_MAP: dict[str, DataType] = {
    # integer
    "int": DataType.INTEGER,
    "integer": DataType.INTEGER,
    "int4": DataType.INTEGER,
    "int2": DataType.INTEGER,
    "smallint": DataType.INTEGER,
    "tinyint": DataType.INTEGER,
    "mediumint": DataType.INTEGER,
    "signed": DataType.INTEGER,
    # bigint
    "bigint": DataType.BIGINT,
    "int8": DataType.BIGINT,
    "long": DataType.BIGINT,
    # float
    "float": DataType.FLOAT,
    "float4": DataType.FLOAT,
    "float8": DataType.DOUBLE,
    "real": DataType.FLOAT,
    "double": DataType.DOUBLE,
    "double precision": DataType.DOUBLE,
    # numeric / decimal
    "numeric": DataType.NUMERIC,
    "decimal": DataType.NUMERIC,
    "money": DataType.NUMERIC,
    # string
    "string": DataType.STRING,
    "char": DataType.STRING,
    "nchar": DataType.STRING,
    "varchar": DataType.STRING,
    "nvarchar": DataType.STRING,
    "character": DataType.STRING,
    "character varying": DataType.STRING,
    "varying character": DataType.STRING,
    "bpchar": DataType.STRING,
    "text": DataType.STRING,
    "ntext": DataType.STRING,
    "tinytext": DataType.STRING,
    "mediumtext": DataType.STRING,
    "longtext": DataType.STRING,
    "clob": DataType.STRING,
    "uuid": DataType.STRING,
    "uniqueidentifier": DataType.STRING,
    # boolean
    "bool": DataType.BOOL,
    "boolean": DataType.BOOL,
    "bit": DataType.BOOL,
    # bytes
    "bytes": DataType.BYTES,
    "blob": DataType.BYTES,
    "bytea": DataType.BYTES,
    "binary": DataType.BYTES,
    "varbinary": DataType.BYTES,
    # date / time
    "date": DataType.DATE,
    "datetime": DataType.DATETIME,
    "datetime2": DataType.DATETIME,
    "smalldatetime": DataType.DATETIME,
    # SQL standard: a bare TIMESTAMP is WITHOUT TIME ZONE
    "timestamp": DataType.DATETIME,
    "timestamp without time zone": DataType.DATETIME,
    "timestamp with time zone": DataType.TIMESTAMP,
    "timestamptz": DataType.TIMESTAMP,
    "datetimeoffset": DataType.TIMESTAMP,
    # geospatial
    "geography": DataType.GEOGRAPHY,
    "geometry": DataType.GEOGRAPHY,
    # complex
    "map": DataType.MAP,
    "array": DataType.ARRAY,
    "list": DataType.ARRAY,
}
