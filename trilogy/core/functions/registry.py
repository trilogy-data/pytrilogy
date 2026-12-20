from dataclasses import dataclass

from trilogy.core.enums import FunctionType, InfiniteFunctionArgs, Purpose
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    MapType,
)

VALID_INPUT_ITEM = DataType | ArrayType | MapType


VALID_INPUTS_TYPE = set[VALID_INPUT_ITEM] | list[set[VALID_INPUT_ITEM]]


@dataclass
class FunctionConfig:
    arg_count: int = 1
    valid_inputs: VALID_INPUTS_TYPE | None = None
    output_purpose: Purpose | None = None


# Numeric argument types accepted by math / aggregate functions. SQL backends
# coerce freely across this family, so a function that accepts one accepts all.
INTEGER_INPUT_TYPES: set[VALID_INPUT_ITEM] = {DataType.INTEGER, DataType.BIGINT}


NUMERIC_INPUT_TYPES: set[VALID_INPUT_ITEM] = {
    DataType.INTEGER,
    DataType.BIGINT,
    DataType.FLOAT,
    DataType.DOUBLE,
    DataType.NUMBER,
    DataType.NUMERIC,
}


FUNCTION_REGISTRY: dict[FunctionType, FunctionConfig] = {
    FunctionType.ALIAS: FunctionConfig(
        arg_count=1,
    ),
    FunctionType.NOOP: FunctionConfig(
        arg_count=1,
    ),
    FunctionType.PARENTHETICAL: FunctionConfig(
        arg_count=1,
    ),
    FunctionType.UNNEST: FunctionConfig(
        valid_inputs={
            DataType.ARRAY,
        },
        output_purpose=Purpose.KEY,
        arg_count=1,
    ),
    FunctionType.DATE_SPINE: FunctionConfig(
        valid_inputs={
            DataType.DATE,
        },
        output_purpose=Purpose.KEY,
        arg_count=2,
    ),
    FunctionType.RECURSE_EDGE: FunctionConfig(
        arg_count=2,
    ),
    FunctionType.GROUP: FunctionConfig(
        arg_count=-1,
    ),
    FunctionType.GRAIN_PIN: FunctionConfig(
        arg_count=-1,
    ),
    FunctionType.COUNT: FunctionConfig(
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.COUNT_DISTINCT: FunctionConfig(
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.GROUPING: FunctionConfig(
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.GROUPING_ID: FunctionConfig(
        output_purpose=Purpose.METRIC,
        arg_count=InfiniteFunctionArgs,
    ),
    # MAX/MIN are lexicographic over STRING and orderable for BOOL in every SQL
    # dialect we target (DuckDB, Postgres, SQLite, BigQuery, Snowflake, Trino,
    # MySQL, Redshift, SQL Server), so STRING/BOOL are valid inputs.
    FunctionType.MAX: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES
        | {
            DataType.DATE,
            DataType.DATETIME,
            DataType.TIMESTAMP,
            DataType.BOOL,
            DataType.STRING,
        },
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.MIN: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES
        | {
            DataType.DATE,
            DataType.DATETIME,
            DataType.TIMESTAMP,
            DataType.BOOL,
            DataType.STRING,
        },
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.SPLIT: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.INDEX_ACCESS: FunctionConfig(
        valid_inputs=[
            {
                DataType.ARRAY,
            },
            {
                DataType.INTEGER,
            },
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.MAP_KEYS: FunctionConfig(
        valid_inputs={
            DataType.MAP,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.MAP_VALUES: FunctionConfig(
        valid_inputs={
            DataType.MAP,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.GENERATE_ARRAY: FunctionConfig(
        valid_inputs={
            DataType.INTEGER,
            DataType.INTEGER,
            DataType.INTEGER,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.ARRAY_DISTINCT: FunctionConfig(
        valid_inputs={
            DataType.ARRAY,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.ARRAY_SORT: FunctionConfig(
        valid_inputs=[
            {DataType.ARRAY},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.ARRAY_TRANSFORM: FunctionConfig(
        valid_inputs=[
            {
                DataType.ARRAY,
            },
            {*DataType},
            {*DataType},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.ARRAY_FILTER: FunctionConfig(
        valid_inputs=[
            {
                DataType.ARRAY,
            },
            {*DataType},
            {*DataType},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    # (array, accumulator binding, element binding, step body, initial value)
    FunctionType.ARRAY_REDUCE: FunctionConfig(
        valid_inputs=[
            {DataType.ARRAY},
            {*DataType},
            {*DataType},
            {*DataType},
            {*DataType},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=5,
    ),
    FunctionType.ARRAY_TO_STRING: FunctionConfig(
        # any element type is accepted; dialects that require a string array
        # cast the members on render
        valid_inputs=[
            {DataType.ARRAY},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.ARRAY_SUM: FunctionConfig(
        valid_inputs={
            ArrayType(type=DataType.INTEGER),
            ArrayType(type=DataType.BIGINT),
            ArrayType(type=DataType.FLOAT),
            ArrayType(type=DataType.NUMBER),
            ArrayType(type=DataType.NUMERIC),
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.MAP_ACCESS: FunctionConfig(
        valid_inputs=[
            {
                DataType.MAP,
            },
            {
                DataType.INTEGER,
                DataType.STRING,
            },
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.ATTR_ACCESS: FunctionConfig(
        valid_inputs=[
            {DataType.STRUCT},
            {
                DataType.STRING,
            },
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.ABS: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.NULLIF: FunctionConfig(
        valid_inputs={*DataType},
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.PRIOR: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.COALESCE: FunctionConfig(
        valid_inputs={*DataType},
        output_purpose=Purpose.PROPERTY,
        arg_count=-1,
    ),
    FunctionType.GREATEST: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES
        | {DataType.DATE, DataType.DATETIME, DataType.TIMESTAMP, DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=-1,
    ),
    FunctionType.LEAST: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES
        | {DataType.DATE, DataType.DATETIME, DataType.TIMESTAMP, DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=-1,
    ),
    FunctionType.CURRENT_DATE: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        arg_count=0,
    ),
    FunctionType.CURRENT_DATETIME: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        arg_count=0,
    ),
    FunctionType.CURRENT_TIMESTAMP: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        arg_count=0,
    ),
    FunctionType.BOOL: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.STRPOS: FunctionConfig(
        valid_inputs=[
            {DataType.STRING},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.REPLACE: FunctionConfig(
        valid_inputs=[
            {DataType.STRING},
            {DataType.STRING},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.CONTAINS: FunctionConfig(
        # overloaded: substring search on a string, membership on an array.
        # The second argument is checked against the first in
        # validate_contains_arguments, which positional valid_inputs can't express.
        valid_inputs=[
            {DataType.STRING, DataType.ARRAY},
            {*DataType},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.TRIM: FunctionConfig(
        valid_inputs=[
            {DataType.STRING},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.LTRIM: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.RTRIM: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.SUBSTRING: FunctionConfig(
        valid_inputs=[{DataType.STRING}, {DataType.INTEGER}, {DataType.INTEGER}],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.UNION: FunctionConfig(
        valid_inputs={*DataType},
        output_purpose=Purpose.KEY,
        arg_count=-1,
    ),
    FunctionType.UPPER: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.LOWER: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.REGEXP_CONTAINS: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.REGEXP_EXTRACT: FunctionConfig(
        valid_inputs=[{DataType.STRING}, {DataType.STRING}, {DataType.INTEGER}],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.REGEXP_REPLACE: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.DATE: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.DATE_TRUNCATE: FunctionConfig(
        valid_inputs=[
            {
                DataType.DATE,
                DataType.TIMESTAMP,
                DataType.DATETIME,
            },
            {DataType.DATE_PART},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.DATE_PART: FunctionConfig(
        valid_inputs=[
            {
                DataType.DATE,
                DataType.TIMESTAMP,
                DataType.DATETIME,
            },
            {DataType.DATE_PART},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.DATE_ADD: FunctionConfig(
        valid_inputs=[
            {
                DataType.DATE,
                DataType.TIMESTAMP,
                DataType.DATETIME,
                DataType.STRING,
            },
            {DataType.DATE_PART},
            {DataType.INTEGER},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.DATE_SUB: FunctionConfig(
        valid_inputs=[
            {
                DataType.DATE,
                DataType.TIMESTAMP,
                DataType.DATETIME,
                DataType.STRING,
            },
            {DataType.DATE_PART},
            {DataType.INTEGER},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.DATE_DIFF: FunctionConfig(
        valid_inputs=[
            {
                DataType.DATE,
                DataType.TIMESTAMP,
                DataType.DATETIME,
                DataType.STRING,
            },
            {
                DataType.DATE,
                DataType.TIMESTAMP,
                DataType.DATETIME,
                DataType.STRING,
            },
            {DataType.DATE_PART},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
    FunctionType.DATETIME: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.TIMESTAMP: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.SECOND: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.MINUTE: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.HOUR: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.DAY: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.DAY_NAME: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            # DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.WEEK: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.MONTH: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.MONTH_NAME: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            # DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.FORMAT_TIME: FunctionConfig(
        valid_inputs=[
            {
                DataType.DATE,
                DataType.TIMESTAMP,
                DataType.DATETIME,
            },
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.PARSE_TIME: FunctionConfig(
        valid_inputs=[
            {DataType.STRING},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.QUARTER: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.YEAR: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.DAY_OF_WEEK: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.ADD: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.SUBTRACT: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.MULTIPLY: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.POWER: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        # engines raise to a power in double precision: `2 ** -1` is 0.5
        arg_count=2,
    ),
    FunctionType.DIVIDE: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.BIT_AND: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.BIT_OR: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.BIT_XOR: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.BIT_SHIFT_LEFT: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.BIT_SHIFT_RIGHT: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.MOD: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
            {DataType.INTEGER},
        ],
        output_purpose=Purpose.PROPERTY,
        # the remainder has the dividend's fraction: `2.5 % 2` is 0.5
        arg_count=2,
    ),
    FunctionType.SQRT: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.LOG: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.RANDOM: FunctionConfig(
        valid_inputs=[],
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.ROUND: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
            {DataType.INTEGER},
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.FLOOR: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.CEIL: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.CUSTOM: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.SIMPLE_CASE: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CASE: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CAST: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.CONCAT: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CONCAT_STRICT: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CONCAT_WS: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CONSTANT: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        arg_count=1,
    ),
    FunctionType.TYPED_CONSTANT: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        arg_count=2,
    ),
    FunctionType.IS_NULL: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.IS_NOT_DISTINCT: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.STRUCT: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.ARRAY: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.LENGTH: FunctionConfig(
        valid_inputs={DataType.STRING, DataType.ARRAY, DataType.MAP},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.SUM: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES | {DataType.BOOL},
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.ARRAY_AGG: FunctionConfig(
        valid_inputs={*DataType},
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.ANY: FunctionConfig(
        valid_inputs={*DataType},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.BOOL_AND: FunctionConfig(
        valid_inputs={DataType.BOOL},
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.BOOL_OR: FunctionConfig(
        valid_inputs={DataType.BOOL},
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.AVG: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.STDDEV: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.VARIANCE: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.METRIC,
        arg_count=1,
    ),
    FunctionType.UNIX_TO_TIMESTAMP: FunctionConfig(
        valid_inputs={DataType.INTEGER, DataType.BIGINT},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.HASH: FunctionConfig(
        valid_inputs={
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.HEX: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.GEO_POINT: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.GEO_FROM_TEXT: FunctionConfig(
        valid_inputs={DataType.STRING, DataType.BYTES},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.GEO_DISTANCE: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.GEO_CONTAINS: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
    ),
    FunctionType.GEO_X: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.GEO_Y: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.GEO_CENTROID: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        arg_count=1,
    ),
    FunctionType.GEO_TRANSFORM: FunctionConfig(
        valid_inputs=[
            {DataType.GEOGRAPHY},
            NUMERIC_INPUT_TYPES,
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        arg_count=3,
    ),
}


EXCLUDED_FUNCTIONS = {
    FunctionType.CUSTOM,
    # Temporary
    FunctionType.DATE_LITERAL,
    FunctionType.DATETIME_LITERAL,
    # constructed directly by the parser for composite membership, never via create_function
    FunctionType.ROW_TUPLE,
    # internal row counter (datasource grain checks); not in the grammar
    FunctionType.ROW_COUNT,
}


def _check_registry_complete() -> None:
    for k in FunctionType.__members__.values():
        if k not in FUNCTION_REGISTRY and k not in EXCLUDED_FUNCTIONS:
            raise InvalidSyntaxException(
                f"Function enum value {k} not in creation registry"
            )


_check_registry_complete()
