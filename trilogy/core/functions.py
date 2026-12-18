from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from trilogy.constants import MagicConstants
from trilogy.core.casts import READ_FUNCTION_TARGETS, text_to_instant

if TYPE_CHECKING:
    from trilogy.parsing.helpers import Meta
from trilogy.core.enums import (
    ComparisonOperator,
    DatePart,
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    InfiniteFunctionArgs,
    Purpose,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.concept import Concept, ConceptRef, UndefinedConcept
from trilogy.core.models.author.conditions import (
    BareCondition,
    Between,
    Comparison,
    Conditional,
    Parenthetical,
    WhereClause,
)
from trilogy.core.models.author.custom import CustomType
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
    OrderItem,
)
from trilogy.core.models.author.lineage import RowsetItem, SubselectItem
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildBetween, BuildComparison
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    ArrayType,
    DataType,
    EnumType,
    MapType,
    NumericType,
    StructType,
    TraitDataType,
    ValidatedType,
    arg_to_datatype,
    base_type,
    is_compatible_datatype,
    literal_element_datatype,
    merge_computed_types,
    merge_datatypes,
)
from trilogy.core.models.environment.concepts import EnvironmentConceptDict
from trilogy.core.models.environment.environment import Environment

GENERIC_ARGS = Concept | ConceptRef | Function | str | int | float | date | datetime


VALID_INPUT_ITEM = DataType | ArrayType | MapType
VALID_INPUTS_TYPE = set[VALID_INPUT_ITEM] | list[set[VALID_INPUT_ITEM]]


@dataclass
class FunctionConfig:
    arg_count: int = 1
    valid_inputs: VALID_INPUTS_TYPE | None = None
    output_purpose: Purpose | None = None
    output_type: (
        DataType | ArrayType | MapType | StructType | NumericType | TraitDataType | None
    ) = None
    output_type_function: Callable | None = None


def get_unnest_output_type(args: list[Any]) -> CONCRETE_TYPES:
    output = arg_to_datatype(args[0])
    if isinstance(output, (ArrayType, MapType)):
        output = output.value_data_type
    else:
        output = DataType.STRING
    return output


def get_coalesce_output_type(args: list[Any]) -> CONCRETE_TYPES:
    non_null = [x for x in args if x != MagicConstants.NULL]
    processed = [arg_to_datatype(x) for x in non_null if x]
    if not processed:
        return DataType.UNKNOWN
    # Bucket by base family so that traits + parameterized variants of the
    # same family (e.g. numeric(15,2)::usd, numeric::usd) collapse together.
    reps = _representative_types(processed)
    if len(reps) == 1:
        return reps[0]
    # Distinct families are fine when pairwise compatible (e.g. mixing FLOAT /
    # NUMERIC / INTEGER) — coalesce to their merged type, matching CASE and SQL
    # (`coalesce(sum(x)::float, 0::numeric)`). Only genuinely-incompatible
    # families (e.g. FLOAT vs STRING) are an error.
    for i, a in enumerate(reps):
        if any(not is_compatible_datatype(a, b) for b in reps[i + 1 :]):
            raise InvalidSyntaxException(
                f"All arguments to coalesce must be of compatible types, have "
                f"{ {arg_to_datatype(x) for x in args} } for {args!s}"
            )
    return merge_computed_types(reps)


def get_avg_output_type(args: list[Any]) -> CONCRETE_TYPES:
    """AVG of an integer input is fractional — SQL engines return a double —
    so integer families promote to DOUBLE. Fractional inputs (float, numeric)
    keep their type, matching how engines average decimals."""
    base = arg_to_datatype(args[0])
    unwrapped = base.type if isinstance(base, TraitDataType) else base
    if unwrapped in (DataType.INTEGER, DataType.BIGINT):
        return DataType.DOUBLE
    return base


INTEGER_PRECISION = {DataType.INTEGER: 10, DataType.BIGINT: 19}
MAX_DECIMAL_PRECISION = 38


def _decimal_digits(datatype: Any) -> tuple[int, int]:
    if isinstance(datatype, NumericType):
        return datatype.precision, datatype.scale
    return INTEGER_PRECISION[datatype], 0


def get_multiply_output_type(args: list[Any]) -> CONCRETE_TYPES:
    """A product of decimals carries the sum of their scales (and precisions),
    as every engine computes it; the merged type would round the product."""
    types = [arg_to_datatype(x) for x in args]
    bases = [x.type if isinstance(x, TraitDataType) else x for x in types]
    if not any(isinstance(x, NumericType) for x in bases) or not all(
        isinstance(x, NumericType) or x in INTEGER_PRECISION for x in bases
    ):
        return merge_computed_types(types)
    precision = sum(_decimal_digits(x)[0] for x in bases)
    scale = sum(_decimal_digits(x)[1] for x in bases)
    return NumericType(
        precision=min(precision, MAX_DECIMAL_PRECISION),
        scale=min(scale, MAX_DECIMAL_PRECISION),
    )


def get_computed_output_type(args: list[Any]) -> CONCRETE_TYPES:
    return merge_computed_types([arg_to_datatype(x) for x in args])


def get_divide_output_type(args: list[Any]) -> CONCRETE_TYPES:
    """`/` is true division, so a quotient of integers or decimals is the
    DOUBLE engines compute; engines that truncate cast an operand
    (`BaseDialect.INTEGER_DIVISION_TRUNCATES`)."""
    types = [arg_to_datatype(x) for x in args]
    bases = {x.type if isinstance(x, TraitDataType) else x for x in types}
    if bases <= {DataType.INTEGER, DataType.BIGINT}:
        return DataType.DOUBLE
    merged = merge_computed_types(types)
    # a decimal quotient has unbounded scale (DuckDB returns a double); the
    # dividend's scale would round it
    if merged.data_type == DataType.NUMERIC:
        return DataType.DOUBLE
    return merged


# Functions whose result can leave the input's declared value domain: the sum
# of bigint[0..716] values is not bounded by 716, nor is score * 2. Order
# statistics and selection functions (min/max/any/coalesce/case) return values
# drawn from the input domain, so they keep it.
DOMAIN_DROPPING_FUNCTIONS = {
    FunctionType.SUM,
    FunctionType.ADD,
    FunctionType.SUBTRACT,
    FunctionType.MULTIPLY,
    FunctionType.DIVIDE,
    FunctionType.POWER,
    FunctionType.ABS,
}


def strip_value_domain(datatype: CONCRETE_TYPES) -> CONCRETE_TYPES:
    """Drop declared value-domain restrictions (ValidatedType ranges/pattern,
    EnumType membership) while keeping the base type and trait annotations."""
    if isinstance(datatype, TraitDataType):
        stripped = strip_value_domain(datatype.type)
        if stripped is not datatype.type:
            return TraitDataType(type=stripped, traits=datatype.traits)
        return datatype
    if isinstance(datatype, (ValidatedType, EnumType)):
        return datatype.type
    return datatype


def refine_output_type(
    operator: FunctionType,
    output_type: CONCRETE_TYPES,
    type_lookup: Callable[[str], CustomType | None] | None,
) -> CONCRETE_TYPES:
    """Single seam for which type refinements survive applying a function:
    declared value domains are a system rule (dropped when the output can
    leave the input domain), trait annotations an author rule (dropped when
    the trait's type declaration lists the operator in its DROP clause)."""
    if operator in DOMAIN_DROPPING_FUNCTIONS:
        output_type = strip_value_domain(output_type)
    if isinstance(output_type, TraitDataType) and type_lookup is not None:
        kept = []
        for trait in output_type.traits:
            declared = type_lookup(trait)
            if declared is not None and operator in declared.drop_on:
                continue
            kept.append(trait)
        if kept != output_type.traits:
            output_type = TraitDataType(type=output_type.type, traits=kept)
    return output_type


def get_transform_output_type(args: list[Any]) -> CONCRETE_TYPES:
    return ArrayType(type=arg_to_datatype(args[2]))


def get_index_output_type(
    args: list[Any],
) -> CONCRETE_TYPES:
    arg = args[0]
    datatype = arg_to_datatype(arg)
    if isinstance(datatype, (ArrayType, MapType)):
        return datatype.value_data_type
    return datatype


def get_attr_datatype(
    args: list[Any],
) -> CONCRETE_TYPES:
    arg = args[0]
    lookup = args[1]
    datatype = arg_to_datatype(arg)
    if isinstance(datatype, StructType):
        return datatype.field_types[lookup]
    return datatype


def get_cast_output_type(
    args: list[Any],
) -> CONCRETE_TYPES:
    base = arg_to_datatype(args[0])
    if isinstance(base, TraitDataType):
        traits = base.traits
    else:
        traits = []
    if isinstance(args[1], TraitDataType):
        return TraitDataType(
            type=args[1].type, traits=list(set(traits + args[1].traits))
        )
    elif traits:
        return TraitDataType(type=args[1], traits=traits)
    return args[1]


def get_output_type_at_index(args, index: int):
    return arg_to_datatype(args[index])


LITERAL_CONSTANT_TYPES = (bool, int, float, str, bytes, Decimal, date, datetime)


def _is_literal_constant(expr: Any) -> bool:
    return isinstance(expr, LITERAL_CONSTANT_TYPES)


def _representative_types(types: list[CONCRETE_TYPES]) -> list[CONCRETE_TYPES]:
    """One representative per distinct base DataType, preferring richer
    (parameterized) types like NumericType over their bare DataType enum."""

    def _bucket(t: CONCRETE_TYPES) -> Any:
        # Unwrap traits — they are pure annotations and should bucket with
        # their underlying type. Then collapse parameterized wrappers
        # (NumericType, ArrayType, ...) down to their base DataType enum so
        # NumericType(15,2) and bare DataType.NUMERIC share a bucket.
        inner = t.type if isinstance(t, TraitDataType) else t
        return inner.data_type if not isinstance(inner, DataType) else inner

    by_base: dict[Any, CONCRETE_TYPES] = {}
    for t in types:
        key = _bucket(t)
        existing = by_base.get(key)
        if existing is None or (
            isinstance(existing, DataType) and not isinstance(t, DataType)
        ):
            by_base[key] = t
    return list(by_base.values())


def _resolve_case_output(branches: list[Any]) -> CONCRETE_TYPES:
    """Compute a CASE's output type.

    Non-constant branches stay strict (differing column types are a likely
    modeling error). A literal-constant branch whose type is compatible with
    the non-constant branch is widened into it, so e.g. ``ELSE 0.0`` inherits
    the ``NumericType`` of the ``THEN`` column instead of forcing a cast.
    """
    non_constant: list[CONCRETE_TYPES] = []
    constant: list[CONCRETE_TYPES] = []
    mapz: dict[str, CONCRETE_TYPES] = {}
    for branch in branches:
        dt = arg_to_datatype(branch.expr)
        mapz[str(branch.expr)] = dt
        if dt == DataType.NULL or dt.data_type == DataType.UNKNOWN:
            continue
        (constant if _is_literal_constant(branch.expr) else non_constant).append(dt)

    def _fail() -> None:
        seen = {t.data_type for t in non_constant + constant}
        raise InvalidSyntaxException(
            f"All case expressions must have the same output datatype, got {seen} from {mapz}"
        )

    nc = _representative_types(non_constant)
    if len(nc) > 1:
        _fail()

    if nc:
        target = nc[0]
        if any(not is_compatible_datatype(target, c) for c in constant):
            _fail()
        return merge_datatypes([target, *constant]) if constant else target

    cc = _representative_types(constant)
    if not cc:
        return DataType.UNKNOWN
    if len(cc) == 1:
        return cc[0]
    for i, a in enumerate(cc):
        if any(not is_compatible_datatype(a, b) for b in cc[i + 1 :]):
            _fail()
    return merge_datatypes(cc)


def validate_simple_case_output(args: list[Any]) -> CONCRETE_TYPES:
    return _resolve_case_output(args[1:])


def validate_case_output(args: list[Any]) -> CONCRETE_TYPES:
    return _resolve_case_output(args)


def create_array_output(args: list[Any]) -> ArrayType:
    # ArrayType has no element nullability to carry
    dtype, _ = literal_element_datatype(args)
    return ArrayType(type=dtype)


def create_struct_output(
    args: list[Any],
) -> StructType:
    zipped = dict(zip(args[1::2], args[::2]))
    types = [arg_to_datatype(x) for x in args[::2]]
    return StructType(fields=types, fields_map=zipped)


def get_date_part_output(args: list[Any]):
    target = args[1]
    if target == DatePart.YEAR:
        return TraitDataType(type=DataType.INTEGER, traits=["year"])
    elif target == DatePart.MONTH:
        return TraitDataType(type=DataType.INTEGER, traits=["month"])
    elif target == DatePart.DAY:
        return TraitDataType(type=DataType.INTEGER, traits=["day"])
    elif target == DatePart.HOUR:
        return TraitDataType(type=DataType.INTEGER, traits=["hour"])
    elif target == DatePart.MINUTE:
        return TraitDataType(type=DataType.INTEGER, traits=["minute"])
    elif target == DatePart.SECOND:
        return TraitDataType(type=DataType.INTEGER, traits=["second"])
    elif target == DatePart.WEEK:
        return TraitDataType(type=DataType.INTEGER, traits=["week"])
    elif target == DatePart.QUARTER:
        return TraitDataType(type=DataType.INTEGER, traits=["quarter"])
    elif target == DatePart.DAY_OF_WEEK:
        return TraitDataType(type=DataType.INTEGER, traits=["day_of_week"])
    else:
        raise InvalidSyntaxException(f"Date part not supported for {target}")


def get_date_trunc_output(
    args: list[Any],
):
    target: DatePart = args[1]
    if target == DatePart.YEAR or target == DatePart.MONTH or target == DatePart.DAY:
        return DataType.DATE
    elif (
        target == DatePart.HOUR
        or target == DatePart.MINUTE
        or target == DatePart.SECOND
    ):
        if arg_to_datatype(args[0]) == DataType.TIMESTAMP:
            return DataType.TIMESTAMP
        return DataType.DATETIME
    elif target == DatePart.WEEK or target == DatePart.QUARTER:
        return DataType.DATE
    else:
        raise InvalidSyntaxException(f"Date truncation not supported for {target}")


SUB_DAY_PARTS = (DatePart.HOUR, DatePart.MINUTE, DatePart.SECOND)


def get_date_offset_output(args: list[Any]) -> DataType:
    """A datetime keeps its type; a date stays a date under a whole-day offset."""
    base = arg_to_datatype(args[0]).data_type
    if base in (DataType.DATETIME, DataType.TIMESTAMP):
        return base
    if args[1] in SUB_DAY_PARTS:
        return DataType.DATETIME
    return DataType.DATE


def get_map_key_type(arg):
    arg_datatype = arg_to_datatype(arg)
    if isinstance(arg_datatype, MapType):
        return ArrayType(type=arg_datatype.key_data_type)
    return ArrayType(type=DataType.STRING)


def get_map_value_type(arg):
    arg_datatype = arg_to_datatype(arg)
    if isinstance(arg_datatype, MapType):
        return ArrayType(type=arg_datatype.value_data_type)
    return ArrayType(type=DataType.STRING)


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
        output_type_function=get_unnest_output_type,
        arg_count=1,
    ),
    FunctionType.DATE_SPINE: FunctionConfig(
        valid_inputs={
            DataType.DATE,
        },
        output_purpose=Purpose.KEY,
        output_type=DataType.DATE,
        arg_count=2,
    ),
    FunctionType.RECURSE_EDGE: FunctionConfig(
        arg_count=2,
    ),
    FunctionType.GROUP: FunctionConfig(
        arg_count=-1,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
    ),
    FunctionType.GRAIN_PIN: FunctionConfig(
        arg_count=-1,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
    ),
    FunctionType.COUNT: FunctionConfig(
        output_purpose=Purpose.METRIC,
        output_type=DataType.INTEGER,
        arg_count=1,
    ),
    FunctionType.COUNT_DISTINCT: FunctionConfig(
        output_purpose=Purpose.METRIC,
        output_type=DataType.INTEGER,
        arg_count=1,
    ),
    FunctionType.GROUPING: FunctionConfig(
        output_purpose=Purpose.METRIC,
        output_type=DataType.INTEGER,
        arg_count=1,
    ),
    FunctionType.GROUPING_ID: FunctionConfig(
        output_purpose=Purpose.METRIC,
        output_type=DataType.INTEGER,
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
        output_type=ArrayType(type=DataType.STRING),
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
        output_type_function=get_index_output_type,
        arg_count=2,
    ),
    FunctionType.MAP_KEYS: FunctionConfig(
        valid_inputs={
            DataType.MAP,
        },
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_map_key_type(args[0]),
        arg_count=1,
    ),
    FunctionType.MAP_VALUES: FunctionConfig(
        valid_inputs={
            DataType.MAP,
        },
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_map_value_type(args[0]),
        arg_count=1,
    ),
    FunctionType.GENERATE_ARRAY: FunctionConfig(
        valid_inputs={
            DataType.INTEGER,
            DataType.INTEGER,
            DataType.INTEGER,
        },
        output_purpose=Purpose.PROPERTY,
        output_type=ArrayType(type=DataType.INTEGER),
        arg_count=3,
    ),
    FunctionType.ARRAY_DISTINCT: FunctionConfig(
        valid_inputs={
            DataType.ARRAY,
        },
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=1,
    ),
    FunctionType.ARRAY_SORT: FunctionConfig(
        valid_inputs=[
            {DataType.ARRAY},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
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
        output_type_function=get_transform_output_type,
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
        output_type_function=get_transform_output_type,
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
        output_type_function=lambda args: get_output_type_at_index(args, 4),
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
        output_type=DataType.STRING,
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
        output_type_function=get_index_output_type,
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
        output_type_function=get_index_output_type,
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
        output_type_function=get_attr_datatype,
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
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=2,
    ),
    FunctionType.PRIOR: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=1,
    ),
    FunctionType.COALESCE: FunctionConfig(
        valid_inputs={*DataType},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.INTEGER,
        arg_count=-1,
        output_type_function=get_coalesce_output_type,
    ),
    FunctionType.GREATEST: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES
        | {DataType.DATE, DataType.DATETIME, DataType.TIMESTAMP, DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.INTEGER,
        arg_count=-1,
        output_type_function=get_coalesce_output_type,
    ),
    FunctionType.LEAST: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES
        | {DataType.DATE, DataType.DATETIME, DataType.TIMESTAMP, DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.INTEGER,
        arg_count=-1,
        output_type_function=get_coalesce_output_type,
    ),
    FunctionType.CURRENT_DATE: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        output_type=DataType.DATE,
        arg_count=0,
    ),
    FunctionType.CURRENT_DATETIME: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        output_type=DataType.DATETIME,
        arg_count=0,
    ),
    FunctionType.CURRENT_TIMESTAMP: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        output_type=DataType.TIMESTAMP,
        arg_count=0,
    ),
    FunctionType.BOOL: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.BOOL,
        arg_count=1,
    ),
    FunctionType.STRPOS: FunctionConfig(
        valid_inputs=[
            {DataType.STRING},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.INTEGER,
        arg_count=2,
    ),
    FunctionType.REPLACE: FunctionConfig(
        valid_inputs=[
            {DataType.STRING},
            {DataType.STRING},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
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
        output_type=DataType.BOOL,
        arg_count=2,
    ),
    FunctionType.TRIM: FunctionConfig(
        valid_inputs=[
            {DataType.STRING},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=2,
    ),
    FunctionType.LTRIM: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=1,
    ),
    FunctionType.RTRIM: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=1,
    ),
    FunctionType.SUBSTRING: FunctionConfig(
        valid_inputs=[{DataType.STRING}, {DataType.INTEGER}, {DataType.INTEGER}],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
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
        output_type=DataType.STRING,
        arg_count=1,
    ),
    FunctionType.LOWER: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=1,
    ),
    FunctionType.REGEXP_CONTAINS: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.BOOL,
        arg_count=2,
    ),
    FunctionType.REGEXP_EXTRACT: FunctionConfig(
        valid_inputs=[{DataType.STRING}, {DataType.STRING}, {DataType.INTEGER}],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=3,
    ),
    FunctionType.REGEXP_REPLACE: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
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
        output_type=DataType.DATE,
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
        # output_type=DataType.DATE,
        output_type_function=get_date_trunc_output,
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
        output_type_function=get_date_part_output,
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
        output_type=DataType.DATE,
        output_type_function=get_date_offset_output,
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
        output_type=DataType.DATE,
        output_type_function=get_date_offset_output,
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
        output_type=DataType.INTEGER,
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
        output_type=DataType.DATETIME,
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
        output_type=DataType.TIMESTAMP,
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
        output_type=TraitDataType(type=DataType.INTEGER, traits=["second"]),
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
        output_type=TraitDataType(type=DataType.INTEGER, traits=["minute"]),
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
        output_type=TraitDataType(type=DataType.INTEGER, traits=["hour"]),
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
        output_type=TraitDataType(type=DataType.INTEGER, traits=["day"]),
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
        output_type=TraitDataType(type=DataType.STRING, traits=["day_name"]),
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
        output_type=TraitDataType(type=DataType.INTEGER, traits=["week"]),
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
        output_type=TraitDataType(type=DataType.INTEGER, traits=["month"]),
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
        output_type=TraitDataType(type=DataType.STRING, traits=["month_name"]),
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
        output_type=DataType.STRING,
        arg_count=2,
    ),
    FunctionType.PARSE_TIME: FunctionConfig(
        valid_inputs=[
            {DataType.STRING},
            {DataType.STRING},
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.DATETIME,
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
        output_type=TraitDataType(type=DataType.INTEGER, traits=["quarter"]),
        arg_count=1,
    ),
    FunctionType.YEAR: FunctionConfig(
        valid_inputs={
            DataType.DATE,
            DataType.TIMESTAMP,
            DataType.DATETIME,
        },
        output_purpose=Purpose.PROPERTY,
        output_type=TraitDataType(type=DataType.INTEGER, traits=["year"]),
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
        output_type=TraitDataType(type=DataType.INTEGER, traits=["day_of_week"]),
        arg_count=1,
    ),
    FunctionType.ADD: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        output_type_function=get_computed_output_type,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.SUBTRACT: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        output_type_function=get_computed_output_type,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.MULTIPLY: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        output_type_function=get_multiply_output_type,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.POWER: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        # engines raise to a power in double precision: `2 ** -1` is 0.5
        output_type=DataType.FLOAT,
        arg_count=2,
    ),
    FunctionType.DIVIDE: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        output_type_function=get_divide_output_type,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.BIT_AND: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=2,
    ),
    FunctionType.BIT_OR: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=2,
    ),
    FunctionType.BIT_XOR: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=2,
    ),
    FunctionType.BIT_SHIFT_LEFT: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=2,
    ),
    FunctionType.BIT_SHIFT_RIGHT: FunctionConfig(
        valid_inputs=[INTEGER_INPUT_TYPES, INTEGER_INPUT_TYPES],
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=2,
    ),
    FunctionType.MOD: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
            {DataType.INTEGER},
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.INTEGER,
        # the remainder has the dividend's fraction: `2.5 % 2` is 0.5
        output_type_function=get_computed_output_type,
        arg_count=2,
    ),
    FunctionType.SQRT: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.FLOAT,
        arg_count=1,
    ),
    FunctionType.LOG: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.FLOAT,
        arg_count=2,
    ),
    FunctionType.RANDOM: FunctionConfig(
        valid_inputs=[],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.FLOAT,
        arg_count=1,
    ),
    FunctionType.ROUND: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
            {DataType.INTEGER},
        ],
        output_purpose=Purpose.PROPERTY,
        output_type_function=lambda args: get_output_type_at_index(args, 0),
        arg_count=2,
    ),
    FunctionType.FLOOR: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.INTEGER,
        arg_count=1,
    ),
    FunctionType.CEIL: FunctionConfig(
        valid_inputs=[
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.INTEGER,
        arg_count=1,
    ),
    FunctionType.CUSTOM: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.SIMPLE_CASE: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        output_type_function=validate_simple_case_output,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CASE: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        output_type_function=validate_case_output,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CAST: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=2,
        output_type_function=get_cast_output_type,
    ),
    FunctionType.CONCAT: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CONCAT_STRICT: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CONCAT_WS: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=InfiniteFunctionArgs,
    ),
    FunctionType.CONSTANT: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        arg_count=1,
    ),
    FunctionType.TYPED_CONSTANT: FunctionConfig(
        output_purpose=Purpose.CONSTANT,
        output_type_function=get_cast_output_type,
        arg_count=2,
    ),
    FunctionType.IS_NULL: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.BOOL,
        arg_count=1,
    ),
    FunctionType.IS_NOT_DISTINCT: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.BOOL,
        arg_count=2,
    ),
    FunctionType.STRUCT: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
        output_type_function=create_struct_output,
    ),
    FunctionType.ARRAY: FunctionConfig(
        output_purpose=Purpose.PROPERTY,
        arg_count=InfiniteFunctionArgs,
        output_type_function=create_array_output,
    ),
    FunctionType.LENGTH: FunctionConfig(
        valid_inputs={DataType.STRING, DataType.ARRAY, DataType.MAP},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.INTEGER,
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
        output_type_function=lambda args: ArrayType(
            type=merge_datatypes([arg_to_datatype(x) for x in args])
        ),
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
        output_type=DataType.BOOL,
        arg_count=1,
    ),
    FunctionType.BOOL_OR: FunctionConfig(
        valid_inputs={DataType.BOOL},
        output_purpose=Purpose.METRIC,
        output_type=DataType.BOOL,
        arg_count=1,
    ),
    FunctionType.AVG: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.METRIC,
        output_type_function=get_avg_output_type,
        arg_count=1,
    ),
    FunctionType.STDDEV: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.METRIC,
        output_type=DataType.FLOAT,
        arg_count=1,
    ),
    FunctionType.VARIANCE: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.METRIC,
        output_type=DataType.FLOAT,
        arg_count=1,
    ),
    FunctionType.UNIX_TO_TIMESTAMP: FunctionConfig(
        valid_inputs={DataType.INTEGER, DataType.BIGINT},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.TIMESTAMP,
        arg_count=1,
    ),
    FunctionType.HASH: FunctionConfig(
        valid_inputs={
            DataType.STRING,
        },
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=2,
    ),
    FunctionType.HEX: FunctionConfig(
        valid_inputs={DataType.STRING},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.STRING,
        arg_count=1,
    ),
    FunctionType.GEO_POINT: FunctionConfig(
        valid_inputs=NUMERIC_INPUT_TYPES,
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.GEOGRAPHY,
        arg_count=2,
    ),
    FunctionType.GEO_FROM_TEXT: FunctionConfig(
        valid_inputs={DataType.STRING, DataType.BYTES},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.GEOGRAPHY,
        arg_count=1,
    ),
    FunctionType.GEO_DISTANCE: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.NUMERIC,
        arg_count=2,
    ),
    FunctionType.GEO_CONTAINS: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.BOOL,
        arg_count=2,
    ),
    FunctionType.GEO_X: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.NUMERIC,
        arg_count=1,
    ),
    FunctionType.GEO_Y: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.NUMERIC,
        arg_count=1,
    ),
    FunctionType.GEO_CENTROID: FunctionConfig(
        valid_inputs={DataType.GEOGRAPHY},
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.GEOGRAPHY,
        arg_count=1,
    ),
    FunctionType.GEO_TRANSFORM: FunctionConfig(
        valid_inputs=[
            {DataType.GEOGRAPHY},
            NUMERIC_INPUT_TYPES,
            NUMERIC_INPUT_TYPES,
        ],
        output_purpose=Purpose.PROPERTY,
        output_type=DataType.GEOGRAPHY,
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

for k in FunctionType.__members__.values():
    if k not in FUNCTION_REGISTRY and k not in EXCLUDED_FUNCTIONS:
        raise InvalidSyntaxException(
            f"Function enum value {k} not in creation registry"
        )

# scalar functions that can return non-null from nullable inputs; a BASIC
# derivation through anything else propagates its arguments' nullability
NULL_SUPPRESSING_FUNCTIONS = {
    FunctionType.COALESCE,
    FunctionType.CASE,
    FunctionType.SIMPLE_CASE,
    # concat()/concat_ws() skip NULL arguments (CONCAT_STRICT `||` propagates)
    FunctionType.CONCAT,
    FunctionType.CONCAT_WS,
}


def propagates_argument_nulls(concept: "BuildConcept") -> bool:
    if concept.derivation != Derivation.BASIC:
        return False
    lineage = concept.lineage
    # a comparison of a NULL is NULL (`height > 2`); only `is [not] null` is not
    if isinstance(lineage, BuildComparison):
        return lineage.operator not in (
            ComparisonOperator.IS,
            ComparisonOperator.IS_NOT,
        )
    if isinstance(lineage, BuildBetween):
        return True
    if not isinstance(lineage, BuildFunction):
        return False
    return lineage.operator not in NULL_SUPPRESSING_FUNCTIONS


# Coarse semantic families for presenting the function surface grouped by
# subject (docs, agent reference). A function belongs to the first family that
# lists it; anything unlisted lands in "other".
FUNCTION_FAMILIES: list[tuple[str, frozenset[FunctionType]]] = [
    ("aggregate", frozenset(FunctionClass.AGGREGATE_FUNCTIONS.value)),
    (
        "string",
        frozenset(
            {
                FunctionType.LOWER,
                FunctionType.UPPER,
                FunctionType.LTRIM,
                FunctionType.RTRIM,
                FunctionType.TRIM,
                FunctionType.HEX,
                FunctionType.CONCAT,
                FunctionType.CONCAT_STRICT,
                FunctionType.CONCAT_WS,
                FunctionType.SPLIT,
                FunctionType.STRPOS,
                FunctionType.CONTAINS,
                FunctionType.LENGTH,
                FunctionType.SUBSTRING,
                FunctionType.REPLACE,
                FunctionType.REGEXP_CONTAINS,
                FunctionType.REGEXP_EXTRACT,
                FunctionType.REGEXP_REPLACE,
                FunctionType.FORMAT_TIME,
                FunctionType.PARSE_TIME,
            }
        ),
    ),
    (
        "date/time",
        frozenset(
            {
                FunctionType.DATE,
                FunctionType.DATETIME,
                FunctionType.TIMESTAMP,
                FunctionType.SECOND,
                FunctionType.MINUTE,
                FunctionType.HOUR,
                FunctionType.DAY,
                FunctionType.DAY_OF_WEEK,
                FunctionType.WEEK,
                FunctionType.MONTH,
                FunctionType.QUARTER,
                FunctionType.YEAR,
                FunctionType.MONTH_NAME,
                FunctionType.DAY_NAME,
                FunctionType.UNIX_TO_TIMESTAMP,
                FunctionType.DATE_PART,
                FunctionType.DATE_TRUNCATE,
                FunctionType.DATE_ADD,
                FunctionType.DATE_SUB,
                FunctionType.DATE_DIFF,
                FunctionType.DATE_SPINE,
                FunctionType.CURRENT_DATE,
                FunctionType.CURRENT_DATETIME,
                FunctionType.CURRENT_TIMESTAMP,
            }
        ),
    ),
    (
        "array/map/struct",
        frozenset(
            {
                FunctionType.UNNEST,
                FunctionType.ARRAY,
                FunctionType.ARRAY_DISTINCT,
                FunctionType.ARRAY_SUM,
                FunctionType.ARRAY_SORT,
                FunctionType.ARRAY_TO_STRING,
                FunctionType.ARRAY_TRANSFORM,
                FunctionType.ARRAY_FILTER,
                FunctionType.ARRAY_REDUCE,
                FunctionType.GENERATE_ARRAY,
                FunctionType.MAP_KEYS,
                FunctionType.MAP_VALUES,
                FunctionType.STRUCT,
            }
        ),
    ),
    (
        "math",
        frozenset(
            {
                FunctionType.ABS,
                FunctionType.SQRT,
                FunctionType.RANDOM,
                FunctionType.FLOOR,
                FunctionType.CEIL,
                FunctionType.ROUND,
                FunctionType.MOD,
                FunctionType.BIT_AND,
                FunctionType.BIT_OR,
                FunctionType.BIT_XOR,
                FunctionType.BIT_SHIFT_LEFT,
                FunctionType.BIT_SHIFT_RIGHT,
                FunctionType.LOG,
                FunctionType.POWER,
                FunctionType.HASH,
            }
        ),
    ),
    (
        "conditional/cast",
        frozenset(
            {
                FunctionType.CASE,
                FunctionType.SIMPLE_CASE,
                FunctionType.COALESCE,
                FunctionType.NULLIF,
                FunctionType.IS_NULL,
                FunctionType.GREATEST,
                FunctionType.LEAST,
                FunctionType.CAST,
            }
        ),
    ),
    (
        "geo",
        frozenset(
            {
                FunctionType.GEO_FROM_TEXT,
                FunctionType.GEO_X,
                FunctionType.GEO_Y,
                FunctionType.GEO_CENTROID,
                FunctionType.GEO_POINT,
                FunctionType.GEO_DISTANCE,
                FunctionType.GEO_CONTAINS,
                FunctionType.GEO_TRANSFORM,
            }
        ),
    ),
]


def function_family(operator: FunctionType) -> str:
    for label, members in FUNCTION_FAMILIES:
        if operator in members:
            return label
    return "other"


class FunctionFactory:
    def __init__(
        self,
        environment: Environment | None = None,
        type_lookup: Callable[[str], CustomType | None] | None = None,
    ):
        # type_lookup lets parse-time callers resolve custom types staged in
        # the current document but not yet committed to environment.data_types.
        self.environment = environment
        self.type_lookup = type_lookup

    def _resolve_type(self, name: str) -> CustomType | None:
        if self.type_lookup is not None:
            return self.type_lookup(name)
        if self.environment is not None:
            return self.environment.data_types.get(name)
        return None

    def _read_text(self, value: Any, target: DataType, meta: "Meta | None"):
        """A string read as a date or an instant, as a cast reads it; a
        literal is folded, and one with no reading is refused."""
        if not isinstance(value, str):
            return self.create_function([value, target], FunctionType.CAST, meta)
        read = text_to_instant(value, target)
        if read is None:
            raise InvalidSyntaxException(f"Cannot cast {value!r} to {target}")
        return self.create_function([read], FunctionType.CONSTANT, meta)

    def create_function(
        self,
        args: list[Any],
        operator: FunctionType,
        meta: "Meta | None" = None,
    ):
        if operator not in FUNCTION_REGISTRY:
            raise ValueError(f"Function {operator} not in registry")
        config = FUNCTION_REGISTRY[operator]
        valid_inputs: VALID_INPUTS_TYPE = config.valid_inputs or set(DataType)
        output_purpose = config.output_purpose
        arg_count = config.arg_count

        if args:
            if not self.environment:
                raise ValueError("Environment required for function creation with args")
            # TODO: remove this dependency
            from trilogy.parsing.common import process_function_args

            full_args = process_function_args(
                args, environment=self.environment, meta=meta
            )
        else:
            full_args = []
        read = _read_function_target(operator, full_args)
        if read is not None:
            return self._read_text(full_args[0], read, meta)
        if (
            operator == FunctionType.COUNT
            and full_args
            and self.environment is not None
            and _is_constant_count_argument(full_args[0], self.environment)
        ):
            raise InvalidSyntaxException(
                "count(<constant>) does not identify rows. Count the row grain "
                "instead, for example `count(grain(key1, key2))`; for a "
                "conditional count use `count(grain(key1, key2) ? condition)`."
            )
        final_output_type = self._derive_output_type(operator, full_args, config)
        if final_output_type is None:
            return Function(
                operator=operator,
                arguments=full_args,  # type: ignore
                output_datatype=DataType.UNKNOWN,
                output_purpose=output_purpose or Purpose.PROPERTY,
                valid_inputs=valid_inputs,
                arg_count=arg_count,
            )

        if not output_purpose:
            if operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
                output_purpose = Purpose.METRIC
            else:
                output_purpose = Purpose.PROPERTY

        func = Function(
            operator=operator,
            arguments=full_args,  # type: ignore
            output_datatype=final_output_type,
            output_purpose=output_purpose,
            valid_inputs=valid_inputs,
            arg_count=arg_count,
        )
        func.validate_arguments()
        return func

    def bare_condition(self, operand: Any) -> BareCondition:
        """`operand` as a condition (see `BareCondition`)."""
        datatype = arg_to_datatype(operand)
        if datatype == DataType.BOOL:
            return BareCondition(
                left=operand, right=True, operator=ComparisonOperator.EQ
            )
        if datatype == DataType.INTEGER:
            return BareCondition(
                left=self.create_function([operand], FunctionType.BOOL),
                right=True,
                operator=ComparisonOperator.EQ,
            )
        return BareCondition(
            left=operand, right=MagicConstants.NULL, operator=ComparisonOperator.IS_NOT
        )

    def _retype_bare_condition(self, node: BareCondition) -> None:
        """Re-spell a bare condition now that its operand is typed. A
        parameter was UNKNOWN at declaration and spelled `is not null`; bound
        to a boolean it is `= true`. The integer spelling wraps the operand in
        `bool()`, which types as BOOL and so is kept."""
        self.retype_expression(node.left)
        spelled = self.bare_condition(node.left)
        node.left, node.right, node.operator = (
            spelled.left,
            spelled.right,
            spelled.operator,
        )

    def retype_expression(self, node: Any) -> None:
        """Re-derive types bottom-up over an expanded `def` body.

        A custom function's body is typed once, at declaration, when every
        parameter is still an unbound reference of UNKNOWN type - so
        `output_type_function` and `valid_inputs` both pass vacuously and the
        body's real types only surface in the warehouse. Expansion substitutes
        arguments structurally without retyping, so this pass runs afterwards,
        over the bound tree, to recover the checks an inline expression gets.

        The walk is generic over every composite expression node, but only
        Function is re-derived: it is the sole node that STORES a type. Every
        other node exposes `output_datatype` as a property delegating to its
        children (`AggregateWrapper` -> its function, `Parenthetical` ->
        `arg_to_datatype(content)`), so substitution already corrected them -
        they just have to be traversed to reach the Functions underneath.

        Mutates in place; the caller owns a freshly expanded copy.
        """
        match node:
            case list() | tuple():
                for item in node:
                    self.retype_expression(item)
            case Function(arguments=arguments):
                self.retype_expression(arguments)
                self._retype_function(node)
            case Parenthetical(content=content) | FunctionCallWrapper(content=content):
                self.retype_expression(content)
            case BareCondition():
                self._retype_bare_condition(node)
            case Comparison(left=left, right=right) | Conditional(
                left=left, right=right
            ):
                self.retype_expression(left)
                self.retype_expression(right)
            case Between(left=left, low=low, high=high):
                self.retype_expression(left)
                self.retype_expression(low)
                self.retype_expression(high)
            case WhereClause(conditional=conditional):
                self.retype_expression(conditional)
            case OrderItem(expr=expr) | CaseElse(expr=expr):
                self.retype_expression(expr)
            case NumberingWindowItem(arguments=arguments, over=over, order_by=order_by):
                self.retype_expression(arguments)
                self.retype_expression(over)
                self.retype_expression(order_by)
            case NavigationWindowItem(content=content, over=over, order_by=order_by):
                self.retype_expression(content)
                self.retype_expression(over)
                self.retype_expression(order_by)
            case CaseSimpleWhen(value_expr=value_expr, expr=expr):
                self.retype_expression(value_expr)
                self.retype_expression(expr)
            case CaseWhen(comparison=comparison, expr=expr):
                self.retype_expression(comparison)
                self.retype_expression(expr)
            case AggregateWrapper(function=function, by=by):
                self.retype_expression(function)
                self.retype_expression(by)
            case FilterItem(content=content, where=where):
                self.retype_expression(content)
                self.retype_expression(where)
            case SubselectItem(content=content, where=where, order_by=order_by):
                self.retype_expression(content)
                self.retype_expression(where)
                self.retype_expression(order_by)

    def _retype_function(self, node: Function) -> None:
        """Recompute one Function's output type against its now-bound arguments.

        An operator missing from the registry, or a type left underivable by an
        UndefinedConcept, keeps whatever declaration time produced - this pass
        adds checks, it never invents a stricter failure than an inline
        expression would hit.
        """
        config = FUNCTION_REGISTRY.get(node.operator)
        if config is None:
            return
        derived = self._derive_output_type(node.operator, list(node.arguments), config)
        if derived is not None:
            node.output_datatype = derived
        node.validate_arguments()

    def _derive_output_type(
        self, operator: FunctionType, args: list[Any], config: FunctionConfig
    ) -> CONCRETE_TYPES | None:
        """Compute a function's output type from already-processed arguments.

        Returns None when an UndefinedConcept argument is what made the type
        underivable - the caller emits an UNKNOWN-typed Function so select
        finalization reports the clean UndefinedConceptException (with
        suggestions) rather than a confusing type error masking it (e.g.
        coalesce's same-type check on {STRING, UNKNOWN}). Functions whose
        output type is independent of that arg (e.g. CAST to an explicit
        target) compute fine and keep their real type.
        """
        final: CONCRETE_TYPES
        try:
            if config.output_type_function:
                final = config.output_type_function(args)
            elif config.output_type:
                final = config.output_type
            else:
                final = merge_datatypes([arg_to_datatype(x) for x in args])
        except Exception:
            if not any(isinstance(x, UndefinedConcept) for x in args):
                raise
            return None
        final = refine_output_type(operator, final, self._resolve_type)
        if operator in (FunctionType.CASE, FunctionType.SIMPLE_CASE):
            self._coerce_case_constant_branches(args, final)
        return final

    def _coerce_case_constant_branches(
        self, branches: list[Any], target: CONCRETE_TYPES
    ) -> None:
        """Wrap literal-constant branch results that were widened to ``target``
        in an explicit CAST, so generated SQL forces the engine type rather
        than relying on implicit coercion of the bare literal."""
        if target.data_type == DataType.UNKNOWN:
            return
        for branch in branches:
            if not isinstance(branch, (CaseWhen, CaseElse, CaseSimpleWhen)):
                continue
            if not _is_literal_constant(branch.expr):
                continue
            current = arg_to_datatype(branch.expr)
            if current == DataType.NULL or current.data_type == target.data_type:
                continue
            cast = self.create_function([branch.expr, target], FunctionType.CAST)
            cast.implicit = True
            branch.expr = cast


def _read_function_target(operator: FunctionType, args: list[Any]) -> DataType | None:
    """`date(s)`, `datetime(s)` and `timestamp(s)` of a string are its cast."""
    target = READ_FUNCTION_TARGETS.get(operator.value)
    if target is None or len(args) != 1:
        return None
    return target if base_type(arg_to_datatype(args[0])) == DataType.STRING else None


def create_function_derived_concept(
    name: str,
    namespace: str,
    operator: FunctionType,
    arguments: list[Concept],
    environment: Environment,
    output_type: CONCRETE_TYPES | None = None,
    output_purpose: Purpose | None = None,
) -> Concept:
    purpose = (
        function_args_to_output_purpose(arguments, environment=environment)
        if output_purpose is None
        else output_purpose
    )
    output_type = arg_to_datatype(arguments[0]) if output_type is None else output_type
    return Concept(
        name=name,
        namespace=namespace,
        datatype=output_type,
        purpose=purpose,
        lineage=Function(
            operator=operator,
            arguments=[x.reference for x in arguments],
            output_datatype=output_type,
            output_purpose=purpose,
            arg_count=len(arguments),
        ),
    )


def argument_to_purpose(arg) -> Purpose:
    match arg:
        case UndefinedConcept():
            return Purpose.UNKNOWN

        case Function(output_purpose=purpose):
            return purpose

        case AggregateWrapper(function=f, by=by):
            # Guard logic for AggregateWrapper
            if by and f.output_purpose == Purpose.METRIC:
                return Purpose.PROPERTY
            return f.output_purpose

        case Parenthetical(content=content):
            return argument_to_purpose(content)

        case (
            NumberingWindowItem()
            | NavigationWindowItem()
            | Conditional()
            | Comparison()
            | Between()
            | FilterItem()
            | RowsetItem()
        ):
            return Purpose.PROPERTY

        case Concept(purpose=base, lineage=lineage):
            # Guard logic for Concept
            if (
                isinstance(lineage, AggregateWrapper)
                and lineage.by
                and base == Purpose.METRIC
            ):
                return Purpose.PROPERTY
            return base

        # Grouping all constant-like types
        case (
            int()
            | float()
            | str()
            | bool()
            | list()
            | NumericType()
            | DataType()
            | DatePart()
            | MagicConstants()
        ):
            return Purpose.CONSTANT

        case _:
            raise ValueError(f"Cannot parse arg purpose for {arg} of type {type(arg)}")


def _is_constant_count_argument(arg: Any, environment: Environment) -> bool:
    """Return whether COUNT's argument names no row identity."""
    if isinstance(arg, FilterItem):
        return _is_constant_count_argument(arg.content, environment)
    if isinstance(arg, Parenthetical):
        return _is_constant_count_argument(arg.content, environment)
    # a CASE branch counts its value; the condition picks rows, it is no row
    if isinstance(arg, (CaseWhen, CaseElse)):
        return _is_constant_count_argument(arg.expr, environment)
    if isinstance(arg, Function):
        if arg.operator == FunctionType.UNNEST:
            return False
        return bool(arg.arguments) and all(
            _is_constant_count_argument(child, environment) for child in arg.arguments
        )
    if isinstance(arg, ConceptRef):
        concept = environment.concepts.get(arg.address)
        return concept is not None and concept.purpose == Purpose.CONSTANT
    if isinstance(arg, Concept):
        return arg.purpose == Purpose.CONSTANT
    return argument_to_purpose(arg) == Purpose.CONSTANT


def function_args_to_output_purpose(args, environment: Environment) -> Purpose:
    has_metric = False
    has_non_constant = False
    has_non_single_row_constant = False
    if not args:
        return Purpose.CONSTANT
    for arg in args:
        if isinstance(arg, ConceptRef):
            arg = environment.concepts[arg.address]
        purpose = argument_to_purpose(arg)
        if purpose == Purpose.METRIC:
            has_metric = True
        if purpose != Purpose.CONSTANT:
            has_non_constant = True
        if isinstance(arg, Concept) and arg.granularity != Granularity.SINGLE_ROW:
            has_non_single_row_constant = True
    if args and not has_non_constant and not has_non_single_row_constant:
        return Purpose.CONSTANT
    if has_metric:
        return Purpose.METRIC
    return Purpose.PROPERTY


def try_create_auto_derived(
    parent: Concept, suffix: str, environment: Environment
) -> Concept | None:
    """Try to create a derived concept from a parent and suffix.

    If the suffix matches a single-arg function valid for the parent's
    datatype, returns the derived Concept. Otherwise returns None."""
    from trilogy.core.models.author.concept import Grain

    try:
        ftype = FunctionType(suffix)
    except ValueError:
        return None

    config = FUNCTION_REGISTRY.get(ftype)
    if not config or config.arg_count != 1:
        return None

    parent_dt = parent.output_datatype
    valid = config.valid_inputs
    if isinstance(valid, list):
        if valid and parent_dt not in valid[0]:
            return None
    elif isinstance(valid, set) and parent_dt not in valid:
        return None

    func = FunctionFactory(environment).create_function(args=[parent], operator=ftype)

    if ftype in FunctionClass.AGGREGATE_FUNCTIONS.value:
        return Concept(
            name=f"{parent.name}.{suffix}",
            datatype=func.output_datatype,
            purpose=Purpose.METRIC,
            lineage=func,
            grain=Grain(),
            namespace=parent.namespace,
            keys=set(),
        )

    purpose = (
        Purpose.CONSTANT
        if parent.purpose == Purpose.CONSTANT
        else (func.output_purpose or Purpose.PROPERTY)
    )
    return Concept(
        name=f"{parent.name}.{suffix}",
        datatype=func.output_datatype,
        purpose=purpose,
        lineage=func,
        grain=parent.grain,
        namespace=parent.namespace,
        keys={parent.address},
    )


def auto_derived_in(
    concepts: EnvironmentConceptDict, parent: Concept, suffix: str
) -> Concept | None:
    """`try_create_auto_derived` for a concept dictionary read on its own:
    the function is created against an environment of just those concepts."""
    return try_create_auto_derived(
        parent, suffix, environment=Environment(concepts=concepts)
    )
