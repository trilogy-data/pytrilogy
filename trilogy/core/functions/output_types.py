"""The type a function returns, read off its arguments."""

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import DatePart
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    ArrayType,
    DataType,
    MapType,
    NumericType,
    StructType,
    TraitDataType,
    arg_to_datatype,
    is_compatible_datatype,
    literal_element_datatype,
    merge_computed_types,
    merge_datatypes,
)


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
