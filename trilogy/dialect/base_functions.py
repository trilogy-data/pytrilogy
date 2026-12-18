"""The function renderers every dialect shares: `FUNCTION_MAP`, its
grain-matching twin, the window maps, and the guards dialects reuse."""

import math
from collections.abc import Callable
from typing import Any

from trilogy.core.enums import FunctionType, WindowType
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.functions import get_basic_type
from trilogy.core.models.core import CONCRETE_TYPES, ArrayType, DataType, base_type
from trilogy.dialect.common import render_window_substring


def _window_over_clause(window: str, sort: str) -> str:
    if window and sort:
        return f"over (partition by {window} order by {sort} )"
    if window:
        return f"over (partition by {window})"
    if sort:
        return f"over (order by {sort} )"
    return "over ()"


def numbering_window_factory(name: str) -> Callable[[str, str], str]:
    def render(window: str, sort: str) -> str:
        return f"{name}() {_window_over_clause(window, sort)}"

    return render


def navigation_window_factory(name: str) -> Callable[[str, str, str, int | None], str]:
    def render(concept: str, window: str, sort: str, offset: int | None = None) -> str:
        if offset is not None:
            base = f"{name}({concept}, {offset})"
        else:
            base = f"{name}({concept})"
        return f"{base} {_window_over_clause(window, sort)}"

    return render


NUMBERING_WINDOW_FUNCTION_MAP: dict[WindowType, Callable[[str, str], str]] = {
    WindowType.RANK: numbering_window_factory("rank"),
    WindowType.DENSE_RANK: numbering_window_factory("dense_rank"),
    WindowType.ROW_NUMBER: numbering_window_factory("row_number"),
}


NAVIGATION_WINDOW_FUNCTION_MAP: dict[
    WindowType, Callable[[str, str, str, int | None], str]
] = {
    WindowType.LAG: navigation_window_factory("lag"),
    WindowType.LEAD: navigation_window_factory("lead"),
    WindowType.SUM: navigation_window_factory("sum"),
    WindowType.COUNT: navigation_window_factory("count"),
    WindowType.AVG: navigation_window_factory("avg"),
    WindowType.MAX: navigation_window_factory("max"),
    WindowType.MIN: navigation_window_factory("min"),
}


def render_case(args):
    return "CASE\n\t" + "\n\t".join(args) + "\n\tEND"


def render_simple_case(args):
    output_args = []
    for arg in args[1:]:
        if arg.strip().startswith("ELSE"):
            output_args.append(arg)
        else:
            output_args.append(f"WHEN {args[0]} = {arg}")
    return "CASE\n\t" + "\n\t".join(output_args) + "\n\tEND"


def struct_arg(args):
    return [f"{x[1]}: {x[0]}" for x in zip(args[::2], args[1::2])]


def is_array_arg(types: list[Any], idx: int = 0) -> bool:
    """Whether the rendered function's argument at `idx` is an array."""
    return len(types) > idx and get_basic_type(types[idx]) == DataType.ARRAY


def array_element_type(types: list[Any], idx: int = 0) -> CONCRETE_TYPES | None:
    """Element type of an array argument; None when it isn't a plain array.

    Callers treat None as "unknown element type" and coerce, which stays
    correct for a type this can't see into."""
    target = types[idx] if len(types) > idx else None
    return target.value_data_type if isinstance(target, ArrayType) else None


def hash_from_args(val, hash_type):
    hash_type = hash_type[1:-1]
    if hash_type.lower() == "md5":
        return f"md5({val})"
    elif hash_type.lower() == "sha1":
        return f"sha1({val})"
    elif hash_type.lower() == "sha256":
        return f"sha256({val})"
    elif hash_type.lower() == "sha512":
        return f"sha512({val})"
    else:
        raise ValueError(f"Unsupported hash type: {hash_type}")


def render_prior(args: list[str], types: list[Any]) -> str:
    raise InvalidSyntaxException(
        "prior() is only valid inside a datasource `assert` clause, where it"
        " is evaluated against the asset being replaced; it has no SQL form."
    )


def _is_nonzero_literal(arg: str) -> bool:
    try:
        value = float(arg.strip().strip("()").strip())
    except ValueError:
        return False
    return value != 0 and math.isfinite(value)


def _literal_number(arg: str) -> float | None:
    try:
        value = float(arg.strip().strip("()").strip())
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def in_domain(arg: str, strict: bool) -> str:
    """`arg` where `sqrt` (`strict=False`) or `log` (`strict=True`) is
    defined, else NULL: DuckDB and ClickHouse answer nan or -inf outside it,
    Postgres and BigQuery raise, SQLite is NULL (formal/Trilogy/Casts.lean,
    `domain_guard_exact`)."""
    value = _literal_number(arg)
    if value is not None and (value > 0 or (value == 0 and not strict)):
        return arg
    op = ">" if strict else ">="
    return f"CASE WHEN {arg} {op} 0 THEN {arg} END"


def render_sqrt(args: list[str], types: list | None = None) -> str:
    return f"sqrt({in_domain(args[0], strict=False)})"


def guard_divisor(arg: str) -> str:
    """A zero divisor makes `/` and `%` NULL on every dialect, as SQLite and
    BigQuery's `safe_divide` answer; DuckDB and ClickHouse give inf or nan or
    raise, Postgres raises (formal/Trilogy/NullReject.lean, `guarded_div`)."""
    return arg if _is_nonzero_literal(arg) else f"nullif({arg}, 0)"


def render_divide(args: list[str], types: list | None = None) -> str:
    return " / ".join([args[0], *(guard_divisor(a) for a in args[1:])])


def render_mod(args: list[str], types: list | None = None) -> str:
    return f"{args[0]} % {guard_divisor(args[1])}"


def render_true_divide(float_type: str, args: list[str], types: list) -> str:
    """`/` on an engine that truncates an integer quotient: Trilogy's `/` is
    true division, so the dividend is cast to a float first."""
    if types and all(t.data_type in (DataType.INTEGER, DataType.BIGINT) for t in types):
        return render_divide([f"cast({args[0]} as {float_type})", *args[1:]])
    return render_divide(args)


def render_log(args: list[str], types: list) -> str:
    """`log(x, b)` is the log of `x` to base `b`. A two-argument `log` takes
    the base first on SQLite, Postgres, Snowflake and MySQL and second
    elsewhere, so only the change of base is portable."""
    if args[1] in ("10", "10.0"):
        return f"log10({in_domain(args[0], strict=True)})"
    return render_ln_log("ln", args)


def render_ln_log(ln: str, args: list[str]) -> str:
    """The change of base, NULL outside the log's domain and for base 1."""
    x, base = (in_domain(a, strict=True) for a in args)
    return f"({ln}({x}) / nullif({ln}({base}), 0))"


def render_present_extreme(name: str) -> Callable[..., str]:
    """`greatest`/`least` of the present arguments, as DuckDB and Postgres
    compute them, on an engine whose own is NULL when any argument is: each
    argument falls back to the others, so the result is NULL only when every
    argument is."""

    def render(args: list[str], types: list) -> str:
        if len(args) == 1:
            return args[0]
        fallbacks = [
            f"coalesce({', '.join([a, *args[:i], *args[i + 1 :]])})"
            for i, a in enumerate(args)
        ]
        return f"{name}({', '.join(fallbacks)})"

    return render


CALENDAR_PARTS = frozenset({"day", "week", "month", "quarter", "year"})


def offset_keeps_date(args: list[str], types: list) -> bool:
    """A whole-day offset of a DATE is a DATE (`date_add`'s declared type)."""
    return (
        bool(types)
        and base_type(types[0]) == DataType.DATE
        and args[1].lower() in CALENDAR_PARTS
    )


def render_unsupported(name: str) -> Callable[..., str]:
    def render(args: list[str], types: list) -> str:
        raise NotImplementedError(f"`{name}` is not supported by this dialect")

    return render


FUNCTION_MAP = {
    # bitwise
    FunctionType.BIT_AND: lambda x, types: f"({x[0]} & {x[1]})",
    FunctionType.BIT_OR: lambda x, types: f"({x[0]} | {x[1]})",
    FunctionType.BIT_XOR: lambda x, types: f"({x[0]} ^ {x[1]})",
    FunctionType.BIT_SHIFT_LEFT: lambda x, types: f"({x[0]} << {x[1]})",
    FunctionType.BIT_SHIFT_RIGHT: lambda x, types: f"({x[0]} >> {x[1]})",
    # A generic form, as for array_transform and array_filter; each dialect
    # renders its own fold, and those with none refuse it in their own map.
    FunctionType.ARRAY_REDUCE: lambda x, types: (
        f"array_reduce({x[0]}, ({x[1]}, {x[2]}) -> {x[3]}, {x[4]})"
    ),
    # generic types
    FunctionType.ALIAS: lambda x, types: f"{x[0]}",
    FunctionType.PRIOR: render_prior,
    FunctionType.GROUP: lambda x, types: f"{x[0]}",
    FunctionType.GRAIN_PIN: lambda x, types: f"({x[0]})",
    FunctionType.CONSTANT: lambda x, types: f"{x[0]}",
    FunctionType.TYPED_CONSTANT: lambda x, types: f"{x[0]}",
    FunctionType.COALESCE: lambda x, types: f"coalesce({','.join(x)})",
    FunctionType.GREATEST: lambda x, types: f"greatest({','.join(x)})",
    FunctionType.LEAST: lambda x, types: f"least({','.join(x)})",
    FunctionType.NULLIF: lambda x, types: f"nullif({x[0]},{x[1]})",
    FunctionType.CAST: lambda x, types: f"cast({x[0]} as {x[1]})",
    FunctionType.CASE: lambda x, types: render_case(x),
    FunctionType.SIMPLE_CASE: lambda x, types: render_simple_case(x),
    FunctionType.SPLIT: lambda x, types: f"split({x[0]}, {x[1]})",
    FunctionType.IS_NULL: lambda x, types: f"{x[0]} is null",
    # parenthesized to match MySQL's `<=>` form: bare, an enclosing comparison
    # binds tighter than `is not distinct from` and silently reassociates
    # (`x is not distinct from True = False` parses the `True = False`).
    FunctionType.IS_NOT_DISTINCT: lambda x, types: f"({x[0]} is not distinct from {x[1]})",
    FunctionType.BOOL: lambda x, types: f"CASE WHEN {x[0]} THEN TRUE ELSE FALSE END",
    FunctionType.PARENTHETICAL: lambda x, types: f"({x[0]})",
    # Complex
    FunctionType.INDEX_ACCESS: lambda x, types: f"{x[0]}[{x[1]}]",
    FunctionType.MAP_ACCESS: lambda x, types: f"{x[0]}[{x[1]}]",
    FunctionType.UNNEST: lambda x, types: f"unnest({x[0]})",
    FunctionType.DATE_SPINE: lambda x, types: f"""unnest(
        generate_series(
            {x[0]},
            {x[1]},
            INTERVAL '1 day'
        )
    )""",
    FunctionType.RECURSE_EDGE: lambda x, types: f"CASE WHEN {x[1]} IS NULL THEN {x[0]} ELSE {x[1]} END",
    FunctionType.ATTR_ACCESS: lambda x, types: f"""{x[0]}.{x[1].replace("'", "")}""",
    FunctionType.STRUCT: lambda x, types: f"{{{', '.join(struct_arg(x))}}}",
    FunctionType.ARRAY: lambda x, types: f"[{', '.join(x)}]",
    FunctionType.ROW_TUPLE: lambda x, types: f"({', '.join(x)})",
    FunctionType.DATE_LITERAL: lambda x, types: f"date '{x}'",
    FunctionType.DATETIME_LITERAL: lambda x, types: (
        f"timestamptz '{x}'" if x.tzinfo else f"datetime '{x}'"
    ),
    # MAP
    FunctionType.MAP_KEYS: lambda x, types: f"map_keys({x[0]})",
    FunctionType.MAP_VALUES: lambda x, types: f"map_values({x[0]})",
    # ARRAY
    FunctionType.GENERATE_ARRAY: lambda x, types: f"generate_series({x[0]}, {x[1]}, {x[2]})",
    FunctionType.ARRAY_SUM: lambda x, types: f"array_sum({x[0]})",
    FunctionType.ARRAY_DISTINCT: lambda x, types: f"array_distinct({x[0]})",
    FunctionType.ARRAY_SORT: lambda x, types: f"array_sort({x[0]})",
    FunctionType.ARRAY_TRANSFORM: lambda args, types: (
        f"array_transform({args[0]}, {args[1]} -> {args[2]})"
    ),
    FunctionType.ARRAY_TO_STRING: lambda args, types: (
        f"array_to_string({args[0]}, {args[1]})"
    ),
    FunctionType.ARRAY_FILTER: lambda args, types: (
        f"array_filter({args[0]}, {args[1]} -> {args[2]})"
    ),
    # math
    FunctionType.ADD: lambda x, types: " + ".join(x),
    FunctionType.ABS: lambda x, types: f"abs({x[0]})",
    FunctionType.SUBTRACT: lambda x, types: " - ".join(x),
    FunctionType.DIVIDE: render_divide,
    FunctionType.MULTIPLY: lambda x, types: " * ".join(x),
    FunctionType.ROUND: lambda x, types: f"round({x[0]},{x[1]})",
    FunctionType.FLOOR: lambda x, types: f"floor({x[0]})",
    FunctionType.CEIL: lambda x, types: f"ceil({x[0]})",
    FunctionType.MOD: render_mod,
    # `**` is DuckDB's alone; SQLite, Postgres and SQL Server reject it
    FunctionType.POWER: lambda x, types: f"power({x[0]}, {x[1]})",
    FunctionType.SQRT: render_sqrt,
    FunctionType.RANDOM: lambda x, types: "random()",
    FunctionType.LOG: render_log,
    # aggregate types
    FunctionType.COUNT_DISTINCT: lambda x, types: f"count(distinct {x[0]})",
    FunctionType.COUNT: lambda x, types: f"count({x[0]})",
    FunctionType.ROW_COUNT: lambda x, types: "count(*)",
    FunctionType.GROUPING: lambda x, types: f"grouping({','.join(x)})",
    FunctionType.GROUPING_ID: lambda x, types: f"grouping_id({','.join(x)})",
    FunctionType.SUM: lambda x, types: f"sum({x[0]})",
    # `array_agg` collects present values: a NULL element is dropped on every
    # dialect, and a group of only NULLs is NULL like an empty group.
    FunctionType.ARRAY_AGG: lambda x, types: (
        f"array_agg({x[0]}) FILTER (WHERE {x[0]} IS NOT NULL)"
    ),
    FunctionType.LENGTH: lambda x, types: f"length({x[0]})",
    FunctionType.AVG: lambda x, types: f"avg({x[0]})",
    FunctionType.STDDEV: lambda x, types: f"stddev_samp({x[0]})",
    FunctionType.VARIANCE: lambda x, types: f"var_samp({x[0]})",
    FunctionType.MAX: lambda x, types: f"max({x[0]})",
    FunctionType.MIN: lambda x, types: f"min({x[0]})",
    FunctionType.ANY: lambda x, types: f"any_value({x[0]})",
    FunctionType.BOOL_OR: lambda x, types: f"bool_or({x[0]})",
    FunctionType.BOOL_AND: lambda x, types: f"bool_and({x[0]})",
    # string types
    FunctionType.UPPER: lambda x, types: f"UPPER({x[0]}) ",
    FunctionType.LOWER: lambda x, types: f"LOWER({x[0]}) ",
    FunctionType.SUBSTRING: lambda x, types: render_window_substring(
        "SUBSTRING", "length({})", x
    ),
    FunctionType.STRPOS: lambda x, types: f"STRPOS({x[0]},{x[1]})",
    # a substring test ignores case on every dialect; array membership is exact
    FunctionType.CONTAINS: lambda x, types: (
        f"CONTAINS({x[0]},{x[1]})"
        if is_array_arg(types)
        else f"(strpos(lower({x[0]}), lower({x[1]})) > 0)"
    ),
    FunctionType.REGEXP_CONTAINS: lambda x, types: f"REGEXP_CONTAINS({x[0]},{x[1]})",
    FunctionType.REGEXP_EXTRACT: lambda x, types: f"REGEXP_EXTRACT({x[0]},{x[1]})",
    FunctionType.REGEXP_REPLACE: lambda x, types: f"REGEXP_REPLACE({x[0]},{x[1]}, {x[2]})",
    FunctionType.TRIM: lambda x, types: f"TRIM({x[0]})",
    FunctionType.LTRIM: lambda x, types: f"LTRIM({x[0]})",
    FunctionType.RTRIM: lambda x, types: f"RTRIM({x[0]})",
    FunctionType.REPLACE: lambda x, types: f"REPLACE({x[0]},{x[1]},{x[2]})",
    FunctionType.HASH: lambda x, types: hash_from_args(x[0], x[1]),
    FunctionType.HEX: lambda x, types: f"HEX({x[0]})",
    # date types
    FunctionType.DATE_TRUNCATE: lambda x, types: f"date_trunc({x[0]},{x[1]})",
    FunctionType.DATE_PART: lambda x, types: f"date_part({x[0]},{x[1]})",
    FunctionType.DATE_ADD: lambda x, types: f"date_add({x[0]},{x[1]}, {x[2]})",
    FunctionType.DATE_SUB: lambda x, types: f"date_sub({x[0]},{x[1]}, {x[2]})",
    FunctionType.DATE_DIFF: lambda x, types: f"date_diff({x[0]},{x[1]}, {x[2]})",
    FunctionType.DATE: lambda x, types: f"date({x[0]})",
    FunctionType.DATETIME: lambda x, types: f"datetime({x[0]})",
    FunctionType.TIMESTAMP: lambda x, types: f"timestamp({x[0]})",
    FunctionType.SECOND: lambda x, types: f"second({x[0]})",
    FunctionType.MINUTE: lambda x, types: f"minute({x[0]})",
    FunctionType.HOUR: lambda x, types: f"hour({x[0]})",
    FunctionType.DAY: lambda x, types: f"day({x[0]})",
    FunctionType.DAY_NAME: lambda x, types: f"dayname({x[0]})",
    FunctionType.DAY_OF_WEEK: lambda x, types: f"day_of_week({x[0]})",
    FunctionType.WEEK: lambda x, types: f"week({x[0]})",
    FunctionType.MONTH: lambda x, types: f"month({x[0]})",
    FunctionType.MONTH_NAME: lambda x, types: f"monthname({x[0]})",
    FunctionType.FORMAT_TIME: lambda x, types: f"strftime({x[0]}, {x[1]})",
    FunctionType.PARSE_TIME: lambda x, types: f"strptime({x[0]}, {x[1]})",
    FunctionType.QUARTER: lambda x, types: f"quarter({x[0]})",
    FunctionType.YEAR: lambda x, types: f"year({x[0]})",
    FunctionType.GEO_FROM_TEXT: lambda x, types: f"ST_GeomFromText({x[0]})",
    FunctionType.GEO_POINT: lambda x, types: f"ST_Point({x[0]},{x[1]})",
    FunctionType.GEO_DISTANCE: lambda x, types: f"ST_Distance({x[0]},{x[1]})",
    FunctionType.GEO_CONTAINS: lambda x, types: f"ST_Contains({x[0]},{x[1]})",
    FunctionType.GEO_X: lambda x, types: f"ST_X({x[0]})",
    FunctionType.GEO_Y: lambda x, types: f"ST_Y({x[0]})",
    FunctionType.GEO_CENTROID: lambda x, types: f"ST_Centroid({x[0]})",
    FunctionType.GEO_TRANSFORM: lambda x, types: f"ST_Transform({x[0]}, {x[1]}, {x[2]})",
    # string types
    # concat()/concat_ws() skip NULL arguments; CONCAT_STRICT (`||`) propagates
    FunctionType.CONCAT: lambda x, types: f"concat({','.join(x)})",
    FunctionType.CONCAT_STRICT: lambda x, types: f"({' || '.join(x)})",
    FunctionType.CONCAT_WS: lambda x, types: f"concat_ws({', '.join(x)})",
    # constant types
    FunctionType.CURRENT_DATE: lambda x, types: "current_date()",
    FunctionType.CURRENT_DATETIME: lambda x, types: "current_datetime()",
    FunctionType.CURRENT_TIMESTAMP: lambda x, types: "current_timestamp()",
}


# How each aggregate collapses over a single-row group (the node is already at
# the aggregate's grain, so no GROUP BY is emitted). Every aggregate in
# FunctionClass.AGGREGATE_FUNCTIONS MUST have an entry here; otherwise it falls
# through to its real FUNCTION_MAP rendering and emits an invalid ungrouped
# aggregate. `sum/avg/max/min/any/bool_*` reduce to the value itself; `count`
# to a 0/1 presence flag; sample `stddev/variance` of one value are NULL;
# `array_agg` is a singleton array, NULL for a NULL value (it collects present
# values only); `grouping`/`grouping_id` off a rollup are 0.
# The formulas are portable SQL, so dialects share this map (layered after their
# own FUNCTION_MAP so it is never shadowed by a dialect aggregate override).
AGGREGATE_GRAIN_MATCH_MAP = {
    FunctionType.COUNT_DISTINCT: lambda args, types: f"CASE WHEN {args[0]} IS NOT NULL THEN 1 ELSE 0 END",
    FunctionType.COUNT: lambda args, types: f"CASE WHEN {args[0]} IS NOT NULL THEN 1 ELSE 0 END",
    FunctionType.ROW_COUNT: lambda args, types: "1",
    FunctionType.SUM: lambda args, types: f"{args[0]}",
    FunctionType.AVG: lambda args, types: f"{args[0]}",
    FunctionType.MAX: lambda args, types: f"{args[0]}",
    FunctionType.MIN: lambda args, types: f"{args[0]}",
    FunctionType.ANY: lambda args, types: f"{args[0]}",
    FunctionType.STDDEV: lambda args, types: "NULL",
    FunctionType.VARIANCE: lambda args, types: "NULL",
    FunctionType.ARRAY_AGG: lambda args, types: (
        f"CASE WHEN {args[0]} IS NOT NULL THEN [{args[0]}] ELSE NULL END"
    ),
    FunctionType.BOOL_OR: lambda args, types: f"{args[0]}",
    FunctionType.BOOL_AND: lambda args, types: f"{args[0]}",
    FunctionType.GROUPING: lambda args, types: "0",
    FunctionType.GROUPING_ID: lambda args, types: "0",
}


FUNCTION_GRAIN_MATCH_MAP = {
    **FUNCTION_MAP,
    **AGGREGATE_GRAIN_MATCH_MAP,
}
