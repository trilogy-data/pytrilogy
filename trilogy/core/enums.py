from enum import Enum
from typing import Literal

InfiniteFunctionArgs = -1


class DatasourceState(Enum):
    PUBLISHED = "published"
    UNPUBLISHED = "unpublished"
    UNPOPULATED = "unpopulated"


class CreateMode(Enum):
    CREATE = "create"
    CREATE_IF_NOT_EXISTS = "create_if_not_exists"
    CREATE_OR_REPLACE = "create_or_replace"


class UnnestMode(Enum):
    DIRECT = "direct"
    CROSS_APPLY = "cross_apply"
    CROSS_JOIN_UNNEST = "cross_join_unnest"
    PRESTO = "presto"
    SNOWFLAKE = "snowflake"


class GroupMode(Enum):
    AUTO = "auto"
    BY_INDEX = "by_index"


class AggregateGroupingMode(Enum):
    STANDARD = "standard"
    ROLLUP = "rollup"
    CUBE = "cube"
    GROUPING_SETS = "grouping_sets"

    @property
    def nulls_grouping_keys(self) -> bool:
        """Whether a group written in this mode NULLs its own grouping keys on
        some of the rows it emits. ROLLUP/CUBE/GROUPING SETS add subtotal and
        grand-total rows whose rolled-up key columns are NULL; every consumer
        above such a group must treat those keys as unusable, because a WHERE,
        a join axis, or a re-aggregation keyed on them silently drops the
        subtotals."""
        return self is not AggregateGroupingMode.STANDARD


class ConceptSource(Enum):
    MANUAL = "manual"
    CTE = "cte"
    SELECT = "select"
    PERSIST_STATEMENT = "persist_statement"
    AUTO_DERIVED = "auto_derived"


class Purpose(Enum):
    CONSTANT = "const"
    KEY = "key"
    PROPERTY = "property"
    UNIQUE_PROPERTY = "unique_property"
    METRIC = "metric"
    ROWSET = "rowset"
    AUTO = "auto"
    PARAMETER = "parameter"
    UNKNOWN = "unknown"

    @classmethod
    def _missing_(cls, value):
        if value.lower() == "constant":
            return Purpose.CONSTANT
        if value.lower() == "param":
            return Purpose.PARAMETER
        return super()._missing_(value)


class Derivation(Enum):
    BASIC = "basic"
    GROUP_TO = "group_to"
    WINDOW = "window"
    AGGREGATE = "aggregate"
    FILTER = "filter"
    CONSTANT = "constant"
    UNNEST = "unnest"
    UNION = "union"
    ROOT = "root"
    ROWSET = "rowset"
    MULTISELECT = "multiselect"
    TVF_UNION = "tvf_union"
    RECURSIVE = "recursive"
    SUBSELECT = "subselect"


class SetOperator(Enum):
    """Row combinator of a relational TVF (`union(...)`/`except(...)`/
    `intersect(...)`). Values are the SQL keywords (dialects may respell via
    SET_OPERATOR_MAP). UNION_ALL is a bag stack; EXCEPT/INTERSECT are set
    operators — output rows are deduplicated and NULLs compare equal, and for
    EXCEPT the arm order is semantic (left-fold: a except b except c)."""

    UNION_ALL = "UNION ALL"
    EXCEPT = "EXCEPT"
    INTERSECT = "INTERSECT"


class Granularity(Enum):
    SINGLE_ROW = "single_row"
    MULTI_ROW = "multi_row"


class PersistMode(Enum):
    OVERWRITE = "overwrite"
    APPEND = "append"


class PublishAction(Enum):
    PUBLISH = "publish"
    UNPUBLISH = "unpublish"


class AddressType(Enum):
    TABLE = "table"
    QUERY = "query"
    PYTHON_SCRIPT = "python_script"
    # A compiled program honoring the same contract (e.g. a trilogy-io binary).
    EXECUTABLE = "executable"
    CSV = "csv"
    TSV = "tsv"
    PARQUET = "parquet"
    SQL = "sql"

    @property
    def is_program(self) -> bool:
        """Run to produce an Arrow stream, rather than read."""
        return self in (AddressType.PYTHON_SCRIPT, AddressType.EXECUTABLE)


class Modifier(Enum):
    PARTIAL = "Partial"
    OPTIONAL = "Optional"
    HIDDEN = "Hidden"
    NULLABLE = "Nullable"

    @classmethod
    def _missing_(cls, value):
        strval = str(value)
        if strval == "~":
            return Modifier.PARTIAL
        elif strval == "?":
            return Modifier.NULLABLE
        return super()._missing_(value=strval.capitalize())

    def __lt__(self, other):
        order = [
            Modifier.HIDDEN,
            Modifier.PARTIAL,
            Modifier.NULLABLE,
            Modifier.OPTIONAL,
        ]
        return order.index(self) < order.index(other)


class JoinType(Enum):
    INNER = "inner"
    LEFT_OUTER = "left outer"
    FULL = "full"
    RIGHT_OUTER = "right outer"
    CROSS = "cross"
    # Relation DECLARATIONS (docs/subset_union_join_design.md): domain knowledge,
    # not row intent. SUBSET and UNION are parse-level only — the join-clause
    # hydrator normalizes SUBSET(a ⊆ b) to the superset-anchored LEFT_OUTER
    # relation (`merge a into ~b`) and UNION (disjoint-capable domains) to
    # FULL. EQUAL (`equal join a = b`, one domain: `merge a into b` scoped to
    # the query) is carried as itself, since a statement-scoped FULL tuple
    # declares INCOMPARABLE. None of the three may reach SQL rendering.
    SUBSET = "subset"
    UNION = "union"
    EQUAL = "equal"

    @property
    def merge_modifiers(self) -> list[Modifier]:
        # As a query-scoped join: left outer -> the joined key is partial against
        # the anchor. FULL is NOT partial — its key is complete (coalesced); the
        # FULL JOIN is driven by the domain graph's EQUAL/∦ endpoints
        # (outer_relation_keys) at join-resolution time. (Query-scoped INNER is
        # not supported.)
        return [Modifier.PARTIAL] if self is JoinType.LEFT_OUTER else []


# Scoped relations with no anchor side: the key is complete, coalesced over
# both ends (FULL), or the ends are one domain (EQUAL).
SYMMETRIC_JOIN_TYPES = frozenset({JoinType.FULL, JoinType.EQUAL})


class Ordering(Enum):
    ASCENDING = "asc"
    DESCENDING = "desc"
    ASC_NULLS_AUTO = "asc nulls auto"
    ASC_NULLS_FIRST = "asc nulls first"
    ASC_NULLS_LAST = "asc nulls last"
    DESC_NULLS_FIRST = "desc nulls first"
    DESC_NULLS_LAST = "desc nulls last"
    DESC_NULLS_AUTO = "desc nulls auto"

    @property
    def descending(self) -> bool:
        return self.value.startswith("desc")

    @property
    def direction(self) -> str:
        return "desc" if self.descending else "asc"

    @property
    def nulls_first(self) -> bool | None:
        """The placement asked for; None leaves it to the dialect (`auto`).
        A plain direction means NULLs last, DuckDB's placement."""
        if self.value.endswith("auto"):
            return None
        return self.value.endswith("first")


class NullSort(Enum):
    """Where a dialect sorts NULLs when ORDER BY names no placement."""

    LAST = "last"
    SMALLEST = "smallest"
    LARGEST = "largest"

    def nulls_first(self, descending: bool) -> bool:
        if self is NullSort.LAST:
            return False
        return descending == (self is NullSort.LARGEST)


class WindowType(Enum):
    ROW_NUMBER = "row_number"
    RANK = "rank"
    DENSE_RANK = "dense_rank"
    LAG = "lag"
    LEAD = "lead"
    SUM = "sum"
    MAX = "max"
    MIN = "min"
    AVG = "avg"
    COUNT = "count"
    COUNT_DISTINCT = "count_distinct"


# Numbering window functions take no SQL input — `rank() over (...)`. Their
# trilogy-side arguments are all equal-status grain keys, not function inputs.
NUMBERING_WINDOW_TYPES = frozenset(
    {WindowType.ROW_NUMBER, WindowType.RANK, WindowType.DENSE_RANK}
)

# Navigation/aggregation window functions take a single SQL input — `lag(x, n)`,
# `sum(x) over (...)`. lag/lead also accept an integer offset.
NAVIGATION_WINDOW_TYPES = frozenset(
    {
        WindowType.LAG,
        WindowType.LEAD,
        WindowType.SUM,
        WindowType.MAX,
        WindowType.MIN,
        WindowType.AVG,
        WindowType.COUNT,
        WindowType.COUNT_DISTINCT,
    }
)


class WindowOrder(Enum):
    ASCENDING = "top"
    DESCENDING = "bottom"


class FunctionType(Enum):
    # noop
    NOOP = "noop"

    # custom
    CUSTOM = "custom"

    # structural
    UNNEST = "unnest"
    RECURSE_EDGE = "recurse_edge"

    UNION = "union"

    ALIAS = "alias"

    PARENTHETICAL = "parenthetical"

    # Generic
    CASE = "case"
    SIMPLE_CASE = "simple_case"
    CAST = "cast"
    # concat() skips NULL arguments (DuckDB CONCAT); CONCAT_STRICT is the `||`
    # operator, which propagates NULL (SQL-strict)
    CONCAT = "concat"
    CONCAT_STRICT = "concat_strict"
    CONCAT_WS = "concat_ws"
    CONSTANT = "constant"
    TYPED_CONSTANT = "typed_constant"
    COALESCE = "coalesce"
    GREATEST = "greatest"
    LEAST = "least"
    IS_NULL = "isnull"
    IS_NOT_DISTINCT = "is_not_distinct"
    NULLIF = "nullif"
    BOOL = "bool"

    # COMPLEX
    INDEX_ACCESS = "index_access"
    MAP_ACCESS = "map_access"
    ATTR_ACCESS = "attr_access"
    STRUCT = "struct"
    ARRAY = "array"
    # an ordered row tuple `(a, b, ...)` used as an operand of composite
    # membership (`(a, b) in (set.a, set.b)`); never a SQL array literal
    ROW_TUPLE = "row_tuple"
    DATE_LITERAL = "date_literal"
    DATETIME_LITERAL = "datetime_literal"

    # ARRAY
    ARRAY_DISTINCT = "array_distinct"
    ARRAY_SUM = "array_sum"
    ARRAY_SORT = "array_sort"
    ARRAY_TRANSFORM = "array_transform"
    ARRAY_TO_STRING = "array_to_string"
    ARRAY_FILTER = "array_filter"
    ARRAY_REDUCE = "array_reduce"
    GENERATE_ARRAY = "generate_array"

    # MAP
    MAP_KEYS = "map_keys"
    MAP_VALUES = "map_values"

    # TEXT AND MAYBE MORE
    SPLIT = "split"
    LENGTH = "len"

    # Maths
    DIVIDE = "divide"
    MULTIPLY = "multiply"
    ADD = "add"
    SUBTRACT = "subtract"
    MOD = "mod"
    BIT_AND = "bit_and"
    BIT_OR = "bit_or"
    BIT_XOR = "bit_xor"
    BIT_SHIFT_LEFT = "bit_shift_left"
    BIT_SHIFT_RIGHT = "bit_shift_right"
    ROUND = "round"
    ABS = "abs"
    # `prior(expr)` in a datasource `assert`: the same expression over the
    # asset being replaced. Never rendered to SQL; see core/assertions.py.
    PRIOR = "prior"
    SQRT = "sqrt"
    RANDOM = "random"
    FLOOR = "floor"
    CEIL = "ceil"
    LOG = "log"
    POWER = "power"

    # Aggregates
    ## group is not a real aggregate - it just means group by this + some other set of fields
    ## but is here as syntax is identical
    GROUP = "group"
    # internal: `expr` evaluated on a row of the select, keyed on the anchors
    GRAIN_PIN = "grain_pin"

    COUNT = "count"
    COUNT_DISTINCT = "count_distinct"
    # internal: count(*), the rows of each group
    ROW_COUNT = "row_count"
    SUM = "sum"
    MAX = "max"
    MIN = "min"
    AVG = "avg"
    STDDEV = "stddev"
    VARIANCE = "variance"
    ARRAY_AGG = "array_agg"
    BOOL_OR = "bool_or"
    BOOL_AND = "bool_and"
    ANY = "any"
    GROUPING = "grouping"
    GROUPING_ID = "grouping_id"

    # String
    LOWER = "lower"
    UPPER = "upper"
    SUBSTRING = "substring"
    STRPOS = "strpos"
    CONTAINS = "contains"
    TRIM = "trim"
    LTRIM = "ltrim"
    RTRIM = "rtrim"
    REPLACE = "replace"
    HASH = "hash"
    HEX = "hex"

    # STRING REGEX
    REGEXP_CONTAINS = "regexp_contains"
    REGEXP_EXTRACT = "regexp_extract"
    REGEXP_REPLACE = "regexp_replace"

    # Dates
    DATE = "date"
    DATETIME = "datetime"
    TIMESTAMP = "timestamp"

    # time
    SECOND = "second"
    MINUTE = "minute"
    HOUR = "hour"
    DAY = "day"
    DAY_OF_WEEK = "day_of_week"
    WEEK = "week"
    MONTH = "month"
    QUARTER = "quarter"
    YEAR = "year"
    MONTH_NAME = "month_name"
    DAY_NAME = "day_name"
    FORMAT_TIME = "format_time"
    PARSE_TIME = "parse_time"

    DATE_PART = "date_part"
    DATE_TRUNCATE = "date_truncate"
    DATE_ADD = "date_add"
    DATE_SUB = "date_sub"
    DATE_DIFF = "date_diff"
    DATE_SPINE = "date_spine"

    # Geography
    GEO_FROM_TEXT = "geo_from_text"
    GEO_POINT = "geo_point"
    GEO_DISTANCE = "geo_distance"
    GEO_CONTAINS = "geo_contains"
    GEO_X = "geo_x"
    GEO_Y = "geo_y"
    GEO_CENTROID = "geo_centroid"
    GEO_TRANSFORM = "geo_transform"

    # UNIX
    UNIX_TO_TIMESTAMP = "unix_to_timestamp"

    # CONSTANTS
    CURRENT_DATE = "current_date"
    CURRENT_DATETIME = "current_datetime"
    CURRENT_TIMESTAMP = "current_timestamp"


class FunctionClass(Enum):
    # These lists ARE the enum member values (not mutable class-attribute
    # defaults) — annotating with ClassVar would turn them into plain class
    # attributes and silently empty out list(FunctionClass).
    AGGREGATE_FUNCTIONS = [  # noqa: RUF012
        FunctionType.MAX,
        FunctionType.MIN,
        FunctionType.SUM,
        FunctionType.AVG,
        FunctionType.STDDEV,
        FunctionType.VARIANCE,
        FunctionType.ARRAY_AGG,
        FunctionType.COUNT,
        FunctionType.COUNT_DISTINCT,
        FunctionType.ROW_COUNT,
        FunctionType.ANY,
        FunctionType.GROUPING,
        FunctionType.GROUPING_ID,
        FunctionType.BOOL_OR,
        FunctionType.BOOL_AND,
    ]
    SINGLE_ROW = [  # noqa: RUF012
        FunctionType.CONSTANT,
        FunctionType.CURRENT_DATE,
        FunctionType.CURRENT_DATETIME,
    ]

    ONE_TO_MANY = [FunctionType.UNNEST, FunctionType.DATE_SPINE]  # noqa: RUF012

    RECURSIVE = [FunctionType.RECURSE_EDGE]  # noqa: RUF012


# How each aggregate answers a group that is one NULL-padded row rather than no
# rows at all. Most agree either way (`sum`/`min`/`max`/`avg`/`stddev`/
# `variance`/`any_value`/`bool_or`/`bool_and` are NULL both times), so a join
# that pads needs no repair for them. Those whose empty-group value is a
# non-NULL constant do not: a padded row left NULL by the join must be
# coalesced back to it.
ZERO_ON_EMPTY_AGGREGATES: frozenset[FunctionType] = frozenset(
    {FunctionType.COUNT, FunctionType.COUNT_DISTINCT, FunctionType.ROW_COUNT}
)


# Functions that are NULL whenever any argument is NULL, so a non-null result
# proves every argument non-null. An allowlist: `concat`, `isnull`, `bool`,
# array/struct constructors and the aggregates (which skip NULL rows) are not
# strict. tests/core/test_null_function_conformance.py checks each member on
# DuckDB (formal/Trilogy/NullReject.lean, `Fn.Strict`).
NULL_STRICT_FUNCTIONS: frozenset[FunctionType] = frozenset(
    {
        FunctionType.ALIAS,
        FunctionType.PARENTHETICAL,
        # a value grouped by its anchors exists on their rows only
        FunctionType.GROUP,
        # strict in its expression; its anchors say where it is evaluated
        # (`condition_null_proofs._strict_arguments`)
        FunctionType.GRAIN_PIN,
        FunctionType.CAST,
        FunctionType.CONCAT_STRICT,
        FunctionType.INDEX_ACCESS,
        FunctionType.MAP_ACCESS,
        FunctionType.ATTR_ACCESS,
        FunctionType.ARRAY_DISTINCT,
        FunctionType.ARRAY_SUM,
        FunctionType.ARRAY_SORT,
        FunctionType.ARRAY_TRANSFORM,
        FunctionType.ARRAY_TO_STRING,
        FunctionType.ARRAY_FILTER,
        FunctionType.BIT_AND,
        FunctionType.BIT_OR,
        FunctionType.BIT_XOR,
        FunctionType.BIT_SHIFT_LEFT,
        FunctionType.BIT_SHIFT_RIGHT,
        FunctionType.GENERATE_ARRAY,
        FunctionType.MAP_KEYS,
        FunctionType.MAP_VALUES,
        FunctionType.SPLIT,
        FunctionType.LENGTH,
        FunctionType.DIVIDE,
        FunctionType.MULTIPLY,
        FunctionType.ADD,
        FunctionType.SUBTRACT,
        FunctionType.MOD,
        FunctionType.ROUND,
        FunctionType.ABS,
        FunctionType.SQRT,
        FunctionType.FLOOR,
        FunctionType.CEIL,
        FunctionType.LOG,
        FunctionType.POWER,
        FunctionType.LOWER,
        FunctionType.UPPER,
        FunctionType.SUBSTRING,
        FunctionType.STRPOS,
        FunctionType.CONTAINS,
        FunctionType.TRIM,
        FunctionType.LTRIM,
        FunctionType.RTRIM,
        FunctionType.REPLACE,
        FunctionType.HASH,
        FunctionType.HEX,
        FunctionType.REGEXP_CONTAINS,
        FunctionType.REGEXP_EXTRACT,
        FunctionType.REGEXP_REPLACE,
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
        FunctionType.FORMAT_TIME,
        FunctionType.PARSE_TIME,
        FunctionType.DATE_PART,
        FunctionType.DATE_TRUNCATE,
        FunctionType.DATE_ADD,
        FunctionType.DATE_SUB,
        FunctionType.DATE_DIFF,
        FunctionType.UNIX_TO_TIMESTAMP,
        FunctionType.GEO_FROM_TEXT,
        FunctionType.GEO_POINT,
        FunctionType.GEO_DISTANCE,
        FunctionType.GEO_CONTAINS,
        FunctionType.GEO_X,
        FunctionType.GEO_Y,
        FunctionType.GEO_CENTROID,
        FunctionType.GEO_TRANSFORM,
    }
)

# Aggregates that skip NULL rows but are NULL over a group with no value, as a
# padded group is: strict per group, not per row. COUNT is 0 there.
GROUP_STRICT_AGGREGATES: frozenset[FunctionType] = frozenset(
    {
        FunctionType.SUM,
        FunctionType.MAX,
        FunctionType.MIN,
        FunctionType.AVG,
        FunctionType.ANY,
        FunctionType.BOOL_OR,
        FunctionType.BOOL_AND,
        FunctionType.STDDEV,
        FunctionType.VARIANCE,
        FunctionType.ARRAY_AGG,
    }
)

# Function operators whose result is never NULL, regardless of how nullable
# their arguments are (count of an empty group is 0, grouping flags are 0/1,
# the clock functions and random() always return a value).
NEVER_NULL_FUNCTIONS: frozenset[FunctionType] = frozenset(
    {
        FunctionType.COUNT,
        FunctionType.COUNT_DISTINCT,
        FunctionType.IS_NULL,
        FunctionType.GROUPING,
        FunctionType.GROUPING_ID,
        FunctionType.CURRENT_DATE,
        FunctionType.CURRENT_DATETIME,
        FunctionType.CURRENT_TIMESTAMP,
        FunctionType.RANDOM,
    }
)

# Functions drawn anew at each call: a concept over one is computed once per
# row and read thereafter (`isolate_volatile_draws`).
VOLATILE_FUNCTIONS: frozenset[FunctionType] = frozenset({FunctionType.RANDOM})

# `x / 0` and `x % 0` are NULL on every dialect (`guard_divisor`); a nonzero
# literal divisor is the one case that cannot be.
ZERO_DIVISOR_FUNCTIONS: frozenset[FunctionType] = frozenset(
    {FunctionType.DIVIDE, FunctionType.MOD}
)

# Functions that can be NULL although every argument is non-null, so the
# nullability inference may not assume a strict function stays non-null:
# a zero divisor, an index or key that is absent, the sample statistics of
# one row, `nullif`. A failed `regexp_extract` is NULL on some dialects.
# formal/Trilogy/NullReject.lean, `Fn.Total`.
NULL_INTRODUCING_FUNCTIONS: frozenset[FunctionType] = frozenset(
    {
        *ZERO_DIVISOR_FUNCTIONS,
        FunctionType.NULLIF,
        # NULL outside their domain (formal/Trilogy/Casts.lean, `domain_guard_exact`)
        FunctionType.SQRT,
        FunctionType.LOG,
        FunctionType.INDEX_ACCESS,
        FunctionType.MAP_ACCESS,
        FunctionType.ATTR_ACCESS,
        FunctionType.ARRAY_SUM,
        FunctionType.REGEXP_EXTRACT,
        FunctionType.STDDEV,
        FunctionType.VARIANCE,
    }
)


class Boolean(Enum):
    TRUE = "true"
    FALSE = "false"

    @classmethod
    def _missing_(cls, value):
        if value is True:
            return Boolean.TRUE
        elif value is False:
            return Boolean.FALSE
        strval = str(value)
        if strval.lower() != strval:
            return Boolean(strval.lower())


class BooleanOperator(Enum):
    AND = "and"
    OR = "or"

    @classmethod
    def _missing_(cls, value):
        strval = str(value)
        if strval.lower() != strval:
            return BooleanOperator(strval.lower())
        return None


class ComparisonOperator(Enum):
    LT = "<"
    GT = ">"
    EQ = "="
    IS = "is"
    IS_NOT = "is not"
    GTE = ">="
    LTE = "<="
    NE = "!="
    IN = "in"
    NOT_IN = "not in"
    # TODO: deprecate for contains?
    LIKE = "like"
    ILIKE = "ilike"
    NOT_LIKE = "not like"
    NOT_ILIKE = "not ilike"
    CONTAINS = "contains"
    ELSE = "else"

    def __eq__(self, other):
        # members are singletons: another member is never equal
        if self is other:
            return True
        return isinstance(other, str) and self._value_ == other

    @classmethod
    def _missing_(cls, value):
        if not isinstance(value, list) and " " in str(value):
            value = str(value).split()
        if isinstance(value, list):
            processed = [str(v).lower() for v in value]
            if processed == ["not", "in"]:
                return ComparisonOperator.NOT_IN
            if processed == ["not", "like"]:
                return ComparisonOperator.NOT_LIKE
            if processed == ["not", "ilike"]:
                return ComparisonOperator.NOT_ILIKE
            if processed == ["is", "not"]:
                return ComparisonOperator.IS_NOT
            if value == ["in"]:
                return ComparisonOperator.IN
        if str(value).lower() != str(value):
            return ComparisonOperator(str(value).lower())
        return super()._missing_(str(value).lower())


class DatePart(Enum):
    MONTH = "month"
    YEAR = "year"
    WEEK = "week"
    DAY = "day"
    QUARTER = "quarter"
    HOUR = "hour"
    MINUTE = "minute"
    SECOND = "second"
    DAY_OF_WEEK = "day_of_week"

    @classmethod
    def _missing_(cls, value):
        if isinstance(value, str) and value.lower() != value:
            return DatePart(value.lower())
        return super()._missing_(value)


class SourceType(Enum):
    FILTER = "filter"
    SELECT = "select"
    ABSTRACT = "abstract"
    DIRECT_SELECT = "direct_select"
    GROUP = "group"
    WINDOW = "window"
    UNNEST = "unnest"
    CONSTANT = "constant"
    ROWSET = "rowset"
    MERGE = "merge"
    BASIC = "basic"
    UNION = "union"
    RECURSIVE = "recursive"
    SUBSELECT = "subselect"


class ShowCategory(Enum):
    DATASOURCES = "datasources"
    CONCEPTS = "concepts"


class IOType(Enum):
    CSV = "csv"
    JSON = "json"
    PARQUET = "parquet"
    PNG = "png"
    SVG = "svg"
    HTML = "html"
    PDF = "pdf"

    @classmethod
    def _missing_(cls, value):
        if isinstance(value, str) and value.lower() != value:
            return IOType(value.lower())
        return super()._missing_(value)

    @property
    def is_chart_format(self) -> bool:
        return self in (IOType.PNG, IOType.SVG, IOType.HTML, IOType.PDF)


class ValidationScope(Enum):
    ALL = "all"
    CONCEPTS = "concepts"
    DATASOURCES = "datasources"

    @classmethod
    def _missing_(cls, value):
        if isinstance(value, str) and value.lower() != value:
            return ValidationScope(value.lower())
        return super()._missing_(value)


class QueryComparison(Enum):
    """Row-comparison mode for `validate ... matches` statements."""

    TOLERANT = "tolerant"
    EXACT = "exact"
    ORDERED = "ordered"

    @classmethod
    def _missing_(cls, value):
        if isinstance(value, str) and value.lower() != value:
            return QueryComparison(value.lower())
        return super()._missing_(value)


class ChartType(Enum):
    LINE = "line"
    BAR = "bar"
    BARH = "barh"
    POINT = "point"
    AREA = "area"
    HEADLINE = "headline"
    DONUT = "donut"
    HEATMAP = "heatmap"
    BOXPLOT = "boxplot"
    TREEMAP = "treemap"

    @classmethod
    def _missing_(cls, value):
        if isinstance(value, str) and value.lower() != value:
            return ChartType(value.lower())
        return super()._missing_(value)


class ChartPlaceKind(Enum):
    HLINE = "hline"
    VLINE = "vline"

    @classmethod
    def _missing_(cls, value):
        if isinstance(value, str) and value.lower() != value:
            return ChartPlaceKind(value.lower())
        return super()._missing_(value)


# `set scale_x|scale_y:` values; the grammar's SCALE_TYPE terminal enforces
# this set, so it flows from parse through ProcessedChartStatement to Altair
# (whose Scale(type=...) accepts these) with no widening.
ScaleType = Literal["linear", "log", "sqrt"]
