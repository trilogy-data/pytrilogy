import math
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime
from decimal import Decimal
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Literal,
    Optional,
    cast,
)

if TYPE_CHECKING:
    from trilogy.dialect.config import DialectConfig
    from trilogy.engine import ResultProtocol
    from trilogy.executor import Executor
    from trilogy.io.contract import SourceRequest
    from trilogy.staging import StagingConfig

from jinja2 import Template

from trilogy.constants import (
    CONFIG,
    DEFAULT_NAMESPACE,
    MagicConstants,
    Rendering,
    logger,
)
from trilogy.core.address_inputs import (
    bind_address,
    bound_calls,
    cte_datasource,
    provider_cte,
)
from trilogy.core.constants import ALL_ROWS_ADDRESS, UNNEST_NAME
from trilogy.core.enums import (
    AddressType,
    AggregateGroupingMode,
    BooleanOperator,
    ComparisonOperator,
    CreateMode,
    DatePart,
    Derivation,
    FunctionClass,
    FunctionType,
    GroupMode,
    JoinType,
    Modifier,
    NullSort,
    Ordering,
    PersistMode,
    ShowCategory,
    UnnestMode,
    WindowType,
)
from trilogy.core.exceptions import InvalidSyntaxException, UnsupportedDialectFeature
from trilogy.core.internal import DEFAULT_CONCEPTS
from trilogy.core.like_patterns import ESCAPE, canonical
from trilogy.core.models.author import ArgBinding, arg_to_datatype, get_basic_type
from trilogy.core.models.build import (
    BuildAggregateWrapper,
    BuildBetween,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildComparison,
    BuildConcept,
    BuildConditional,
    BuildDatasource,
    BuildExpr,
    BuildFilterItem,
    BuildFunction,
    BuildMultiSelectLineage,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
    BuildOrderItem,
    BuildParamaterizedConceptReference,
    BuildParenthetical,
    BuildRowsetItem,
    BuildSubselectComparison,
    BuildSubselectItem,
    BuildWindowItem,
    rollup_reaggregate,
)
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    ArrayType,
    DataType,
    EnumType,
    ListWrapper,
    MapType,
    MapWrapper,
    NumericType,
    StructType,
    TraitDataType,
    TupleWrapper,
    ValidatedType,
    base_type,
)
from trilogy.core.models.datasource import Address, Datasource, RawColumnExpr
from trilogy.core.models.environment import Environment
from trilogy.core.models.execute import (
    CTE,
    INVALID_ALIAS_PREFIX,
    CompiledCTE,
    Join,
    RecursiveCTE,
    SemiJoinFilter,
    UnionCTE,
    UnnestJoin,
    filter_case_elided,
)
from trilogy.core.processing.utility import sort_select_output_processed
from trilogy.core.query_processor import (
    process_call,
    process_chart,
    process_copy,
    process_persist,
    process_query,
)
from trilogy.core.statements.author import (
    CallStatement,
    ChartStatement,
    ConceptDeclarationStatement,
    CopyStatement,
    CreateStatement,
    FunctionDeclaration,
    ImportStatement,
    MergeStatementV2,
    MockStatement,
    MultiSelectStatement,
    NaturalSelectStatement,
    PersistStatement,
    PublishStatement,
    RawSQLStatement,
    RowsetDerivationStatement,
    SelectStatement,
    ShowStatement,
    ValidateNaturalStatement,
    ValidateStatement,
)
from trilogy.core.statements.execute import (
    PROCESSED_STATEMENT_TYPES,
    ColumnInfo,
    ProcessedCallStatement,
    ProcessedChartCopyStatement,
    ProcessedChartStatement,
    ProcessedCopyStatement,
    ProcessedCreateStatement,
    ProcessedMockStatement,
    ProcessedNaturalSelectStatement,
    ProcessedPublishStatement,
    ProcessedQuery,
    ProcessedQueryPersist,
    ProcessedRawSQLStatement,
    ProcessedShowStatement,
    ProcessedStaticValueOutput,
    ProcessedValidateNaturalStatement,
    ProcessedValidateStatement,
)
from trilogy.core.table_processor import (
    CreateTableInfo,
    create_statement_to_persists,
    datasource_to_create_table_info,
    process_create_statement,
)
from trilogy.core.utility import safe_quote
from trilogy.dialect.common import render_join as render_join_clause
from trilogy.dialect.common import render_unnest, render_window_substring
from trilogy.hooks.base_hook import BaseHook
from trilogy.utility import assume_unique, safe_open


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


LIKE_OPERATORS = (
    ComparisonOperator.LIKE,
    ComparisonOperator.NOT_LIKE,
    ComparisonOperator.ILIKE,
    ComparisonOperator.NOT_ILIKE,
)


def nullable_from_str(value: object) -> bool:
    """Interpret an information_schema ``is_nullable`` value as a bool.

    Nullable unless the value is explicitly ``NO`` (case-insensitive)."""
    return str(value).strip().upper() != "NO"


def null_wrapper(
    lval: str, rval: str, modifiers: list[Modifier], jointype: JoinType | None = None
) -> str:
    # The base expansion is legal under every join type and ignores ``jointype``;
    # dialects that restrict a FULL OUTER JOIN's ON clause (BigQuery) key off it.
    if Modifier.NULLABLE in modifiers:
        return f"({lval} = {rval} or ({lval} is null and {rval} is null))"
    return f"{lval} = {rval}"


LOGGER_PREFIX = "[RENDERING]"

WINDOW_ITEMS = (BuildNumberingWindowItem, BuildNavigationWindowItem)
FILTER_ITEMS = (BuildFilterItem,)


ARITHMETIC_OPERATORS = (
    FunctionType.ADD,
    FunctionType.SUBTRACT,
    FunctionType.DIVIDE,
    FunctionType.MULTIPLY,
)
# Infix parents that render as binary operators; arithmetic args must be
# parenthesized for precedence. Non-infix function calls (abs, cast, sum)
# already delimit their args with call parens and don't need extra wrapping.
INFIX_PARENTS_REQUIRING_PARENS = ARITHMETIC_OPERATORS + (
    FunctionType.MOD,
    FunctionType.POWER,
)


def _aggregates_a_constant(function: Any) -> bool:
    """`sum(1)` holds one constant per output row, so it collapses like an
    aggregate already at its grain, whatever rows the group reads."""
    return (
        isinstance(function, BuildFunction)
        and function.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        and function.operator != FunctionType.ROW_COUNT
        and all(c.derivation == Derivation.CONSTANT for c in function.concept_arguments)
    )


def _content(c: BuildConcept) -> BuildConcept:
    """A rowset handle's body column (`s.o0` computed here is a `count`)."""
    while isinstance(c.lineage, BuildRowsetItem):
        c = c.lineage.content
    return c


def _aggregates_rows(cte: Any) -> bool:
    """A CTE computing an aggregate over the rows it reads, including a
    summary column it re-sums to a coarser grain."""
    if not (isinstance(cte, CTE) and cte.group_to_grain and cte.render_from_clause):
        return False
    rolled = {c.address for c in cte.rollup_concepts}
    return any(
        (
            _content(c).derivation == Derivation.AGGREGATE
            and (c.address in rolled or not cte.source_map.get(c.address))
        )
        # a value over a partial this CTE re-sums (`count(id) - max(h)`)
        or any(a.address in rolled for a in c.concept_arguments)
        for c in cte.output_columns
    )


def _having_aliases(cte: "CTE | UnionCTE", select_columns: dict[str, str]) -> set[str]:
    """Outputs a HAVING may reference by their SELECT alias. The dialect binds a
    FROM column of the same name first, so `having c > 3` beside a table column
    `c` filters on that column. A table, file or query may hold columns the
    model never declares, so only a scope of CTEs, whose columns are their
    outputs, is known to leave the alias free."""
    if not isinstance(cte, CTE) or cte.inlined_parents:
        return set()
    if any(isinstance(ds, BuildDatasource) for ds in cte.source.datasources):
        return set()
    taken = {
        c.safe_address for parent in cte.parent_ctes for c in parent.output_columns
    }
    return {
        c.address
        for c in cte.output_columns
        if c.address in select_columns
        and not cte.source_map.get(c.address)
        and c.safe_address not in taken
    }


def _needs_arithmetic_parentheses(
    expr: Any, parent_operator: FunctionType | None = None
) -> bool:
    if (
        parent_operator is not None
        and parent_operator not in INFIX_PARENTS_REQUIRING_PARENS
    ):
        return False
    if isinstance(expr, BuildFunction):
        return expr.operator in ARITHMETIC_OPERATORS
    if isinstance(expr, BuildRowsetItem):
        return _needs_arithmetic_parentheses(expr.content)
    return (
        isinstance(expr, BuildConcept)
        and expr.lineage is not None
        and _needs_arithmetic_parentheses(expr.lineage)
    )


AGGREGATE_ITEMS = (BuildAggregateWrapper,)
FUNCTION_ITEMS = (BuildFunction,)
PARENTHETICAL_ITEMS = (BuildParenthetical,)


def _aggregate_collapse_safe(cte: "CTE | UnionCTE", agg: BuildAggregateWrapper) -> bool:
    """The non-grouping grain-match collapse (`agg(x)` -> single-row formula)
    is unsafe in exactly one shape: an abstract (`by *`) aggregate rendered
    into a CTE carrying real grain components. A global aggregate belongs in a
    single-row CTE; a keyed CTE means the plan re-grained it (e.g. a join key
    injected into its group node), and the collapse would silently turn the
    global value into each row's own. Keyed aggregates stay collapsible: a
    by-grain listing properties functionally determined by the CTE's keys
    reduces to the CTE grain, and authored scoped-join keys legitimately
    extend a keyed aggregate's partition."""
    agg_by_abstract = all(p.address == ALL_ROWS_ADDRESS for p in agg.by)
    return not agg_by_abstract or cte.grain.abstract


def _aggregate_over_collapsed_filter(
    cte: "CTE | UnionCTE", agg: BuildAggregateWrapper
) -> bool:
    """True when this grouping CTE renders one of the aggregate's arguments with
    the filter-collapse MAX wrap (render_concept_sql). The wrap already reduces
    the group to the single grain-determined value the filter denotes, so
    composing the real aggregate around it would nest aggregates. The aggregate
    of that one value is its single-row collapse formula instead: the same
    grain-match reduction used when a CTE is already at the aggregate's grain,
    applied here because the collapse has consumed the group."""
    if not isinstance(cte, CTE):
        return False
    return any(cte.filter_collapses_to_grain(x) for x in agg.function.concept_arguments)


def _aggregate_over_rollup(cte: "CTE | UnionCTE", agg: BuildAggregateWrapper) -> bool:
    """True when an argument is a partial this CTE re-aggregates to a grain
    within its own (`sum(max(h) by city)` grouped by city): the re-aggregate
    is the argument's one value per group, so the outer aggregate is that
    value's single-row formula, not an aggregate nested around it."""
    rolled = {r.address: r for r in cte.rollup_concepts}
    grain = set(cte.grain.components)
    return any(
        (r := rolled.get(x.address)) is not None
        and r.grain is not None
        and set(r.grain.components) <= grain
        for x in agg.function.concept_arguments
    )


def _own_aggregate_definition(cte: "CTE | UnionCTE", c: BuildConcept) -> BuildConcept:
    """The CTE's own column for an aggregate it computes. Its lineage may be a
    rewritten copy (a first-row read, a region-named argument, a moved filter);
    a consumer folded beside it re-derives the aggregate from that, never from
    the lineage it holds, so one SELECT renders the aggregate one way."""
    if not isinstance(cte, CTE):
        return c
    for column in cte.output_columns:
        if column.address == c.address and isinstance(
            column.lineage, BuildAggregateWrapper
        ):
            return column
    return c


def _aggregate_operator(
    cte: "CTE | UnionCTE", c: BuildConcept, zero_tested: frozenset[str] = frozenset()
) -> FunctionType:
    """A COUNT this CTE computes over a stream repeating its counted key
    renders DISTINCT (`QueryDatasource.distinct_counts`), unless it is only
    tested against zero, which repeats cannot change."""
    assert isinstance(c.lineage, BuildAggregateWrapper)
    operator = c.lineage.function.operator
    if (
        operator == FunctionType.COUNT
        and isinstance(cte, CTE)
        and c.address in cte.distinct_counts
        and c.address not in zero_tested
    ):
        return FunctionType.COUNT_DISTINCT
    return operator


_ZERO_TEST_OPERATORS: dict[str, Callable[[int, int], bool]] = {
    ">": lambda n, k: n > k,
    ">=": lambda n, k: n >= k,
    "<": lambda n, k: n < k,
    "<=": lambda n, k: n <= k,
    "=": lambda n, k: n == k,
    "!=": lambda n, k: n != k,
}

_MIRRORED = {">": "<", "<": ">", ">=": "<=", "<=": ">="}


def _unwrap_parenthetical(e: Any) -> Any:
    while isinstance(e, BuildParenthetical):
        e = e.content
    return e


def zero_tested_count(e: BuildComparison) -> str | None:
    """The COUNT `e` compares to an integer literal when the comparison holds
    alike for every count of one or more: it only asks whether there are rows
    (`count(x) > 0`, `count(x) = 0`), so DISTINCT cannot change its answer."""
    left, right = _unwrap_parenthetical(e.left), _unwrap_parenthetical(e.right)
    operator = e.operator.value
    if isinstance(left, int) and not isinstance(left, bool):
        left, right = right, left
        operator = _MIRRORED.get(operator, operator)
    test = _ZERO_TEST_OPERATORS.get(operator)
    if (
        test is None
        or not isinstance(right, int)
        or isinstance(right, bool)
        or not isinstance(left, BuildConcept)
        or not isinstance(left.lineage, BuildAggregateWrapper)
        or left.lineage.function.operator != FunctionType.COUNT
    ):
        return None
    answers = {test(n, right) for n in range(1, max(right, 1) + 3)}
    return left.address if len(answers) == 1 else None


def _existence_alias(target: str, cte: "CTE | UnionCTE | None") -> str:
    """The name a membership subselect reads its set under. Reusing an alias
    the outer FROM already binds would shadow it, so the probe would read the
    subselect's own rows instead of the outer row."""
    if isinstance(cte, CTE) and target in cte.from_scope_aliases():
        return f"{target}_set"
    return target


def _is_build_row_tuple(x: Any) -> bool:
    """True for a ROW_TUPLE operand of composite (row-wise) membership."""
    return isinstance(x, BuildFunction) and x.operator == FunctionType.ROW_TUPLE


def _constant_column(c: BuildConcept) -> bool:
    """A constant, a rowset's column of one, or a scalar over constants."""
    while isinstance(c.lineage, BuildRowsetItem):
        c = c.lineage.content
    if c.derivation == Derivation.BASIC and isinstance(c.lineage, BuildFunction):
        args = c.lineage.rendered_concept_arguments
        return bool(args) and all(_constant_column(a) for a in args)
    return c.derivation == Derivation.CONSTANT


# Datatypes whose CONSTANT values can be inlined into SQL without
# parameterisation. INTEGER / BOOL round-trip cleanly through engine
# parsing; FLOAT is excluded because DuckDB parses dotted literals as
# DECIMAL, which would change result types from float to Decimal.
INLINE_SAFE_PARAM_DATATYPES = frozenset({DataType.INTEGER, DataType.BOOL})


def _constant_bindable(lineage: BuildFunction) -> bool:
    """A CONSTANT whose value is a MagicConstants (e.g. NULL) cannot be bound: no
    driver can transform the enum into a value. Render it inline instead."""
    return not (lineage.arguments and isinstance(lineage.arguments[0], MagicConstants))


def _parameterized_list_value(
    ref: BuildParamaterizedConceptReference,
) -> "ListWrapper[Any] | TupleWrapper[Any] | None":
    """The literal element list behind a parameterized array constant, if any."""
    lineage = ref.concept.lineage
    if (
        isinstance(lineage, BuildFunction)
        and lineage.arguments
        and isinstance(lineage.arguments[0], (ListWrapper, TupleWrapper))
    ):
        return lineage.arguments[0]
    return None


CASE_WHEN_ITEMS = (BuildCaseWhen,)
CASE_ELSE_ITEMS = (BuildCaseElse,)
SUBSELECT_COMPARISON_ITEMS = (BuildSubselectComparison,)
SUBSELECT_ITEMS = (BuildSubselectItem,)
COMPARISON_ITEMS = (BuildComparison,)
CONDITIONAL_ITEMS = (BuildConditional,)
BETWEEN_ITEMS = (BuildBetween,)
# Membership is a property of the operator, not of the node class: any
# comparison carrying one renders through the membership path.
MEMBERSHIP_OPERATORS = (ComparisonOperator.IN, ComparisonOperator.NOT_IN)


def _protect_conditional_child(
    child: Any, parent_operator: BooleanOperator, rendered: str
) -> str:
    """Parenthesize an OR child under an AND parent.

    Authored parentheses arrive as BuildParenthetical, but engine-built trees
    (predicate pushdown AND-ing an atom onto an OR chain) have none, so SQL
    precedence would silently reassociate the condition.
    """
    if (
        isinstance(child, CONDITIONAL_ITEMS)
        and child.operator is BooleanOperator.OR
        and parent_operator is BooleanOperator.AND
    ):
        return f"({rendered})"
    return rendered


BASE_INVALID = "INVALID_REFERENCE_BUG"


def INVALID_REFERENCE_STRING(x: Any, callsite: str = ""):
    # Always embed the reason `x` (the unsourceable concept/why) so it survives
    # into the rendered SQL; the final strict-mode guard extracts it to raise an
    # actionable error instead of a generic "this should never occur".
    if not callsite:
        return f"{BASE_INVALID}<{x}>"
    return f"{BASE_INVALID}_{callsite}<{x}>"


def extract_invalid_reference_reasons(sql: str) -> list[str]:
    """Pull the embedded reasons out of any INVALID_REFERENCE_BUG sentinels in
    rendered SQL (order-preserving, de-duplicated). Each sentinel is
    ``INVALID_REFERENCE_BUG[_callsite]<reason>``; an unadorned bare sentinel
    contributes no reason."""
    import re

    return list(dict.fromkeys(re.findall(rf"{BASE_INVALID}\w*<([^>]*)>", sql)))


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

UNION_CASTABLE_TYPES = {
    DataType.INTEGER,
    DataType.BIGINT,
    DataType.FLOAT,
    DataType.DOUBLE,
    DataType.NUMERIC,
}


def union_arm_cast_target(
    arm_type: CONCRETE_TYPES, output_type: CONCRETE_TYPES
) -> DataType | NumericType | None:
    """A union arm bound to a narrower physical type than the union's derived
    output (e.g. a float placeholder beside a numeric measure) lets the engine
    downgrade the whole column; return the type the arm must be cast to."""
    arm = arm_type.type if isinstance(arm_type, TraitDataType) else arm_type
    out = output_type.type if isinstance(output_type, TraitDataType) else output_type
    if arm == out or not isinstance(out, (DataType, NumericType)):
        return None
    if (isinstance(arm, NumericType) or arm in UNION_CASTABLE_TYPES) and (
        isinstance(out, NumericType) or out in UNION_CASTABLE_TYPES
    ):
        return out
    return None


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


SQL_TEMPLATE: Template = Template("""{%- if output %}
{{output}}
{% endif %}{%- if ctes %}
WITH {% if recursive and recursive_keyword %}{{ recursive_keyword }}{% endif %}{% for cte in ctes %}
{% if quote_cte_names %}"{{cte.name}}"{% else %}{{cte.name}}{% endif %} as {% if cte.materialized %}MATERIALIZED {% endif %}(
{{cte.statement}}){% if not loop.last %},{% else %}
{% endif %}{% endfor %}{% endif %}
{%- if full_select -%}
{{full_select}}
{%- else -%}{%- if comment %}
-- {{ comment }}{% endif %}SELECT
{%- if limit is not none and limit_top %}
TOP {{ limit }}{% endif %}
{%- for select in select_columns %}
    {{ select }}{% if not loop.last %},{% endif %}{% endfor %}
{% if base %}FROM
    {{ base }}{% endif %}{% if joins %}
{%- for join in joins %}
    {{ join }}{% endfor %}{% endif %}
{%- if where %}
WHERE
    {{ where }}
{% endif -%}{%- if group_by %}
GROUP BY
{%- for group in group_by %}
    {{group}}{% if not loop.last %},{% endif %}{% endfor %}{% endif %}{% if having %}
HAVING
    {{ having }}
{% endif %}{% if qualify %}
QUALIFY
    {{ qualify }}
{% endif %}{%- if order_by %}
ORDER BY {% for order in order_by %}
    {{ order }}{% if not loop.last %},{% endif %}{% endfor %}{% endif %}
{%- if limit is not none and not limit_top %}
LIMIT {% if limit_parens %}({{ limit }}){% else %}{{ limit }}{% endif %}{% endif %}{% endif %}
""")


CREATE_TABLE_SQL_TEMPLATE = Template("""
CREATE {% if create_mode == "create_or_replace" %}OR REPLACE TABLE{% elif create_mode == "create_if_not_exists" %}TABLE IF NOT EXISTS{% else %}TABLE{% endif %} {{ name }} (
{%- for column in columns %}
    {{ column.name }} {{ type_map[column.name] }}{% if not loop.last %},{% endif %}
{%- endfor %}
)
{%- if partition_clause %}
{{ partition_clause }}
{%- endif %};
""".strip())


def _reads_unfiltered_partial(cte: CTE | UnionCTE, concept: BuildConcept) -> bool:
    """`cte` re-aggregates the stored `agg(x)` that `concept`, an `agg(x ? c)`,
    was matched to, so its filter is applied here. A table storing
    `agg(x ? c)` itself holds filtered values, and so does a CTE below that
    re-aggregated them already."""
    sources = set(cte.source_map.get(concept.address, []))
    for datasource in cte.source.datasources:
        if isinstance(datasource, BuildDatasource) and (
            {datasource.name, datasource.safe_identifier} & sources
        ):
            return (
                datasource.aggregate_column_for(concept) is None
                and datasource.filtered_column_for(concept) is not None
            )
    parent = next((p for p in cte.parent_ctes if p.name in sources), None)
    return (
        parent is not None
        and not (
            isinstance(parent, CTE)
            and parent.group_to_grain
            and concept.address in {r.address for r in parent.rollup_concepts}
        )
        and _reads_unfiltered_partial(parent, concept)
    )


def _renamed_columns(concept: BuildConcept, cte: CTE | UnionCTE) -> list[str]:
    """`concept` and the columns it re-labels in `cte`: a rowset handle's
    content, a TVF output's arm column."""
    out = [concept.address]
    while True:
        lineage = concept.lineage
        if isinstance(lineage, BuildRowsetItem):
            concept = lineage.content
        elif isinstance(lineage, BuildMultiSelectLineage):
            try:
                concept = lineage.find_source(concept, cte)
            except ValueError:
                return out
        else:
            return out
        out.append(concept.address)


def _visible_output(concept: BuildConcept, cte: CTE | UnionCTE) -> BuildConcept | None:
    """The visible output column carrying `concept`: itself, a column it
    re-labels, or the name the statement renders it under
    (`sort_select_output_processed`'s ALIAS)."""
    carried = _renamed_columns(concept, cte)
    for column in cte.output_columns:
        if column.address in cte.hidden_concepts:
            continue
        if column.address in carried:
            return column
        lineage = column.lineage
        if (
            isinstance(lineage, BuildFunction)
            and lineage.operator == FunctionType.ALIAS
            and [a.address for a in lineage.concept_arguments] == [concept.address]
        ):
            return column
    return None


class BaseDialect:
    NUMBERING_WINDOW_FUNCTION_MAP: ClassVar[
        dict[WindowType, Callable[[str, str], str]]
    ] = NUMBERING_WINDOW_FUNCTION_MAP
    NAVIGATION_WINDOW_FUNCTION_MAP: ClassVar[
        dict[WindowType, Callable[[str, str, str, int | None], str]]
    ] = NAVIGATION_WINDOW_FUNCTION_MAP
    FUNCTION_MAP: ClassVar[dict[FunctionType, Callable[..., str]]] = FUNCTION_MAP
    FUNCTION_GRAIN_MATCH_MAP: ClassVar[dict[FunctionType, Callable[..., str]]] = (
        FUNCTION_GRAIN_MATCH_MAP
    )
    QUOTE_CHARACTER = "`"
    CREATE_TABLE_SQL_TEMPLATE = CREATE_TABLE_SQL_TEMPLATE
    # Row cap spelling: TOP goes after SELECT, LIMIT after ORDER BY.
    LIMIT_STYLE: ClassVar[Literal["LIMIT", "TOP"]] = "LIMIT"
    LIMIT_PARENTHESIZED = False
    # Empty where WITH takes no RECURSIVE marker (SQL Server).
    RECURSIVE_KEYWORD = "RECURSIVE"
    QUOTE_CTE_NAMES = False
    DATATYPE_MAP: ClassVar[dict[DataType, str]] = DATATYPE_MAP
    # the name a `numeric(p,s)` renders with, when not DATATYPE_MAP's NUMERIC
    NUMERIC_TYPE_NAME: ClassVar[str | None] = None
    # datatypes a constant renders inline rather than binding as a parameter
    INLINE_PARAM_DATATYPES: ClassVar[frozenset[DataType]] = INLINE_SAFE_PARAM_DATATYPES
    COMPLEX_DATATYPE_MAP: ClassVar[dict[DataType, Callable[[str], str]]] = (
        COMPLEX_DATATYPE_MAP
    )
    DB_COLUMN_TYPE_MAP: ClassVar[dict[str, DataType]] = DB_COLUMN_TYPE_MAP
    UNNEST_MODE = UnnestMode.CROSS_APPLY
    GROUP_MODE = GroupMode.AUTO
    SUPPORTS_AGGREGATE_GROUPING_MODES = False
    # Per-dialect spelling of set-operation combinators between UnionCTE arms.
    # Keys are SetOperator values; dialects with non-standard spellings (e.g.
    # BigQuery's EXCEPT DISTINCT) override entries.
    SET_OPERATOR_MAP: ClassVar[dict[str, str]] = {
        "UNION ALL": "UNION ALL",
        "EXCEPT": "EXCEPT",
        "INTERSECT": "INTERSECT",
    }
    # Whether HAVING can reference a SELECT-list output alias. True for
    # DuckDB/BigQuery/Snowflake/MySQL; false for standard SQL (Postgres, MSSQL).
    # Gates the aggregate-predicate -> HAVING pushdown and lets that HAVING
    # render by alias instead of re-inlining the aggregate expression.
    SUPPORTS_ALIAS_IN_HAVING = False
    # Whether the dialect supports a QUALIFY clause, used to lower a window
    # function appearing in a `having` condition. False dialects reject instead.
    SUPPORTS_QUALIFY = False
    # Whether ``prepare_sources`` does anything. Off by default so the executor
    # skips walking a query's datasource tree on every execution.
    REQUIRES_SOURCE_PREPARATION = False
    # Whether a table function can take a joined row's column as an argument
    # (``LATERAL``): if not, a source whose inputs a join supplies reads
    # them first and is called once per value (``Executor``).
    LATERAL_TABLE_FUNCTIONS = False
    # Whether this dialect can produce a full-result summary (per-column stats
    # over the query with its output LIMIT removed). Gates whether `run` returns
    # it; dialects that set it True must override ``summarize_result``.
    SUPPORTS_RESULT_SUMMARY = False
    # Whether the dialect has FULL OUTER JOIN. Join resolution renders
    # row-preserving by default, so FULL is the natural form for a partial or
    # UNION-declared key; dialects without it (MySQL, MariaDB) get those joins
    # lowered to a UNION key spine by the optimizer instead.
    SUPPORTS_FULL_JOIN = True
    # Whether the dialect has an array type. Dialects without one raise on array
    # membership rather than emitting SQL that cannot parse.
    SUPPORTS_ARRAYS = True
    # Whether DDL and DML share one transaction the executor can roll back. When
    # True an audited table build is checked inside the write transaction and a
    # failed check rolls the write back. When False (BigQuery, Snowflake, MySQL,
    # ClickHouse, Presto/Trino) the build lands in a staging table, is checked
    # there, and is published by ``render_table_swap``.
    TRANSACTIONAL_DDL = True
    # Names for the derived source that exposes one row per array element. Shared
    # so the predicate wrapping it is identical in every dialect.
    ARRAY_MEMBER_SOURCE_ALIAS = "unnest_members"
    ARRAY_MEMBER_COLUMN = "unnest_member"
    EXPLAIN_KEYWORD = "EXPLAIN"
    NULL_WRAPPER = staticmethod(null_wrapper)
    ALIAS_ORDER_REFERENCING_ALLOWED = True
    # where an ORDER BY naming no placement sorts NULLs, and whether
    # NULLS FIRST/LAST parses
    NULL_SORT: ClassVar[NullSort] = NullSort.LAST
    NULLS_ORDER_SYNTAX: ClassVar[bool] = True
    # Case-insensitive regexes matched against driver error text. Keep them
    # permissive: driver wording shifts between versions, and a missed match
    # turns a recoverable "source is missing" into a hard failure.
    TABLE_NOT_FOUND_PATTERN: str | None = None
    HTTP_NOT_FOUND_PATTERN: str | None = None  # HTTP 404 errors (e.g., GCS)
    COLUMN_NOT_FOUND_PATTERN: str | None = None
    # (lower, like, not) spellings for dialects without native ILIKE
    ILIKE_AS_LOWER_LIKE: tuple[str, str, str] | None = None
    # `like` patterns escape with a backslash (trilogy.core.like_patterns);
    # dialects whose LIKE does so natively and takes no ESCAPE clause opt out.
    LIKE_ESCAPE_CLAUSE = True
    # whether a backslash escapes the next character inside a string literal
    STRING_LITERAL_BACKSLASH_ESCAPES = False
    # pattern characters, beyond `%` and `_`, a dialect's LIKE reads specially
    LIKE_SPECIAL_CHARACTERS = ""
    # A source that exists but cannot be parsed - a truncated or half-uploaded
    # object, the usual shape of a publish that died mid-write. Distinct from
    # not-found: the state probes report it loudly and treat the asset as
    # unbuilt, rather than letting the read error abort the run.
    CORRUPT_SOURCE_PATTERN: str | None = None
    # Types an APPEND may partition on. What can key a partition is a property
    # of the engine, not of the language, so this is checked here rather than at
    # parse time: BigQuery widens it to whatever its DDL can partition on, which
    # is how a DATETIME column stays legal in both places.
    SUPPORTED_PARTITION_KEY_TYPES: ClassVar[set[DataType]] = {
        DataType.DATE,
        DataType.TIMESTAMP,
    }

    def render_string_literal(self, value: str) -> str:
        # Standard SQL: backslash is a plain character; only the quote needs
        # escaping. Escape-character dialects (BigQuery, Snowflake) override.
        return "'" + value.replace("'", "''") + "'"

    def render_map_literal(
        self,
        e: "MapWrapper[Any, Any]",
        cte: Optional["CTE | UnionCTE"] = None,
        raise_invalid: bool = False,
    ) -> str:
        # Default DuckDB-style; CH and others override.
        items = ",".join(
            f"{self.render_expr(k, cte=cte, raise_invalid=raise_invalid)}"
            f":{self.render_expr(v, cte=cte, raise_invalid=raise_invalid)}"
            for k, v in e.items()
        )
        return f"MAP {{{items}}}"

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls.FUNCTION_GRAIN_MATCH_MAP = {
            **cls.FUNCTION_MAP,
            **AGGREGATE_GRAIN_MATCH_MAP,
        }

    def __init__(
        self,
        rendering: Rendering | None = None,
        config: "DialectConfig | None" = None,
        staging: "StagingConfig | None" = None,
        instance_id: str | None = None,
    ):
        self.rendering = rendering or CONFIG.rendering
        self.config = config
        self.staging = staging
        self.instance_id = instance_id
        self.used_map: dict[str, set[str]] = defaultdict(set)
        # scoped concept-address -> rendered column ref substitutions, set while
        # rendering membership-subselect expression operands whose columns must
        # resolve against the existence source rather than the host CTE
        self._existence_ref_overrides: dict[str, str] = {}
        # COUNTs a comparison being rendered only tests against zero
        self._zero_tested_counts: frozenset[str] = frozenset()
        # the query being rendered's CTE names, as one alternation: see stable_key
        self._cte_names: re.Pattern[str] | None = None
        self._cte_plans: dict[str, str] = {}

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

    def render_source(
        self, address: Address, request: "SourceRequest | None" = None
    ) -> str:
        """``request`` is the contract pushdown for a script source (see
        ``trilogy.dialect.source_pushdown``); dialects that cannot use it ignore
        it, which is always safe because the caller keeps its own WHERE."""
        if address.bound_columns:
            # No CTE to pin the inputs from: report the first one.
            return self.render_address(address)
        if address.is_table_function:
            return self._table_function_call(address)
        if address.type == AddressType.QUERY:
            return f"({address.location})"
        if address.is_file:
            if address.type == AddressType.SQL:
                with safe_open(address.location) as f:
                    return f"({f.read()})"
            return f"'{address.location}'"
        return self.safe_quote(address.location)

    def source_pushdown(
        self, cte: CTE | UnionCTE, address: Address
    ) -> "SourceRequest | None":
        """Predicates this CTE's WHERE lets a script source apply for itself.

        Only script sources can act on a request, and only a CTE reading one
        raw datasource can attribute its predicates to that datasource's own
        columns. The rendered WHERE is unchanged either way, so returning None
        only costs the optimization.
        """
        if not address.type.is_program or not isinstance(cte, CTE):
            return None
        from trilogy.dialect.python_source import speaks_request
        from trilogy.dialect.source_pushdown import request_for_cte

        datasource = cte_datasource(cte)
        if datasource is None:
            return None
        return request_for_cte(
            cte, datasource, speaks_request(address.location), set(address.inputs)
        )

    def render_address(
        self, address: Address, cte: CTE | UnionCTE | None = None
    ) -> str:
        """One read of an address, each column input filled from ``cte``'s
        condition and projected back as its column; an input a joined source
        supplies calls it once per value (see ``trilogy.core.address_inputs``)."""
        read = cte if isinstance(cte, CTE) else None
        if read is None or not isinstance(address.arguments, list):
            return self._render_call(bind_address(address, None), cte)
        if read.input_provider and self.calls_laterally(address):
            return self._lateral_call(bind_address(address, read), read)
        calls = bound_calls(address, read)
        if not calls:
            return self._no_rows(read)
        if len(calls) == 1:
            return self._render_call(calls[0], cte)
        union = " UNION ALL ".join(
            f"SELECT * FROM {self._render_call(call, cte)}" for call in calls
        )
        return f"({union})"

    def calls_laterally(self, address: Address) -> bool:
        return address.is_table_function and self.LATERAL_TABLE_FUNCTIONS

    def _render_call(self, bound: Address, cte: CTE | UnionCTE | None) -> str:
        if bound.is_table_function:
            source = self._table_function_call(bound)
        elif cte is None:
            source = self.render_source(bound)
        else:
            source = self.render_source(bound, self.source_pushdown(cte, bound))
        if not bound.inputs:
            return source
        projected = ", ".join(
            f"{self.render_expr(value, cte)} AS {self.quote(column)}"
            for column, value in bound.inputs.items()
        )
        return f"(SELECT *, {projected} FROM {source})"

    def _lateral_call(self, bound: Address, cte: CTE) -> str:
        """One call per distinct input value the provider holds, in the query
        itself: ``(distinct inputs), LATERAL fn(inputs.col, ...)``."""
        provider = cte.input_provider
        assert provider is not None
        inputs, call = self.quote("__inputs"), self.quote("__call")
        supplied = {
            column: f"{inputs}.{self.quote(concept.safe_address)}"
            for column, concept in provider.columns
        }
        args: list[str] = []
        for arg in bound.arguments or []:
            value = (
                supplied[str(arg.value)] if arg.bound else self.render_expr(arg.value)
            )
            args.append(f"{arg.name} := {value}" if arg.name else value)
        distinct = self.render_cte(provider_cte(provider, f"{cte.name}_inputs"))
        projected = [
            *(f"{ref} AS {self.quote(column)}" for column, ref in supplied.items()),
            *(
                f"{self.render_expr(value)} AS {self.quote(column)}"
                for column, value in bound.inputs.items()
            ),
        ]
        function = f"{self.safe_quote(bound.location)}({', '.join(args)})"
        return (
            f"(SELECT {', '.join(projected)}, {call}.* FROM ({distinct.statement})"
            f" AS {inputs}, LATERAL {function} AS {call})"
        )

    def _no_rows(self, cte: CTE) -> str:
        """The read when the provider holds no input value: no call, no rows."""
        datasource = cte_datasource(cte)
        assert datasource is not None
        columns = ", ".join(
            f"NULL AS {self.quote(c.alias)}"
            for c in datasource.columns
            if isinstance(c.alias, str)
        )
        return f"(SELECT {columns} WHERE 1 = 0)"

    def _table_function_call(self, address: Address) -> str:
        args: list[str] = []
        for arg in address.arguments or []:
            value = self.render_expr(arg.value)
            args.append(f"{arg.name} := {value}" if arg.name else value)
        return f"{self.safe_quote(address.location)}({', '.join(args)})"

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

    def aggregate_checksum(self, hash_expr: str) -> str:
        return f"BIT_XOR(hash({hash_expr}))"

    def render_ordering(self, rendered: str, order: Ordering) -> str:
        """An ORDER BY term (statement, window, or subselect). Every dialect
        places NULLs as asked; a plain direction places them last. A dialect
        without NULLS FIRST/LAST leads with a NULL flag term."""
        direction = order.direction
        default = self.NULL_SORT.nulls_first(order.descending)
        wanted = order.nulls_first
        if wanted is None or (wanted == default and order.value == direction):
            return f"{rendered} {direction}"
        if self.NULLS_ORDER_SYNTAX:
            return f"{rendered} {direction} nulls {'first' if wanted else 'last'}"
        if wanted == default:
            return f"{rendered} {direction}"
        flag_direction = "desc" if wanted else "asc"
        return f"{self.render_null_flag(rendered)} {flag_direction}, {rendered} {direction}"

    def render_null_flag(self, rendered: str) -> str:
        return f"CASE WHEN {rendered} IS NULL THEN 1 ELSE 0 END"

    def render_order_by(self, cte: CTE | UnionCTE) -> list[str] | None:
        """The ORDER BY items, less any constant: it orders nothing, and a
        bare integer renders as a column position."""
        items = [
            i
            for i in (cte.order_by.items if cte.order_by else [])
            if not (isinstance(i.expr, BuildConcept) and _constant_column(i.expr))
        ]
        return [self.render_order_item(i, cte) for i in items] or None

    def render_order_item(
        self,
        order_item: BuildOrderItem,
        cte: CTE | UnionCTE,
    ) -> str:
        # A visible output can be ordered by its SELECT alias instead of
        # re-rendering the expression.
        visible = (
            _visible_output(order_item.expr, cte)
            if isinstance(order_item.expr, BuildConcept)
            and self.ALIAS_ORDER_REFERENCING_ALLOWED
            else None
        )
        if visible is not None and isinstance(order_item.expr, BuildConcept):
            if cte.source_map.get(visible.address, []) or cte.source_map.get(
                order_item.expr.address, []
            ):
                # sourced from a parent: reference that column
                return self.render_ordering(
                    self.render_expr(order_item.expr, cte=cte), order_item.order
                )
            # derived here: the alias is the only name
            return self.render_ordering(
                f"{self.QUOTE_CHARACTER}{visible.safe_address}{self.QUOTE_CHARACTER}",
                order_item.order,
            )
        try:
            rendered = self.render_expr(order_item.expr, cte=cte, raise_invalid=True)
        except ValueError as exc:
            raise ValueError(
                f"ORDER BY expression {order_item.expr} cannot be resolved from the "
                f"final query {cte.name}: the planner neither projected nor "
                f"carried every column it reads ({exc})"
            ) from exc
        return self.render_ordering(rendered, order_item.order)

    def _canonical_render_siblings(
        self, c: BuildConcept, cte: CTE | UnionCTE
    ) -> list[BuildConcept]:
        """Concepts in this CTE sharing ``c``'s canonical lineage but bound under
        a different address. A concept materialized-as-root (lineage stripped
        because its canonical lineage is precomputed) has no source_map entry of
        its own when the plan binds a canonical sibling instead, e.g. an inline
        ``year(d)`` selected alongside a named concept with the same lineage.
        The sibling produces the same SQL expression, so rendering through it
        satisfies ``c``. A canonically-equivalent concept under the *same*
        address but carrying lineage (the un-stripped duplicate) also qualifies."""
        siblings: list[BuildConcept] = []
        for source in (cte.output_columns, cte.source.output_concepts):
            for other in source:
                if other is c or any(other is s for s in siblings):
                    continue
                if other.canonical_address != c.canonical_address:
                    continue
                if other.lineage is None and not cte.source_map.get(other.address, []):
                    continue
                siblings.append(other)
        return siblings

    def safe_get_cte_value(
        self, cte: CTE | UnionCTE, c: BuildConcept, raise_invalid: bool = False
    ) -> str | None:
        if isinstance(cte, CTE):
            reads = cte.column_reads(c)
        else:
            reads = [(c, s) for s in cte.source_map.get(c.address, [])]
        if not reads:
            # No explicit source, but an inlined datasource may still expose this
            # concept as a raw column (not in its pruned projection).
            if isinstance(cte, CTE):
                inlined = cte.inlined_parent_providing(c)
                if inlined is not None:
                    self.used_map[inlined.name].add(c.address)
                    return self._format_cte_column(
                        cte, inlined.name, inlined.consumer_column(c), raise_invalid
                    )
            return None
        renders = set()
        for member, source in reads:
            self.used_map[source].add(member.address)
            renders.add(
                self._format_cte_column(
                    cte, source, cte.get_alias(member, source), raise_invalid
                )
            )
        if len(renders) == 1:
            return renders.pop()
        return self.FUNCTION_MAP[FunctionType.COALESCE](
            sorted(renders, key=self.stable_key), []
        )

    def _ungrouped_rollup_read(
        self, c: BuildConcept, cte: CTE | UnionCTE, raise_invalid: bool
    ) -> str | None:
        """A rollup whose group was skipped (its parent already sits at the
        target grain, one partial per group) is its partial's value; a parent
        holding the rollup itself is read as usual."""
        if not isinstance(cte, CTE) or cte.group_to_grain:
            return None
        partial = cte.partial_sources.get(c.address)
        if partial is None:
            return None
        parents = {p.name: p for p in cte.parent_ctes}
        sources = cte.source_map.get(c.address, [])
        if not sources or any(
            (p := parents.get(s)) is None or p.get_concept(c.address) is not None
            for s in sources
        ):
            return None
        return self.safe_get_cte_value(cte, partial, raise_invalid)

    def _format_cte_column(
        self, cte: CTE | UnionCTE, source: str, rendered: Any, raise_invalid: bool
    ) -> str:
        if isinstance(rendered, RawColumnExpr):
            return rendered.text
        if isinstance(rendered, FUNCTION_ITEMS):
            return self.render_expr(rendered, cte=cte, raise_invalid=raise_invalid)
        if isinstance(rendered, str) and rendered.startswith(INVALID_ALIAS_PREFIX):
            if raise_invalid:
                raise ValueError(rendered)
            # The strict-mode guard extracts `<reason>`; the message's own
            # angle brackets (`Grain<...>`) would cut it short.
            reason = rendered.removeprefix(INVALID_ALIAS_PREFIX).lstrip(": ")
            return INVALID_REFERENCE_STRING(reason.replace("<", "(").replace(">", ")"))
        # Translate the source_map token to the actual SQL alias: identity for
        # a normal CTE, the raw-table alias for an inlined DatasourceCTE.
        alias = cte.source_key_for(source) if isinstance(cte, CTE) else source
        return f"{self.QUOTE_CHARACTER}{alias}{self.QUOTE_CHARACTER}.{safe_quote(rendered, self.QUOTE_CHARACTER)}"

    def render_concept_sql(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        alias: bool = True,
        raise_invalid: bool = False,
    ) -> str:
        result = None
        if not isinstance(c, BuildConcept):
            raise SyntaxError(  # noqa: TRY004
                f"Expected BuildConcept, got {type(c)} {c}"
            )
        candidates: list[BuildConcept] = []
        if c.pseudonyms:
            candidates += [y for y in [cte.get_concept(x) for x in c.pseudonyms] if y]
            for candidate in list(candidates):
                candidates += [
                    y
                    for y in [cte.get_concept(x) for x in candidate.pseudonyms]
                    if y and y.address != c.address and y not in candidates
                ]
        if c.lineage is None and not cte.source_map.get(c.address, []):
            candidates += self._canonical_render_siblings(c, cte)
        if candidates:
            logger.debug(
                f"{LOGGER_PREFIX} [{c.address}] render candidates are {[x.address for x in candidates]}"
            )
            for candidate in [c] + candidates:
                try:
                    logger.debug(
                        f"{LOGGER_PREFIX} [{c.address}] Attempting rendering w/ candidate {candidate.address}"
                    )
                    result = self._render_concept_sql(
                        candidate,
                        cte,
                        raise_invalid=True,
                    )
                    if result:
                        break
                except ValueError:
                    continue
        if not result:
            result = self._render_concept_sql(
                c,
                cte,
                raise_invalid=raise_invalid,
            )
        if (
            result is not None
            and BASE_INVALID not in result
            and isinstance(cte, CTE)
            and cte.filter_collapses_to_grain(c)
        ):
            # excluded from GROUP BY (check_is_not_in_group): collapse the
            # per-row CASE fan-out ({content, NULL}) to its one keyed value
            result = self.FUNCTION_MAP[FunctionType.MAX]([result], [])
        if alias:
            return f"{result} as {self.QUOTE_CHARACTER}{c.safe_address}{self.QUOTE_CHARACTER}"
        return result

    def _render_concept_sql(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        raise_invalid: bool = False,
    ) -> str:
        logger.debug(
            f"{LOGGER_PREFIX} [{c.address}] Starting rendering loop on cte: {cte.name}"
        )
        planned = (
            next((r for r in cte.rollup_concepts if r.address == c.address), None)
            if cte.group_to_grain
            else None
        )
        if planned is not None:
            # the copy this CTE planned the rollup of
            c = planned
            partial = (
                cte.partial_sources.get(c.address) if isinstance(cte, CTE) else None
            )
            rolled = self.safe_get_cte_value(cte, partial or c, raise_invalid)
            if not rolled:
                rolled = INVALID_REFERENCE_STRING(
                    f"Missing rollup source reference to {c.address}"
                )
            filtered = c.filtered_rollup
            if filtered is not None and _reads_unfiltered_partial(cte, c):
                # `agg(x ? c)` from a stored `agg(x)`: each partial counts where
                # `c` holds on its row (`Cover.filtered_sum_exact`)
                condition = self.render_expr(
                    filtered[1].conditional, cte, raise_invalid=raise_invalid
                )
                rolled = f"CASE WHEN {condition} THEN {rolled} ELSE NULL END"
                summed = self.FUNCTION_MAP[rollup_reaggregate(c)]([rolled], [])
                if filtered[0][0] == FunctionType.COUNT:
                    return self.FUNCTION_MAP[FunctionType.COALESCE]([summed, "0"], [])
                return summed
            summed = self.FUNCTION_MAP[rollup_reaggregate(c)]([rolled], [])
            # a pre-aggregated COUNT rolled up through a join that padded it
            # (a sparse summary table beside its dimension): the group of one
            # padded row counts nothing, 0, as the granular path says
            if isinstance(cte, CTE) and cte.zero_fills_count(c):
                return self.FUNCTION_MAP[FunctionType.COALESCE]([summed, "0"], [])
            return summed
        unrolled = self._ungrouped_rollup_read(c, cte, raise_invalid)
        if unrolled is not None:
            return unrolled

        # not sourced directly -> render from lineage. A pseudonym twin that IS
        # sourced is not consulted here: render_concept_sql probes it as a
        # fallback candidate when this render raises ValueError.
        if c.lineage and cte.source_map.get(c.address, []) == []:
            logger.debug(
                f"{LOGGER_PREFIX} [{c.address}] rendering concept with lineage that is not already existing"
            )
            if isinstance(c.lineage, WINDOW_ITEMS):
                rendered_order_components = [
                    self.render_ordering(
                        self.render_expr(x.expr, cte, raise_invalid=raise_invalid),
                        x.order,
                    )
                    for x in c.lineage.order_by
                ]
                rendered_over_components = [
                    self.render_concept_sql(
                        x, cte, alias=False, raise_invalid=raise_invalid
                    )
                    for x in c.lineage.over
                ]
                window_str = ",".join(rendered_over_components)
                sort_str = ",".join(rendered_order_components)
                rval: str | None
                if isinstance(c.lineage, BuildNumberingWindowItem):
                    rval = self.NUMBERING_WINDOW_FUNCTION_MAP[c.lineage.type](
                        window_str, sort_str
                    )
                else:
                    rval = self.NAVIGATION_WINDOW_FUNCTION_MAP[c.lineage.type](
                        self.render_expr(
                            c.lineage.content,
                            cte=cte,
                            raise_invalid=raise_invalid,
                        ),
                        window_str,
                        sort_str,
                        c.lineage.offset,
                    )
            elif isinstance(c.lineage, FILTER_ITEMS):
                if filter_case_elided(cte, c.lineage):
                    rval = self.render_expr(
                        c.lineage.content, cte=cte, raise_invalid=raise_invalid
                    )
                else:
                    rval = f"CASE WHEN {self.render_expr(c.lineage.where.conditional, cte=cte)} THEN {self.render_expr(c.lineage.content, cte=cte, raise_invalid=raise_invalid)} ELSE NULL END"
            elif isinstance(c.lineage, BuildRowsetItem):
                rval = f"{self.render_concept_sql(c.lineage.content, cte=cte, alias=False, raise_invalid=raise_invalid)}"
            elif isinstance(c.lineage, SUBSELECT_ITEMS):
                rval = self._render_subselect(c, cte, raise_invalid=raise_invalid)
            elif isinstance(c.lineage, BuildMultiSelectLineage):
                if c.address in c.lineage.calculated_derivations:
                    assert c.lineage.derive is not None
                    for x in c.lineage.derive.items:
                        if x.address == c.address:
                            rval = self.render_expr(
                                x.expr,
                                cte=cte,
                                raise_invalid=raise_invalid,
                            )
                            break
                else:
                    rval = f"{self.render_concept_sql(c.lineage.find_source(c, cte), cte=cte, alias=False, raise_invalid=raise_invalid)}"
            elif isinstance(c.lineage, SUBSELECT_COMPARISON_ITEMS):
                # A named/projected membership (`auto flag <- a in b`) renders
                # via render_expr so its RHS becomes an existence subquery
                # rather than a bare (unjoinable) column reference. Parenthesize
                # for the same precedence reason as BuildComparison below.
                rval = f"({self.render_expr(c.lineage, cte=cte, raise_invalid=raise_invalid)})"
            elif isinstance(c.lineage, BuildComparison):
                # Route through render_comparison so dialect operator overrides
                # apply (e.g. SQLite has no native ILIKE). Parenthesize: an
                # inlined boolean comparison may itself become the operand of
                # another comparison (e.g. `flag = true` over `flag <- x > 5`),
                # and `x > 5 = true` is a SQL precedence error.
                rval = f"({self.render_comparison(c.lineage.left, c.lineage.right, c.lineage.operator, cte=cte, raise_invalid=raise_invalid)})"
            elif isinstance(c.lineage, (*CONDITIONAL_ITEMS, *BETWEEN_ITEMS)):
                # A named boolean predicate (`auto x <- a and b`, `... between ...`)
                # renders as its full expression; parenthesize for the same
                # precedence reason as BuildComparison above.
                rval = f"({self.render_expr(c.lineage, cte=cte, raise_invalid=raise_invalid)})"
            elif isinstance(c.lineage, AGGREGATE_ITEMS):
                c = _own_aggregate_definition(cte, c)
                assert isinstance(c.lineage, BuildAggregateWrapper)
                args = [self.render_expr(v, cte) for v in c.lineage.function.arguments]
                # collapsed, the argument stands bare in its reader's expression
                bare = [
                    f"({arg})" if _needs_arithmetic_parentheses(v) else arg
                    for arg, v in zip(args, c.lineage.function.arguments)
                ]
                operator = _aggregate_operator(cte, c, self._zero_tested_counts)
                if cte.group_to_grain:
                    if (
                        _aggregate_over_collapsed_filter(cte, c.lineage)
                        or _aggregate_over_rollup(cte, c.lineage)
                        or _aggregates_a_constant(c.lineage.function)
                    ):
                        rval = self.FUNCTION_GRAIN_MATCH_MAP[operator](bare, [])
                    elif (
                        isinstance(cte, CTE)
                        and c.address in cte.at_grain_aggregates
                        and args
                    ):
                        # one input row per group: that row's value
                        values = [
                            self.FUNCTION_MAP[FunctionType.MAX]([a], []) for a in args
                        ]
                        rval = self.FUNCTION_GRAIN_MATCH_MAP[operator](values, [])
                    else:
                        rval = self.FUNCTION_MAP[operator](args, [])
                elif _aggregate_collapse_safe(cte, c.lineage):
                    # at (or beyond) the aggregate's grain: agg(x) == x (the
                    # single-row collapse formula per operator).
                    rval = f"{self.FUNCTION_GRAIN_MATCH_MAP[operator](bare, [])}"
                else:
                    # A global (`by *`) aggregate in a keyed, non-grouping CTE:
                    # the collapse would silently turn it into each row's own
                    # value. Fail loudly instead.
                    rval = INVALID_REFERENCE_STRING(
                        f"global (by *) aggregate {c.address} rendered in CTE "
                        f"{cte.name} at keyed grain {cte.grain}",
                        "AGG_GRAIN_MISMATCH",
                    )
            elif (
                isinstance(c.lineage, FUNCTION_ITEMS)
                and c.lineage.operator == FunctionType.UNION
            ):
                local_matched = [
                    x
                    for x in c.lineage.arguments
                    if isinstance(x, BuildConcept) and x.address in cte.output_columns
                ]
                # no arm is local here (e.g. ordering by the union output):
                # reference the union column by name
                if not local_matched:
                    rval = c.safe_address
                else:
                    rval = self.render_expr(local_matched[0], cte)
                    # coerce the arm to the union's derived type so the engine
                    # cannot downgrade the column to the narrowest arm (e.g. a
                    # float placeholder beside a numeric measure)
                    cast_target = union_arm_cast_target(
                        local_matched[0].datatype, c.datatype
                    )
                    if cast_target is not None:
                        rval = self.FUNCTION_MAP[FunctionType.CAST](
                            [rval, self.render_expr(cast_target, cte=cte)],
                            [local_matched[0].datatype, cast_target],
                        )
            elif self._constant_binds_as_parameter(c):
                rval = f":{c.safe_address}"
            else:
                args = []
                types = []
                for arg in c.lineage.arguments:
                    if _needs_arithmetic_parentheses(arg, c.lineage.operator):
                        args.append(
                            self.render_expr(
                                BuildParenthetical(content=cast(BuildExpr, arg)),
                                cte=cte,
                                raise_invalid=raise_invalid,
                            )
                        )
                    else:
                        args.append(
                            self.render_expr(arg, cte=cte, raise_invalid=raise_invalid)
                        )
                    types.append(arg_to_datatype(arg))

                if cte.group_to_grain and not _aggregates_a_constant(c.lineage):
                    rval = f"{self.FUNCTION_MAP[c.lineage.operator](args, types)}"
                else:

                    rval = f"{self.FUNCTION_GRAIN_MATCH_MAP[c.lineage.operator](args, types)}"
        else:
            logger.debug(
                f"{LOGGER_PREFIX} [{c.address}] Rendering basic lookup from {cte.source_map.get(c.address,None)}"
            )

            rval = self.safe_get_cte_value(cte, c, raise_invalid)
            if not rval:
                # a UnionCTE has no per-source map; reference the column by name
                if isinstance(cte, UnionCTE):
                    rval = c.safe_address
                else:
                    if raise_invalid:
                        raise ValueError(
                            f"Invalid reference string found in query: {rval}, this should never occur. Please report this issue."
                        )
                    rval = INVALID_REFERENCE_STRING(
                        f"Missing source reference to {c.address}"
                    )
        # A COUNT padded onto a region's rows by this merge (`cte.zero_filled`)
        # counts an empty group: 0. Otherwise, a pre-aggregated COUNT sourced
        # from a sparse materialization leaks NULL through a LEFT/FULL JOIN
        # when a dim row has no matching fact row, while the granular
        # `count(...)` path returns 0 there. Coalesce to keep the two paths
        # result-equivalent. SUM is left alone: SUM over an empty group is NULL
        # in both paths. The second case applies where no region domain
        # stamps the padding.
        if isinstance(cte, CTE) and cte.zero_fills_count(c):
            rval = self.FUNCTION_MAP[FunctionType.COALESCE]([rval, "0"], [])
        assert rval is not None
        return rval

    def _render_subselect(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        raise_invalid: bool = False,
    ) -> str:
        lineage: BuildSubselectItem = c.lineage  # type: ignore
        q = self.QUOTE_CHARACTER
        content_sources = cte.source_map.get(lineage.content.address, [])
        if not content_sources:
            return INVALID_REFERENCE_STRING(
                f"Missing subselect source for {lineage.content.address}"
            )
        source_cte = content_sources[0]
        # Track that the content concept is used from its source CTE
        self.used_map[source_cte].add(lineage.content.address)
        inner_alias = f"_sq_{c.safe_address[:20]}"
        content_col = f"{inner_alias}.{q}{lineage.content.safe_address}{q}"

        def _to_inner(rendered: str) -> str:
            """Replace inner CTE references with inner alias (leave outer as-is)."""
            result = rendered.replace(f"{source_cte}.", f"{inner_alias}.")
            if q:
                result = result.replace(f"{q}{source_cte}{q}.", f"{inner_alias}.")
            return result

        # Concepts referenced by the subselect (content, where, order_by)
        inner_addrs = {a.address for a in lineage.concept_arguments}

        # Build inner WHERE parts
        where_parts: list[str] = []

        # Correlation: concepts that are in both the subselect's arguments
        # AND the CTE output columns (the outer context), excluding the
        # content concept and the subselect concept itself.
        # Skip entirely for cross-datasource subselects (outer_arguments present)
        # - correlation is handled by explicit outer refs in ORDER BY/WHERE.
        if not lineage.outer_arguments:
            for col in cte.output_columns:
                if col.address == c.address:
                    continue
                if col.address == lineage.content.address:
                    continue
                if col.address not in inner_addrs:
                    continue
                if source_cte not in cte.source_map.get(col.address, []):
                    continue
                outer_ref = f"{source_cte}.{q}{col.safe_address}{q}"
                inner_ref = f"{inner_alias}.{q}{col.safe_address}{q}"
                where_parts.append(f"{inner_ref} = {outer_ref}")

        # User-specified WHERE filter
        if lineage.where:
            cond = lineage.where.conditional
            # Bare concept ref in WHERE = correlation key (e.g. "where category"),
            # not a boolean filter: skip rendering it as a WHERE clause.
            if not isinstance(cond, BuildConcept):
                rendered = self.render_expr(cond, cte=cte, raise_invalid=raise_invalid)
                where_parts.append(_to_inner(rendered))

        # ORDER BY
        order_parts: list[str] = []
        if lineage.order_by:
            for oi in lineage.order_by:
                rendered = self.render_expr(
                    oi.expr, cte=cte, raise_invalid=raise_invalid
                )
                order_parts.append(self.render_ordering(_to_inner(rendered), oi.order))

        # Build inner subquery (handles ORDER BY + LIMIT)
        inner_select = f"SELECT {content_col} FROM {source_cte} AS {inner_alias}"
        if where_parts:
            inner_select += f" WHERE {' AND '.join(where_parts)}"
        if order_parts:
            inner_select += f" ORDER BY {', '.join(order_parts)}"
        if lineage.limit is not None:
            inner_select += f" LIMIT {lineage.limit}"

        # Wrap with array aggregation
        return f"(SELECT array_agg(_sr.{q}{lineage.content.safe_address}{q}) FROM ({inner_select}) _sr)"

    def render_array_member_source(
        self, array_sql: str, from_clause: str | None, member_type: CONCRETE_TYPES
    ) -> tuple[str, str]:
        """``(from_clause, member_column)`` exposing one row per element of
        ``array_sql``. ``from_clause`` is where that expression is read from, or
        None when the array stands alone (a literal or a bound parameter).

        ``member_type`` is what the probe presents, for dialects whose unnest
        yields an untyped column that has to be cast back before it will
        compare. Ignored where the element arrives already typed.

        Default is the set-returning-function form (DuckDB, Postgres,
        ClickHouse); dialects whose unnest is a table operator override."""
        if not self.SUPPORTS_ARRAYS:
            raise UnsupportedDialectFeature(
                f"{type(self).__name__} has no array type, so membership against "
                "an array-valued expression cannot be rendered for it."
            )
        unnest = self.FUNCTION_MAP[FunctionType.UNNEST]([array_sql], [])
        select = f"select {unnest} as {self.ARRAY_MEMBER_COLUMN}"
        if from_clause:
            select = f"{select} from {from_clause}"
        return (
            f"({select}) as {self.ARRAY_MEMBER_SOURCE_ALIAS}",
            self.ARRAY_MEMBER_COLUMN,
        )

    def render_array_membership(
        self,
        left_sql: str,
        array_sql: str,
        operator: ComparisonOperator,
        member_type: CONCRETE_TYPES,
        from_clause: str | None = None,
    ) -> str:
        """Membership against an array-valued RHS. Unnesting to one row per
        element keeps the identity semantics every other membership form has."""
        source, member = self.render_array_member_source(
            array_sql, from_clause, member_type
        )
        return self._render_membership_exists(left_sql, member, source, operator)

    def _constant_binds_as_parameter(self, c: BuildConcept) -> bool:
        """Whether a CONSTANT concept renders as a bound ``:name`` parameter."""
        return (
            isinstance(c.lineage, FUNCTION_ITEMS)
            and c.lineage.operator == FunctionType.CONSTANT
            and self.rendering.parameters is True
            and c.datatype.data_type != DataType.MAP
            and c.datatype.data_type not in self.INLINE_PARAM_DATATYPES
            and _constant_bindable(c.lineage)
        )

    def _renders_as_parameter(self, e: BuildParamaterizedConceptReference) -> bool:
        """Whether a parameterized reference binds (``:name``) or inlines its
        value; small datatypes round-trip cleanly and are always inlined."""
        return bool(self.rendering.parameters) and (
            e.concept.datatype.data_type not in self.INLINE_PARAM_DATATYPES
        )

    def render_comparison(
        self,
        left,
        right,
        operator: ComparisonOperator,
        cte: CTE | UnionCTE | None = None,
        raise_invalid: bool = False,
        materialized_addresses: set[str] | None = None,
    ) -> str:
        """Default rendering for a binary comparison. Dialects override when an
        operator needs translation."""
        render = partial(
            self.render_expr,
            cte=cte,
            raise_invalid=raise_invalid,
            materialized_addresses=materialized_addresses,
        )
        if operator in LIKE_OPERATORS:
            return self.render_like(render(left), right, operator, render)
        return f"{render(left)} {operator.value} {render(right)}"

    def render_like_pattern(self, pattern, render: Callable[[Any], str]) -> str:
        """A literal pattern is written with every literal special escaped, so
        it means the same under any LIKE; a computed one is passed as is."""
        if isinstance(pattern, str):
            return self.render_string_literal(
                canonical(pattern, "%_" + ESCAPE + self.LIKE_SPECIAL_CHARACTERS)
            )
        return render(pattern)

    def like_escape(self) -> str:
        if not self.LIKE_ESCAPE_CLAUSE:
            return ""
        return f" ESCAPE {self.render_string_literal(ESCAPE)}"

    def render_like(
        self,
        left_sql: str,
        pattern,
        operator: ComparisonOperator,
        render: Callable[[Any], str],
    ) -> str:
        right_sql = self.render_like_pattern(pattern, render)
        escape = self.like_escape()
        if self.ILIKE_AS_LOWER_LIKE and operator in (
            ComparisonOperator.ILIKE,
            ComparisonOperator.NOT_ILIKE,
        ):
            # emulate ILIKE by a case-folded LIKE; the spellings are the dialect's
            lower, like, negate = self.ILIKE_AS_LOWER_LIKE
            prefix = negate if operator == ComparisonOperator.NOT_ILIKE else ""
            return f"({prefix}{lower}({left_sql}) {like} {lower}({right_sql}){escape})"
        return f"{left_sql} {operator.value} {right_sql}{escape}"

    def _common_existence_source(
        self,
        concepts: list[BuildConcept],
        cte: CTE | UnionCTE | None,
    ) -> str | None:
        """A single source name able to supply EVERY component of a composite
        membership tuple. Each component resolves independently, so a shared row
        parent can shadow the tuple's common feeder for a subset of components,
        for example when one component's key also serves as a coalesced join
        axis, but composite membership must render against ONE subselect
        source. Prefer a name common to every component's candidate list; else
        a parent CTE carrying all components. None when no common source
        exists (caller raises)."""
        candidate_lists: list[list[str]] = []
        for rc in concepts:
            lookup_cte = cte
            if not lookup_cte:
                return None
            candidates = list(
                lookup_cte.existence_source_map.get(rc.address)
                or lookup_cte.source_map.get(rc.address)
                or []
            )
            if not candidates:
                return None
            candidate_lists.append(candidates)
        if not candidate_lists:
            return None
        common = [
            name
            for name in candidate_lists[0]
            if all(name in others for others in candidate_lists[1:])
        ]
        if common:
            return common[0]
        if isinstance(cte, CTE):
            addresses = {rc.address for rc in concepts}
            for parent in cte.parent_ctes:
                if addresses <= {o.address for o in parent.output_columns}:
                    return parent.name
        return None

    def _resolve_existence_column(
        self,
        rc: BuildConcept,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        preferred: str | None = None,
    ) -> tuple[str, str]:
        """Resolve a right-hand membership concept to (from_clause, column_ref)
        against its existence source, mirroring the single-column path (including
        inlined-parent physical columns). ``preferred`` pins the source (a
        composite tuple's common source, validated by the caller)."""
        lookup_cte = cte
        assert lookup_cte, "Subselects must be rendered with a CTE in context"
        if rc.address not in lookup_cte.existence_source_map:
            lookup = lookup_cte.source_map.get(
                rc.address,
                [INVALID_REFERENCE_STRING(f"Missing source reference to {rc.address}")],
            )
        else:
            lookup = lookup_cte.existence_source_map[rc.address]
        if preferred is not None:
            target = preferred
        else:
            target = (
                lookup[0]
                if lookup
                else INVALID_REFERENCE_STRING(f"Missing source CTE for {rc.address}")
            )
        inlined_parent = (
            cte.inlined_parent_for_source(target) if isinstance(cte, CTE) else None
        )
        if inlined_parent is not None:
            assert isinstance(cte, CTE)
            target = cte.source_key_for(target)
            self.used_map[target].add(rc.address)
            alias = _existence_alias(target, cte)
            phys = inlined_parent.consumer_column(rc)
            if isinstance(phys, str):
                col_ref = f"{alias}.{self.QUOTE_CHARACTER}{phys}{self.QUOTE_CHARACTER}"
            elif isinstance(phys, RawColumnExpr):
                col_ref = phys.text
            else:
                col_ref = self.render_expr(phys, cte=cte, raise_invalid=raise_invalid)
            return f"{inlined_parent.datasource.safe_location} as {alias}", col_ref
        self.used_map[target].add(rc.address)
        alias = _existence_alias(target, cte)
        col_ref = (
            f"{alias}.{self.QUOTE_CHARACTER}{rc.safe_address}{self.QUOTE_CHARACTER}"
        )
        return (target if alias == target else f"{target} as {alias}"), col_ref

    def render_composite_membership(
        self,
        left: BuildFunction,
        right: BuildFunction,
        operator: ComparisonOperator,
        cte: CTE | UnionCTE | None = None,
        raise_invalid: bool = False,
        materialized_addresses: set[str] | None = None,
    ) -> str:
        """Render row-wise membership `(a, b) in (set.a, set.b)` as a null-safe
        existence subquery: `exists (select 1 from cte where x is not distinct
        from a and y is not distinct from b)` (`not exists` for NOT IN).

        Composite membership is row *identity* matching, a NULL component
        matches a NULL component, for authored tuples and the engine-generated
        HAVING grain-key semijoin alike. SQL row-`IN` is NULL-unsafe (`(1,
        NULL) IN (select 1, NULL)` is NULL, never TRUE), so the IN form would
        silently drop every NULL-keyed group. A model that needs SQL parity
        filters NULL components out of the set explicitly. All right
        components share one existence CTE."""
        left_sql = [
            self.render_expr(
                a,
                cte=cte,
                raise_invalid=raise_invalid,
                materialized_addresses=materialized_addresses,
            )
            for a in left.arguments
        ]
        resolved_concepts: list[BuildConcept] = []
        for rc in right.arguments:
            if isinstance(rc, BuildConcept):
                resolved_concepts.append(rc)
            elif isinstance(rc, BuildFunction):
                resolved_concepts.extend(rc.concept_arguments)
        preferred = self._common_existence_source(resolved_concepts, cte)
        from_clauses: set[str] = set()
        cols: list[str] = []
        for rc in right.arguments:
            if isinstance(rc, BuildConcept):
                from_clause, col_ref = self._resolve_existence_column(
                    rc, cte, raise_invalid, preferred=preferred
                )
                from_clauses.add(from_clause)
                cols.append(col_ref)
                continue
            # expression operand (cast/concat over sourced columns): resolve
            # each referenced concept to pin the existence FROM, then render
            # the expression with its column refs substituted by those
            # resolutions (the host CTE's own source map can't see them)
            concepts = (
                list(rc.concept_arguments) if isinstance(rc, BuildFunction) else []
            )
            overrides: dict[str, str] = {}
            for inner in concepts:
                from_clause, col_ref = self._resolve_existence_column(
                    inner, cte, raise_invalid, preferred=preferred
                )
                from_clauses.add(from_clause)
                overrides[inner.address] = col_ref
            prior = self._existence_ref_overrides
            self._existence_ref_overrides = {**prior, **overrides}
            try:
                cols.append(
                    self.render_expr(
                        rc,
                        cte=cte,
                        raise_invalid=raise_invalid,
                        materialized_addresses=materialized_addresses,
                    )
                )
            finally:
                self._existence_ref_overrides = prior
        if len(from_clauses) != 1 or any(BASE_INVALID in f for f in from_clauses):
            # name logical concepts, never source names: the raw from_clauses
            # hold physical aliases and INVALID_REFERENCE_BUG placeholders
            addresses = sorted({rc.address for rc in resolved_concepts})
            raise ValueError(
                "the right side of a tuple membership `(a, b) in (m.a, m.b)` "
                f"must come from ONE model or rowset, but {addresses} did not "
                "resolve to a single source in this scope. Stage the pair "
                "through a rowset anchored on its fact first - e.g. `with "
                "pairs as select m.a as a, m.b as b, count(m.key) as _anchor;`"
                " then `(x, y) in (pairs.a, pairs.b)`."
            )
        from_clause = next(iter(from_clauses))
        if " as " in from_clause and any(
            not isinstance(rc, BuildConcept) for rc in right.arguments
        ):
            # expression operands render logical column refs, which can't be
            # redirected onto an inlined raw-table parent's physical columns
            raise ValueError(
                "composite membership expression operands are not supported "
                "against an inlined datasource; materialize the source as a CTE"
            )
        if len(cols) != len(left_sql):
            raise ValueError(
                f"composite membership arity mismatch: {len(left_sql)} row "
                f"components vs {len(cols)} set components"
            )
        if operator == ComparisonOperator.IN:
            prefix = ""
        elif operator == ComparisonOperator.NOT_IN:
            prefix = "not "
        else:
            raise ValueError(
                f"composite membership only supports IN/NOT IN, got {operator}"
            )
        pairs = " and ".join(
            self.NULL_WRAPPER(col, lval, [Modifier.NULLABLE])
            for col, lval in zip(cols, left_sql)
        )
        return f"{prefix}exists (select 1 from {from_clause} where {pairs})"

    def render_semi_join_filter(self, cte: CTE, semi: SemiJoinFilter) -> str:
        """A generated semi-join restriction as ``probe IN (SELECT member FROM
        feeder)``. The probe renders in ``cte``'s scope; the member is a plain
        column of the feeder CTE, which is referenced by name, or rendered in
        place when the filter carries it (``semi.source``)."""
        q = self.QUOTE_CHARACTER
        probes = [self.render_expr(probe, cte) for probe, _ in semi.keys]
        members = [f"{q}{member.safe_address}{q}" for _, member in semi.keys]
        left = probes[0] if len(probes) == 1 else f"({', '.join(probes)})"
        if semi.source is not None:
            inline = self.render_cte(semi.source, auto_sort=False).statement
            return f"{left} in ({inline})"
        self.used_map[semi.feeder].update(member.address for _, member in semi.keys)
        return f"{left} in (select {', '.join(members)} from {q}{semi.feeder}{q})"

    def render_non_finite(self, value: float) -> str:
        return f"CAST('{value}' AS {self.DATATYPE_MAP[DataType.FLOAT]})"

    def _render_membership_exists(
        self,
        left_sql: str,
        member_sql: str,
        from_clause: str,
        operator: ComparisonOperator,
        null_free: bool = False,
    ) -> str:
        """Scalar membership as a null-safe existence subquery: `exists (select
        1 from f where member is not distinct from probe)` (`not exists` for
        NOT IN). Membership is row *identity* matching and total (TRUE/FALSE,
        never NULL): a NULL probe matches a NULL member, and NOT IN is the
        exact complement of IN."""
        if operator == ComparisonOperator.IN:
            prefix = ""
        elif operator == ComparisonOperator.NOT_IN:
            prefix = "not "
        else:
            raise ValueError(f"membership only supports IN/NOT IN, got {operator}")
        # over a set with no NULL member identity is plain equality, and a
        # filter's padding NULL in the feeder must not match a NULL probe
        pred = (
            f"{member_sql} = {left_sql}"
            if null_free
            else self.NULL_WRAPPER(member_sql, left_sql, [Modifier.NULLABLE])
        )
        return f"{prefix}exists (select 1 from {from_clause} where {pred})"

    def _render_value_list_membership(
        self,
        left: Any,
        right: "ListWrapper[Any] | TupleWrapper[Any]",
        operator: ComparisonOperator,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        materialized_addresses: set[str] | None,
    ) -> str:
        """Value-list membership (`x in (1, 2, null)`) with identity semantics,
        total (TRUE/FALSE, never NULL): a NULL probe matches iff the list
        contains a NULL literal, and NOT IN is the exact complement. Pure
        literal lists keep the flat `IN (…)` form (guarded for the NULL probe);
        lists with expression elements expand to element-wise null-safe
        equality."""
        if operator == ComparisonOperator.IN:
            is_in = True
        elif operator == ComparisonOperator.NOT_IN:
            is_in = False
        else:
            raise ValueError(f"membership only supports IN/NOT IN, got {operator}")
        left_sql = self.render_expr(
            left,
            cte=cte,
            raise_invalid=raise_invalid,
            materialized_addresses=materialized_addresses,
        )

        def is_null_literal(x: Any) -> bool:
            return x is None or x is MagicConstants.NULL

        # TupleWrapper carries its elements on .val; ListWrapper IS a list
        elements = list(right.val) if isinstance(right, TupleWrapper) else list(right)
        literal_types = (int, float, str, bool, date, datetime)
        if all(isinstance(x, literal_types) or is_null_literal(x) for x in elements):
            non_null = [
                self.render_expr(x, cte=cte) for x in elements if not is_null_literal(x)
            ]
            has_null = len(non_null) != len(elements)
            if not non_null:
                return f"{left_sql} is null" if is_in else f"{left_sql} is not null"
            value_list = f"({','.join(non_null)})"
            if is_in:
                if has_null:
                    return f"({left_sql} is null or {left_sql} in {value_list})"
                return f"({left_sql} is not null and {left_sql} in {value_list})"
            if has_null:
                return f"({left_sql} is not null and {left_sql} not in {value_list})"
            return f"({left_sql} is null or {left_sql} not in {value_list})"
        # expression elements: element-wise null-safe equality
        pieces = " or ".join(
            self.NULL_WRAPPER(
                self.render_expr(
                    x,
                    cte=cte,
                    raise_invalid=raise_invalid,
                    materialized_addresses=materialized_addresses,
                ),
                left_sql,
                [Modifier.NULLABLE],
            )
            for x in elements
        )
        return f"({pieces})" if is_in else f"not ({pieces})"

    def _render_expression_membership_exists(
        self,
        left_sql: str,
        right: BuildFunction,
        operator: ComparisonOperator,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
    ) -> str | None:
        """Render an expression-typed membership RHS (`... in (rs.col::string)`,
        a concat of rowset columns, etc.) as a null-safe existence subquery. The
        single-BuildConcept path does this for a bare RHS; an expression RHS
        otherwise emits its inner column refs against a CTE that's never in a
        FROM (Binder: table not found). Returns None when this isn't an
        existence membership, so the caller falls back to the default inline
        rendering."""
        concepts = list(right.concept_arguments)
        if not concepts:
            return None
        lookup_cte = cte
        if lookup_cte is None:
            return None
        # Only a genuine existence membership (every referenced concept sourced
        # via the existence map) needs subselect-wrapping; a local scalar
        # expression must keep the default inline rendering.
        if any(c.address not in lookup_cte.existence_source_map for c in concepts):
            return None
        from_clauses: set[str] = set()
        for rc in concepts:
            from_clause, _ = self._resolve_existence_column(rc, cte, raise_invalid)
            # inlined-parent physical-column form ("<base> as <target>"); the
            # full-expression render below can't redirect to physical columns,
            # so let it fall back rather than emit inconsistent SQL.
            if " as " in from_clause:
                return None
            from_clauses.add(from_clause)
        if len(from_clauses) != 1:
            return None
        from_clause = next(iter(from_clauses))
        inner = self.render_expr(right, cte=cte, raise_invalid=raise_invalid)
        return self._render_membership_exists(left_sql, inner, from_clause, operator)

    def render_expr(
        self,
        e: (
            BuildConcept
            | BuildFunction
            | BuildConditional
            | BuildBetween
            | BuildAggregateWrapper
            | BuildComparison
            | BuildCaseWhen
            | BuildCaseSimpleWhen
            | BuildCaseElse
            | BuildSubselectComparison
            | BuildSubselectItem
            | BuildWindowItem
            | BuildFilterItem
            | BuildParenthetical
            | BuildParamaterizedConceptReference
            | BuildMultiSelectLineage
            | BuildRowsetItem
            | str
            | list
            | bool
            | float
            | Decimal
            | date
            | datetime
            | DataType
            | TraitDataType
            | MagicConstants
            | MapWrapper[Any, Any]
            | MapType
            | NumericType
            | StructType
            | ArrayType
            | EnumType
            | ValidatedType
            | ListWrapper[Any]
            | TupleWrapper[Any]
            | DatePart
        ),
        cte: CTE | UnionCTE | None = None,
        raise_invalid: bool = False,
        materialized_addresses: set[str] | None = None,
    ) -> str:
        # ``materialized_addresses`` is the set of concept addresses available
        # as SELECT-list aliases at this point in the render. Propagated through
        # every recursion except the aggregate-function branch: dialects can
        # reference an alias from a top-level position in HAVING and from
        # inside CASE/arithmetic/non-aggregate functions, but not from inside
        # an aggregate (DuckDB resolves aggregate inputs against FROM, not the
        # projection).
        if isinstance(e, SUBSELECT_COMPARISON_ITEMS) or (
            isinstance(e, COMPARISON_ITEMS) and e.operator in MEMBERSHIP_OPERATORS
        ):
            right: Any = e.right
            while isinstance(right, BuildParenthetical):
                right = right.content
            if (
                isinstance(e.left, BuildFunction)
                and _is_build_row_tuple(e.left)
                and _is_build_row_tuple(right)
            ):
                return self.render_composite_membership(
                    e.left,
                    right,
                    e.operator,
                    cte=cte,
                    raise_invalid=raise_invalid,
                    materialized_addresses=materialized_addresses,
                )
            if isinstance(right, BuildConcept):
                # An array-valued RHS (e.g. `x in split(s, ',')`) holds a list per
                # row; comparing a scalar to an array directly is rejected by the
                # DB. Unnest into a derived table so the identity predicate
                # compares one scalar per element.
                rhs_is_array = isinstance(right.datatype, ArrayType)
                if rhs_is_array and not isinstance(e, BuildSubselectComparison):
                    # row-scoped: the list is a column of this row
                    return self.render_array_membership(
                        self.render_expr(
                            e.left,
                            cte=cte,
                            raise_invalid=raise_invalid,
                            materialized_addresses=materialized_addresses,
                        ),
                        self.render_expr(
                            right,
                            cte=cte,
                            raise_invalid=raise_invalid,
                            materialized_addresses=materialized_addresses,
                        ),
                        e.operator,
                        arg_to_datatype(e.left),
                    )
                from_clause, col_ref = self._resolve_existence_column(
                    right, cte, raise_invalid
                )
                left_sql = self.render_expr(
                    e.left,
                    cte=cte,
                    raise_invalid=raise_invalid,
                    materialized_addresses=materialized_addresses,
                )
                if rhs_is_array:
                    return self.render_array_membership(
                        left_sql,
                        col_ref,
                        e.operator,
                        arg_to_datatype(e.left),
                        from_clause=from_clause,
                    )
                return self._render_membership_exists(
                    left_sql,
                    col_ref,
                    from_clause,
                    e.operator,
                    null_free=isinstance(e, BuildSubselectComparison)
                    and e.null_free_members,
                )
            elif isinstance(right, BuildParamaterizedConceptReference):
                literal = _parameterized_list_value(right)
                if literal is not None and not self._renders_as_parameter(right):
                    # inlined rather than bound: it is a plain value list, and the
                    # portable `in (a, b, c)` beats unnesting an array literal
                    return self._render_value_list_membership(
                        e.left,
                        literal,
                        e.operator,
                        cte=cte,
                        raise_invalid=raise_invalid,
                        materialized_addresses=materialized_addresses,
                    )
                if literal is not None:
                    return self.render_array_membership(
                        self.render_expr(
                            e.left,
                            cte=cte,
                            raise_invalid=raise_invalid,
                            materialized_addresses=materialized_addresses,
                        ),
                        self.render_expr(right, cte=cte, raise_invalid=raise_invalid),
                        e.operator,
                        arg_to_datatype(e.left),
                    )
                return f"{self.render_expr(e.left, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)} {e.operator.value} {self.render_expr(right, cte=cte, raise_invalid=raise_invalid)}"
            elif isinstance(right, (ListWrapper, TupleWrapper)):
                return self._render_value_list_membership(
                    e.left,
                    right,
                    e.operator,
                    cte=cte,
                    raise_invalid=raise_invalid,
                    materialized_addresses=materialized_addresses,
                )

            # An expression RHS over existence-sourced rowset columns
            # (`x::string in (rs.col::string)`, or a concat of several rs cols).
            # The bare-BuildConcept path above wraps the referenced CTE in an
            # existence subquery; an expression RHS must do the same, else its
            # inner column refs dangle (Binder: table not found).
            if isinstance(right, BuildFunction):
                exists_sql = self._render_expression_membership_exists(
                    self.render_expr(
                        e.left,
                        cte=cte,
                        raise_invalid=raise_invalid,
                        materialized_addresses=materialized_addresses,
                    ),
                    right,
                    e.operator,
                    cte=cte,
                    raise_invalid=raise_invalid,
                )
                if exists_sql is not None:
                    return exists_sql

            return f"{self.render_expr(e.left, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)} {e.operator.value} ({self.render_expr(right, cte=cte, raise_invalid=raise_invalid)})"
        elif isinstance(e, COMPARISON_ITEMS):
            zero_tested = zero_tested_count(e)
            prior_tested = self._zero_tested_counts
            if zero_tested:
                self._zero_tested_counts = prior_tested | {zero_tested}
            try:
                return self.render_comparison(
                    e.left,
                    e.right,
                    e.operator,
                    cte=cte,
                    raise_invalid=raise_invalid,
                    materialized_addresses=materialized_addresses,
                )
            finally:
                self._zero_tested_counts = prior_tested
        elif isinstance(e, CONDITIONAL_ITEMS):
            left_rendered = self.render_expr(
                e.left,
                cte=cte,
                raise_invalid=raise_invalid,
                materialized_addresses=materialized_addresses,
            )
            right_rendered = self.render_expr(
                e.right,
                cte=cte,
                raise_invalid=raise_invalid,
                materialized_addresses=materialized_addresses,
            )
            return (
                f"{_protect_conditional_child(e.left, e.operator, left_rendered)}"
                f" {e.operator.value} "
                f"{_protect_conditional_child(e.right, e.operator, right_rendered)}"
            )
        elif isinstance(e, BETWEEN_ITEMS):
            return (
                f"{self.render_expr(e.left, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)} "
                f"BETWEEN {self.render_expr(e.low, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)} "
                f"AND {self.render_expr(e.high, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)}"
            )
        elif isinstance(e, WINDOW_ITEMS):
            rendered_order_components = [
                self.render_ordering(
                    self.render_expr(
                        x.expr,
                        cte,
                        raise_invalid=raise_invalid,
                        materialized_addresses=materialized_addresses,
                    ),
                    x.order,
                )
                for x in e.order_by
            ]
            rendered_over_components = [
                self.render_expr(
                    x,
                    cte,
                    raise_invalid=raise_invalid,
                    materialized_addresses=materialized_addresses,
                )
                for x in e.over
            ]
            window_str = ",".join(rendered_over_components)
            sort_str = ",".join(rendered_order_components)
            if isinstance(e, BuildNumberingWindowItem):
                return self.NUMBERING_WINDOW_FUNCTION_MAP[e.type](window_str, sort_str)
            return self.NAVIGATION_WINDOW_FUNCTION_MAP[e.type](
                self.render_expr(
                    e.content,
                    cte=cte,
                    raise_invalid=raise_invalid,
                    materialized_addresses=materialized_addresses,
                ),
                window_str,
                sort_str,
                e.offset,
            )
        elif isinstance(e, PARENTHETICAL_ITEMS):
            # conditions need to be nested in parentheses
            if isinstance(e.content, list):
                return f"( {','.join([self.render_expr(x, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses) for x in e.content])} )"
            return f"( {self.render_expr(e.content, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)} )"
        elif isinstance(e, CASE_WHEN_ITEMS):
            return f"WHEN {self.render_expr(e.comparison, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses) } THEN {self.render_expr(e.expr, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses) }"
        elif isinstance(e, BuildCaseSimpleWhen):
            return f"{self.render_expr(e.value_expr, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)} THEN {self.render_expr(e.expr, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)}"
        elif isinstance(e, CASE_ELSE_ITEMS):
            return f"ELSE {self.render_expr(e.expr, cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses) }"
        elif isinstance(e, FUNCTION_ITEMS):
            # propagate aliases for scalar functions, drop for aggregates
            # (DuckDB resolves aggregate inputs against FROM, not projection)
            arg_aliases = (
                None
                if e.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
                else materialized_addresses
            )
            arguments = []
            for arg in e.arguments:
                if _needs_arithmetic_parentheses(arg, e.operator):
                    arguments.append(
                        self.render_expr(
                            BuildParenthetical(content=cast(BuildExpr, arg)),
                            cte=cte,
                            raise_invalid=raise_invalid,
                            materialized_addresses=arg_aliases,
                        )
                    )
                else:
                    arguments.append(
                        self.render_expr(
                            arg,
                            cte=cte,
                            raise_invalid=raise_invalid,
                            materialized_addresses=arg_aliases,
                        )
                    )
            # types come from the unrendered arguments; `arguments` at this
            # point are SQL strings, which would type every argument as STRING
            arg_types = [arg_to_datatype(x) for x in e.arguments]
            if cte and cte.group_to_grain and not _aggregates_a_constant(e):
                return self.FUNCTION_MAP[e.operator](arguments, arg_types)

            return self.FUNCTION_GRAIN_MATCH_MAP[e.operator](arguments, arg_types)
        elif isinstance(e, AGGREGATE_ITEMS):
            # aggregate input columns must resolve from FROM, not the
            # projection: don't propagate alias addresses into the function
            return self.render_expr(e.function, cte, raise_invalid=raise_invalid)
        elif isinstance(e, FILTER_ITEMS):
            return f"CASE WHEN {self.render_expr(e.where.conditional,cte=cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)} THEN {self.render_expr(e.content, cte, raise_invalid=raise_invalid, materialized_addresses=materialized_addresses)} ELSE NULL END"
        elif isinstance(e, BuildConcept):
            if e.address in self._existence_ref_overrides:
                return self._existence_ref_overrides[e.address]
            if (
                self._constant_binds_as_parameter(e)
                # only bind the literal where it's first materialized; if it's
                # already a column in a source CTE (e.g. an ORDER BY term sourced
                # from a join), reference that column instead of re-emitting the
                # bind param, a bare param is illegal in ORDER BY.
                and not (cte and cte.source_map.get(e.address))
            ):
                return f":{e.safe_address}"
            if (
                materialized_addresses is not None
                and e.address in materialized_addresses
            ):
                # we're at a top-level position in a HAVING on an alias-capable
                # dialect and the SELECT already computes this expression
                # under e.safe_address
                return f"{self.QUOTE_CHARACTER}{e.safe_address}{self.QUOTE_CHARACTER}"
            if cte:
                return self.render_concept_sql(
                    e,
                    cte,
                    alias=False,
                    raise_invalid=raise_invalid,
                )
            return f"{self.QUOTE_CHARACTER}{e.safe_address}{self.QUOTE_CHARACTER}"
        elif isinstance(e, bool):
            return f"{e}"
        elif isinstance(e, str):
            return self.render_string_literal(e)
        elif isinstance(e, float) and not math.isfinite(e):
            return self.render_non_finite(e)
        elif isinstance(e, (int, float)):
            return str(e)
        elif isinstance(e, Decimal):
            return format(e, "f")
        elif isinstance(e, TupleWrapper):
            return f"({','.join([self.render_expr(x, cte=cte, raise_invalid=raise_invalid) for x in e])})"
        elif isinstance(e, MapWrapper):
            return self.render_map_literal(e, cte=cte, raise_invalid=raise_invalid)
        elif isinstance(e, ListWrapper):
            return f"{self.FUNCTION_MAP[FunctionType.ARRAY]([self.render_expr(x, cte=cte, raise_invalid=raise_invalid) for x in e], [])}"
        elif isinstance(e, DataType):
            return self.DATATYPE_MAP.get(e, e.value)
        elif isinstance(e, DatePart):
            return str(e.value)
        elif isinstance(e, NumericType):
            name = self.NUMERIC_TYPE_NAME or self.DATATYPE_MAP[DataType.NUMERIC]
            return f"{name}({e.precision},{e.scale})"
        elif isinstance(e, MagicConstants):
            if e == MagicConstants.NULL:
                return "null"
            return str(e.value)
        elif isinstance(e, datetime):
            return self.FUNCTION_MAP[FunctionType.DATETIME_LITERAL](e, [])
        elif isinstance(e, date):
            return self.FUNCTION_MAP[FunctionType.DATE_LITERAL](e, [])
        elif isinstance(e, EnumType):
            return self.render_expr(e.data_type, cte=cte)  # type: ignore[arg-type]
        elif isinstance(e, (ValidatedType, TraitDataType)):
            return self.render_expr(e.type, cte=cte)  # type: ignore[arg-type]
        elif isinstance(e, ArgBinding):
            return e.name
        elif isinstance(e, Ordering):
            return str(e.value)
        elif isinstance(e, ArrayType):
            return f"{self.COMPLEX_DATATYPE_MAP[DataType.ARRAY](self.render_expr(e.value_data_type, cte=cte))}"  # type: ignore[arg-type]
        elif isinstance(e, list):
            return f"{self.FUNCTION_MAP[FunctionType.ARRAY]([self.render_expr(x, cte=cte) for x in e], [])}"
        elif isinstance(e, BuildParamaterizedConceptReference):
            if self._renders_as_parameter(e):
                if e.concept.namespace == DEFAULT_NAMESPACE:
                    return f":{e.concept.name}"
                return f":{e.concept.address.replace('.', '_')}"
            elif e.concept.lineage:
                return self.render_expr(e.concept.lineage, cte=cte)
            return f"{self.QUOTE_CHARACTER}{e.concept.address}{self.QUOTE_CHARACTER}"

        else:
            raise TypeError(f"Unable to render type {type(e)} {e}")

    def _render_grouping_concept(
        self,
        concept: BuildConcept,
        cte: CTE | UnionCTE,
        select_index: dict[str, int],
        rendered_to_index: dict[str, int],
    ) -> str:
        if self.GROUP_MODE == GroupMode.AUTO:
            return self.render_concept_sql(concept, cte, alias=False)
        if concept.address in select_index:
            return str(select_index[concept.address])
        sql = self.render_concept_sql(concept, cte, alias=False)
        existing_idx = rendered_to_index.get(sql)
        if existing_idx is not None:
            return str(existing_idx)
        return sql

    def _rendered_select_index(
        self, cte: CTE | UnionCTE, select_index: dict[str, int]
    ) -> dict[str, int]:
        rendered_to_index: dict[str, int] = {}
        output_by_address = {c.address: c for c in cte.output_columns}
        for addr, idx in select_index.items():
            concept = output_by_address.get(addr)
            if concept is None:
                continue
            sql = self.render_concept_sql(concept, cte, alias=False)
            rendered_to_index[sql] = idx
        return rendered_to_index

    def _render_grouping_mode(
        self,
        cte: CTE | UnionCTE,
        select_index: dict[str, int],
    ) -> list[str] | None:
        spec = cte.grouping_sets if isinstance(cte, CTE) else None
        if spec is None:
            return None
        mode, by, grouping_sets = spec.mode, spec.by, spec.sets
        if not by and not grouping_sets:
            # `ROLLUP ()`/`CUBE ()`/`GROUPING SETS ()` are syntax errors; a
            # keyless grouping mode is one grand-total set, so defer to the
            # standard keyless rendering below.
            return None
        if not self.SUPPORTS_AGGREGATE_GROUPING_MODES:
            raise NotImplementedError(
                f"{self.__class__.__name__} does not support aggregate grouping mode {mode.value}"
            )

        rendered_to_index = self._rendered_select_index(cte, select_index)

        def render_concepts(concepts: list[BuildConcept]) -> str:
            return ", ".join(
                self._render_grouping_concept(c, cte, select_index, rendered_to_index)
                for c in concepts
            )

        if mode == AggregateGroupingMode.ROLLUP:
            return [f"ROLLUP ({render_concepts(by)})"]
        if mode == AggregateGroupingMode.CUBE:
            return [f"CUBE ({render_concepts(by)})"]
        if mode == AggregateGroupingMode.GROUPING_SETS:
            rendered_sets = []
            for grouping_set in grouping_sets:
                rendered_sets.append(f"({render_concepts(grouping_set)})")
            return [f"GROUPING SETS ({', '.join(rendered_sets)})"]
        raise ValueError(f"Unsupported aggregate grouping mode {mode}")

    @staticmethod
    def _constant_output_group_by_fallback(cte: CTE | UnionCTE) -> list[str]:
        # Dedupe to one row when group_to_grain is set but every output is a
        # plain constant and there is a real source below, e.g.
        # `where cond select 1 as test` over a multi-row table.
        if not isinstance(cte, CTE) or not cte.render_from_clause:
            return []
        if not cte.output_columns:
            return []
        if all(_constant_column(c) for c in cte.output_columns):
            return ["1"]
        return []

    def render_cte_group_by(
        self, cte: CTE | UnionCTE, select_index: dict[str, int]
    ) -> list[str] | None:

        if not cte.group_to_grain:
            return None

        grouping_mode = self._render_grouping_mode(cte, select_index)
        if grouping_mode is not None:
            return grouping_mode

        constant_output_fallback = self._constant_output_group_by_fallback(cte)

        if self.GROUP_MODE == GroupMode.AUTO:
            result = sorted(
                (
                    self.render_concept_sql(c, cte, alias=False)
                    for c in cte.group_concepts
                ),
                key=self.stable_key,
            )
            if not result:
                return constant_output_fallback
            return result

        # Build reverse map from rendered SQL to index for resolving
        # hidden concepts that render identically to visible ones
        rendered_to_index = self._rendered_select_index(cte, select_index)
        seen: set[int] = set()
        indices: list[int] = []
        fallbacks: list[str] = []
        for c in cte.group_concepts:
            sql = self.render_concept_sql(c, cte, alias=False)
            if c.address in select_index:
                idx = select_index[c.address]
                if idx not in seen:
                    seen.add(idx)
                    indices.append(idx)
            else:
                existing_idx = rendered_to_index.get(sql)
                if existing_idx is not None:
                    if existing_idx not in seen:
                        seen.add(existing_idx)
                        indices.append(existing_idx)
                else:
                    fallbacks.append(sql)
        rendered = [str(i) for i in sorted(indices)] + sorted(
            fallbacks, key=self.stable_key
        )
        if not rendered:
            return constant_output_fallback
        return rendered

    def safe_quote(self, name: str) -> str:
        return safe_quote(name, self.QUOTE_CHARACTER)

    def quote(self, name: str) -> str:
        return f"{self.QUOTE_CHARACTER}{name}{self.QUOTE_CHARACTER}"

    def render_join(self, join: Join | UnnestJoin, cte: CTE) -> str | None:
        return render_join_clause(
            join,
            self.QUOTE_CHARACTER,
            self.render_expr,
            cte,
            use_map=self.used_map,
            unnest_mode=self.UNNEST_MODE,
            null_wrapper=self.NULL_WRAPPER,
            sort_key=self.stable_key,
        )

    def _name_ctes(self, ctes: Sequence[CTE | UnionCTE]) -> None:
        self._cte_plans = {cte.name: cte.source.identifier for cte in ctes}
        names = sorted(self._cte_plans, key=len, reverse=True)
        self._cte_names = (
            re.compile(r"\b(" + "|".join(map(re.escape, names)) + r")\b")
            if names
            else None
        )

    def stable_key(self, rendered: str) -> str:
        """Sort key for rendered SQL: each CTE name read as the plan it names.
        A name is drawn from the session's name map, so it follows what earlier
        statements planned; sorting the text itself would too."""
        if self._cte_names is None:
            return rendered
        return self._cte_names.sub(lambda m: self._cte_plans[m.group(1)], rendered)

    def render_cte(self, cte: CTE | UnionCTE, auto_sort: bool = True) -> CompiledCTE:
        if isinstance(cte, UnionCTE):
            operator = self.SET_OPERATOR_MAP.get(cte.operator, cte.operator)
            # A set operation pairs columns by position: as the final select,
            # every arm projects in the union's (output) order.
            if not auto_sort:
                position = {c.address: i for i, c in enumerate(cte.output_columns)}
                for child in cte.internal_ctes:
                    child.output_columns = assume_unique(
                        sorted(
                            child.output_columns,
                            key=lambda c: position.get(c.address, len(position)),
                        )
                    )
            base_statement = f"\n{operator}\n".join(
                [
                    self.render_cte(child, auto_sort=False).statement
                    for child in cte.internal_ctes
                ]
            )
            if ordering := self.render_order_by(cte):
                base_statement += "\nORDER BY " + ",".join(ordering)
            return CompiledCTE(name=cte.name, statement=base_statement)
        elif isinstance(cte, RecursiveCTE):
            base_statement = "\nUNION ALL\n".join(
                [self.render_cte(child, False).statement for child in cte.internal_ctes]
            )
            return CompiledCTE(name=cte.name, statement=base_statement)
        join_derived_addresses = {c.address for c in cte.join_derived_concepts}
        if self.UNNEST_MODE in (
            UnnestMode.CROSS_APPLY,
            UnnestMode.SNOWFLAKE,
            UnnestMode.CROSS_JOIN_UNNEST,
            UnnestMode.PRESTO,
        ):
            # for a cross apply, derivation happens in the join
            # so we only use the alias to select
            select_columns = {
                c.address: self.render_concept_sql(c, cte)
                for c in cte.output_columns
                if c.address not in join_derived_addresses
                and c.address not in cte.hidden_concepts
            }
            derived_prefix = (
                ""
                if self.UNNEST_MODE in (UnnestMode.CROSS_APPLY, UnnestMode.SNOWFLAKE)
                else f"{UNNEST_NAME} as "
            )
            select_columns.update(
                {
                    c.address: f"{derived_prefix}{self.QUOTE_CHARACTER}{c.safe_address}{self.QUOTE_CHARACTER}"
                    for c in cte.join_derived_concepts
                    if c.address not in cte.hidden_concepts
                }
            )
        else:
            # otherwse, assume we are unnesting directly in the select
            select_columns = {
                c.address: self.render_concept_sql(c, cte)
                for c in cte.output_columns
                if c.address not in cte.hidden_concepts
            }
        if auto_sort:
            render_columns = sorted(select_columns.values(), key=self.stable_key)
        else:
            render_columns = list(select_columns.values())
        if not render_columns:
            # a sourceless constant grouping node (e.g. `count(1) by *`) has no
            # output columns; emit a placeholder so the CTE is valid SQL.
            render_columns = ["1 as __constant"]
        lookups = {v: i for i, v in enumerate(render_columns)}
        select_concept_index = {k: lookups[v] + 1 for k, v in select_columns.items()}
        source: str | None = cte.base_name
        if not cte.render_from_clause:
            if len(cte.joins) > 0:
                if cte.join_derived_concepts and self.UNNEST_MODE in (
                    UnnestMode.CROSS_APPLY,
                    UnnestMode.SNOWFLAKE,
                ):
                    source = f"{render_unnest(self.UNNEST_MODE, self.QUOTE_CHARACTER, cte.join_derived_concepts[0], self.render_expr, cte)}"
                elif cte.join_derived_concepts and self.UNNEST_MODE in (
                    UnnestMode.CROSS_JOIN_UNNEST,
                ):
                    source = f"{self.render_expr(cte.join_derived_concepts[0], cte)} as {self.QUOTE_CHARACTER}{UNNEST_NAME}{self.QUOTE_CHARACTER}"
                elif cte.join_derived_concepts and self.UNNEST_MODE in (
                    UnnestMode.PRESTO,
                ):
                    source = f"{self.render_expr(cte.join_derived_concepts[0], cte)} as t({self.QUOTE_CHARACTER}{UNNEST_NAME}{self.QUOTE_CHARACTER})"
                # direct - eg DUCK DB - can be directly selected inline
                elif (
                    cte.join_derived_concepts and self.UNNEST_MODE == UnnestMode.DIRECT
                ):
                    source = None
                else:
                    raise SyntaxError("CTE has joins but no from clause")
            else:
                source = None
        else:
            # Inlined-datasource base is rendered via the consistent
            # source_address / base_*_override path (set by inline), the same
            # path a non-inlined leaf datasource uses for its own FROM.
            addr = cte.source_address
            if isinstance(addr, Address):
                source = self.render_address(addr, cte)
            elif cte.quote_address:
                source = safe_quote(addr, self.QUOTE_CHARACTER)
            else:
                source = addr
            if cte.base_name != cte.base_alias:
                source = f"{source} as {self.QUOTE_CHARACTER}{cte.base_alias}{self.QUOTE_CHARACTER}"
        if not cte.render_from_clause:
            final_joins = []
        else:
            final_joins = cte.joins or []
        placement = cte.condition_placement
        where = placement.where
        having = placement.having
        qualify = placement.qualify
        if qualify is not None and not self.SUPPORTS_QUALIFY:
            raise InvalidSyntaxException(
                "Window functions are not allowed in a `having` clause for this "
                "dialect. Project the window as a column "
                "(`--rank() over (...) as r`) and filter on it instead."
            )

        rendered_where = self.render_expr(where, cte) if where else None
        # Generated semi-join restrictions always belong in WHERE: they probe
        # group keys, which are available before aggregation.
        if isinstance(cte, CTE) and cte.semi_join_filters:
            rendered_semi = [
                self.render_semi_join_filter(cte, semi)
                for semi in cte.semi_join_filters
            ]
            rendered_where = " and ".join(
                ([rendered_where] if rendered_where else []) + rendered_semi
            )
        rendered_qualify = self.render_expr(qualify, cte) if qualify else None
        if having is not None and self.SUPPORTS_ALIAS_IN_HAVING:
            # reference the SELECT alias rather than re-inlining the aggregate.
            # Only valid at the top of the HAVING tree: dialects resolve
            # aliases against the projection only at the outermost comparison
            # operands, not inside nested functions/aggregates/case/etc. A
            # column passed through from a parent keeps its qualified source:
            # its bare alias is also that parent's column name, and ambiguous
            # beside a second parent holding it. A source column of the alias's
            # name binds before the alias, so it is used only where every
            # column in scope is known (`_having_aliases`).
            rendered_having: str | None = self.render_expr(
                having,
                cte,
                materialized_addresses=_having_aliases(cte, select_columns),
            )
        else:
            rendered_having = self.render_expr(having, cte) if having else None

        group_by = self.render_cte_group_by(cte, select_concept_index)
        spec = cte.grouping_sets if isinstance(cte, CTE) else None
        # A group formed from no rows (a grand total, or the `()` set of a
        # rollup/cube) is no row, not one NULL (or 0) row.
        if _aggregates_rows(cte) and (
            not group_by or (spec is not None and spec.has_empty_set)
        ):
            rendered_having = " and ".join(
                ([f"({rendered_having})"] if rendered_having else []) + ["count(*) > 0"]
            )
        logger.debug(f"{LOGGER_PREFIX} {len(final_joins)} joins for cte {cte.name}")
        return CompiledCTE(
            name=cte.name,
            statement=self.render_sql_template(
                select_columns=render_columns,
                base=f"{source}" if source else None,
                limit=cte.limit,
                comment=cte.comment if CONFIG.show_comments else None,
                # some joins may not need to be rendered
                joins=[
                    j
                    for j in [self.render_join(join, cte) for join in final_joins]
                    if j
                ],
                where=rendered_where,
                having=rendered_having,
                qualify=rendered_qualify,
                order_by=self.render_order_by(cte),
                group_by=group_by,
            ),
        )

    def render_sql_template(self, **kwargs: Any) -> str:
        return SQL_TEMPLATE.render(
            recursive_keyword=self.RECURSIVE_KEYWORD,
            quote_cte_names=self.QUOTE_CTE_NAMES,
            limit_top=self.LIMIT_STYLE == "TOP",
            limit_parens=self.LIMIT_PARENTHESIZED,
            **kwargs,
        )

    def generate_ctes(
        self,
        query: ProcessedQuery,
    ) -> list[CompiledCTE]:
        self._name_ctes(query.ctes)
        compiled = [
            self.render_cte(self._expose_inline_unnests(cte)) for cte in query.ctes[:-1]
        ]
        # last CTE needs to respect the user output order
        final = sort_select_output_processed(query.ctes[-1], query)
        if self._hidden_inline_unnests(final):
            assert isinstance(final, CTE)
            return compiled + self._project_over_hidden_unnest(final)
        return compiled + [self.render_cte(final, auto_sort=False)]

    def _hidden_inline_unnests(self, cte: CTE | UnionCTE) -> set[str]:
        """Unnests a DIRECT-mode dialect renders in the SELECT list itself: one
        left off the projection would also drop the rows it expands into."""
        if self.UNNEST_MODE != UnnestMode.DIRECT or not isinstance(cte, CTE):
            return set()
        return {c.address for c in cte.join_derived_concepts} & cte.hidden_concepts

    def _expose_inline_unnests(self, cte: CTE | UnionCTE) -> CTE | UnionCTE:
        hidden = self._hidden_inline_unnests(cte)
        if not hidden:
            return cte
        assert isinstance(cte, CTE)
        return replace(cte, hidden_concepts=cte.hidden_concepts - hidden)

    def _project_over_hidden_unnest(self, cte: CTE) -> list[CompiledCTE]:
        """Render the final CTE with its hidden unnest projected, then select
        the visible columns from it, ordering and limiting by alias."""
        q = self.QUOTE_CHARACTER
        outputs = {c.address: c for c in cte.output_columns}
        items = cte.order_by.items if cte.order_by else []
        keys = [
            (outputs[i.expr.address], i.order)
            for i in items
            if isinstance(i.expr, BuildConcept) and i.expr.address in outputs
        ]
        by_alias = len(keys) == len(items)
        inner = replace(
            cte,
            hidden_concepts=cte.hidden_concepts
            - self._hidden_inline_unnests(cte)
            - ({c.address for c, _ in keys} if by_alias else set()),
            order_by=None if by_alias else cte.order_by,
            limit=None if by_alias else cte.limit,
        )
        name = f'"{cte.name}"' if self.QUOTE_CTE_NAMES else cte.name
        outer = self.render_sql_template(
            select_columns=[
                f"{q}{c.safe_address}{q}"
                for c in cte.output_columns
                if c.address not in cte.hidden_concepts
            ],
            base=name,
            order_by=(
                [self.render_ordering(f"{q}{c.safe_address}{q}", o) for c, o in keys]
                if by_alias and keys
                else None
            ),
            limit=cte.limit if by_alias else None,
        )
        return [
            self.render_cte(inner, auto_sort=False),
            CompiledCTE(name="", statement=outer),
        ]

    def create_show_output(
        self,
        environment: Environment,
        content: ShowCategory,
    ):
        if content == ShowCategory.CONCEPTS:
            output_columns = [
                environment.concepts[
                    DEFAULT_CONCEPTS["concept_address"].address
                ].reference,
                environment.concepts[
                    DEFAULT_CONCEPTS["concept_datatype"].address
                ].reference,
                environment.concepts[
                    DEFAULT_CONCEPTS["concept_description"].address
                ].reference,
            ]
            output_values = [
                {
                    DEFAULT_CONCEPTS["concept_address"].address: (
                        concept.name
                        if concept.namespace == DEFAULT_NAMESPACE
                        else concept.address
                    ),
                    DEFAULT_CONCEPTS["concept_datatype"].address: str(concept.datatype),
                    DEFAULT_CONCEPTS[
                        "concept_description"
                    ].address: concept.metadata.description
                    or "",
                }
                for _, concept in environment.concepts.items()
                if not concept.is_internal
            ]
        else:
            raise NotImplementedError(f"Show category {content} not implemented")
        return ProcessedShowStatement(
            output_columns=output_columns,
            output_values=[ProcessedStaticValueOutput(values=output_values)],
        )

    def _process_create(
        self,
        statement: CreateStatement,
        environment: Environment,
        hooks: list[BaseHook] | None = None,
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        """A create is DDL only; `with data` follows the same DDL with the
        target's own query, so the table is left populated rather than empty.
        `create or replace ... with data` is then the same SQL as `overwrite`."""
        if not statement.populate:
            return [process_create_statement(statement, environment)]
        output: list[PROCESSED_STATEMENT_TYPES] = []
        for persist_statement in create_statement_to_persists(statement, environment):
            if hooks:
                for hook in hooks:
                    hook.process_persist_info(persist_statement)
            output.append(process_persist(environment, persist_statement, hooks=hooks))
        return output

    def generate_queries(
        self,
        environment: Environment,
        statements: Sequence[
            SelectStatement
            | MultiSelectStatement
            | PersistStatement
            | ShowStatement
            | ConceptDeclarationStatement
            | RowsetDerivationStatement
            | ImportStatement
            | RawSQLStatement
            | MergeStatementV2
            | CopyStatement
            | CallStatement
            | ValidateStatement
            | ValidateNaturalStatement
            | NaturalSelectStatement
            | CreateStatement
            | PublishStatement
            | MockStatement
            | ChartStatement
        ],
        hooks: list[BaseHook] | None = None,
    ) -> list[PROCESSED_STATEMENT_TYPES]:
        output: list[PROCESSED_STATEMENT_TYPES] = []
        for statement in statements:
            if isinstance(statement, PersistStatement):
                if hooks:
                    for hook in hooks:
                        hook.process_persist_info(statement)
                persist = process_persist(environment, statement, hooks=hooks)
                self.validate_partition_keys(persist)
                output.append(persist)
            elif isinstance(statement, ChartStatement):
                if hooks:
                    for hook in hooks:
                        for layer in statement.layers:
                            if layer.select is not None:
                                hook.process_select_info(layer.select)
                chart = process_chart(environment, statement, hooks=hooks)
                output.append(chart)
            elif isinstance(statement, CopyStatement):
                if hooks:
                    for hook in hooks:
                        if isinstance(statement.select, ChartStatement):
                            for layer in statement.select.layers:
                                if layer.select is not None:
                                    hook.process_select_info(layer.select)
                        else:
                            hook.process_select_info(statement.select)
                copy = process_copy(environment, statement, hooks=hooks)
                output.append(copy)
            elif isinstance(statement, CallStatement):
                if hooks and statement.select is not None:
                    for hook in hooks:
                        hook.process_select_info(statement.select)
                output.append(process_call(environment, statement, hooks=hooks))
            elif isinstance(statement, SelectStatement):
                if hooks:
                    for hook in hooks:
                        hook.process_select_info(statement)
                output.append(
                    process_query(
                        environment,
                        statement,
                        hooks=hooks,
                        having_alias=self.SUPPORTS_ALIAS_IN_HAVING,
                        supports_full_join=self.SUPPORTS_FULL_JOIN,
                    )
                )
            elif isinstance(statement, MultiSelectStatement):
                if hooks:
                    for hook in hooks:
                        hook.process_multiselect_info(statement)
                output.append(
                    process_query(
                        environment,
                        statement,
                        hooks=hooks,
                        having_alias=self.SUPPORTS_ALIAS_IN_HAVING,
                        supports_full_join=self.SUPPORTS_FULL_JOIN,
                    )
                )
            elif isinstance(statement, RowsetDerivationStatement):
                if hooks:
                    for hook in hooks:
                        hook.process_rowset_info(statement)
            elif isinstance(statement, ShowStatement):

                if isinstance(
                    statement.content,
                    (SelectStatement, MultiSelectStatement, PersistStatement),
                ):
                    target = statement.content
                    output.append(
                        ProcessedShowStatement(
                            output_columns=[
                                environment.concepts[
                                    DEFAULT_CONCEPTS["query_text"].address
                                ].reference
                            ],
                            output_values=[
                                self.generate_queries(  # type: ignore
                                    environment, [target], hooks=hooks
                                )[-1]
                            ],
                        )
                    )
                elif isinstance(statement.content, ShowCategory):
                    output.append(
                        self.create_show_output(environment, statement.content)
                    )
                elif isinstance(statement.content, ValidateStatement):
                    output.append(
                        ProcessedShowStatement(
                            output_columns=[
                                environment.concepts[
                                    DEFAULT_CONCEPTS["label"].address
                                ].reference,
                                environment.concepts[
                                    DEFAULT_CONCEPTS["query_text"].address
                                ].reference,
                                environment.concepts[
                                    DEFAULT_CONCEPTS["expected"].address
                                ].reference,
                            ],
                            output_values=[
                                ProcessedValidateStatement(
                                    scope=statement.content.scope,
                                    targets=statement.content.targets,
                                )
                            ],
                        )
                    )
                elif isinstance(statement.content, ValidateNaturalStatement):
                    processed_expected = process_query(
                        environment,
                        statement.content.expected,
                        hooks=hooks,
                        having_alias=self.SUPPORTS_ALIAS_IN_HAVING,
                        supports_full_join=self.SUPPORTS_FULL_JOIN,
                    )
                    output.append(
                        ProcessedShowStatement(
                            output_columns=[
                                environment.concepts[
                                    DEFAULT_CONCEPTS["label"].address
                                ].reference,
                                environment.concepts[
                                    DEFAULT_CONCEPTS["query_text"].address
                                ].reference,
                                environment.concepts[
                                    DEFAULT_CONCEPTS["expected"].address
                                ].reference,
                            ],
                            output_values=[
                                ProcessedStaticValueOutput(
                                    values=[
                                        {
                                            DEFAULT_CONCEPTS["label"].address: (
                                                statement.content.name or ""
                                            ),
                                            DEFAULT_CONCEPTS["query_text"].address: (
                                                statement.content.query.question
                                            ),
                                            DEFAULT_CONCEPTS["expected"].address: (
                                                self.compile_statement(
                                                    processed_expected
                                                )
                                            ),
                                        }
                                    ]
                                )
                            ],
                        )
                    )
                elif isinstance(statement.content, NaturalSelectStatement):
                    output.append(
                        ProcessedShowStatement(
                            output_columns=[
                                environment.concepts[
                                    DEFAULT_CONCEPTS["query_text"].address
                                ].reference,
                            ],
                            output_values=[
                                ProcessedStaticValueOutput(
                                    values=[
                                        {
                                            DEFAULT_CONCEPTS["query_text"].address: (
                                                statement.content.question
                                            )
                                        }
                                    ]
                                )
                            ],
                        )
                    )
                else:
                    raise NotImplementedError(type(statement.content))
            elif isinstance(statement, RawSQLStatement):
                output.append(ProcessedRawSQLStatement(text=statement.text))
            elif isinstance(statement, ValidateStatement):
                output.append(
                    ProcessedValidateStatement(
                        scope=statement.scope,
                        targets=statement.targets,
                    )
                )
            elif isinstance(statement, ValidateNaturalStatement):
                # Compiling the expected select here IS the free tier: authored
                # answers that fail to build error out at parse/generate time.
                if hooks:
                    for hook in hooks:
                        hook.process_select_info(statement.expected)
                output.append(
                    ProcessedValidateNaturalStatement(
                        question=statement.query.question,
                        expected=process_query(
                            environment,
                            statement.expected,
                            hooks=hooks,
                            having_alias=self.SUPPORTS_ALIAS_IN_HAVING,
                            supports_full_join=self.SUPPORTS_FULL_JOIN,
                        ),
                        name=statement.name,
                        repetitions=statement.repetitions,
                        target=statement.target,
                        comparison=statement.comparison,
                        tags=statement.tags,
                        timeout=statement.timeout,
                    )
                )
            elif isinstance(statement, NaturalSelectStatement):
                output.append(
                    ProcessedNaturalSelectStatement(question=statement.question)
                )
            elif isinstance(statement, MockStatement):
                output.append(
                    ProcessedMockStatement(
                        scope=statement.scope,
                        targets=statement.targets,
                        scale_factor=statement.scale_factor,
                    )
                )
            elif isinstance(statement, CreateStatement):
                output.extend(self._process_create(statement, environment, hooks=hooks))
            elif isinstance(statement, PublishStatement):
                output.append(
                    ProcessedPublishStatement(
                        scope=statement.scope,
                        targets=statement.targets,
                        action=statement.action,
                    )
                )
            elif isinstance(
                statement,
                (
                    ConceptDeclarationStatement,
                    MergeStatementV2,
                    ImportStatement,
                    RowsetDerivationStatement,
                    Datasource,
                    FunctionDeclaration,
                ),
            ):
                continue
            else:
                raise NotImplementedError(type(statement))
        return output

    def validate_partition_keys(self, query: ProcessedQueryPersist) -> None:
        """Reject an append whose partition keys this engine cannot partition on."""
        if query.persist_mode != PersistMode.APPEND:
            return
        # str() rather than .value: a traited key renders through TraitDataType.
        supported = ", ".join(
            sorted(str(x) for x in self.SUPPORTED_PARTITION_KEY_TYPES)
        )
        for key, datatype in zip(query.partition_by, query.partition_types):
            if datatype not in self.SUPPORTED_PARTITION_KEY_TYPES:
                raise ValueError(
                    f"Cannot partition an append to"
                    f" {query.output_to.address.location} by {key}: it is"
                    f" {datatype}, and {type(self).__name__} can partition"
                    f" only on {supported}."
                )

    def generate_partitioned_insert_statements(
        self,
        query: ProcessedQueryPersist,
        recursive: bool,
        compiled_ctes: list[CompiledCTE],
    ) -> list[str]:
        """Replace exactly the partitions this append produces, as staged
        DELETE + INSERT.

        A partitioned append must be idempotent per partition: rerunning one
        slice may not duplicate its rows, and may not touch any other slice.
        Standard SQL has no single statement for that (``INSERT OVERWRITE`` is
        Hive-family only), so the portable form stages the new rows, deletes the
        partition keys they cover, and inserts. Staging (rather than running the
        select twice) is what makes the DELETE and the INSERT agree on the same
        set of keys, and it lets the partition columns be named by the *target's*
        schema, which is the only place their physical names are authoritative.

        An empty select touches nothing: no keys stage, so no slice is cleared.

        Dialects that only differ in how they spell one step override that step
        (SQL Server has no ``CREATE TEMPORARY TABLE ... AS`` and no row-value
        ``IN``); BigQuery overrides the packaging, because its temp tables do
        not outlive the job that declared them. Replacing the *mechanism*
        belongs to the engine rather than here: see ``SupportsNativePersist``,
        which lets a connected API perform the write while this stays the
        renderable form and the fallback.
        """
        target = self.safe_quote(query.output_to.address.location)
        staged = self.quote(self.staging_table_name(query))
        # Rendered with no ``output``: what that keyword means is dialect-specific
        # (postgres' template turns it into a CREATE TABLE AS), so the prefix is
        # attached here rather than handed to the template.
        select = self.render_sql_template(
            recursive=recursive,
            output=None,
            full_select=compiled_ctes[-1].statement + self.render_settings(query),
            ctes=compiled_ctes[:-1],
        )
        return [
            self.render_staging_create(target, staged),
            f"INSERT INTO {staged} {select}",
            self.render_partition_delete(target, staged, query.partition_by),
            f"INSERT INTO {target} SELECT * FROM {staged}",
            self.render_staging_drop(staged),
        ]

    def render_staging_create(self, target: str, staged: str) -> str:
        """An empty table shaped like the target, to stage the new rows in."""
        return f"CREATE TEMPORARY TABLE {staged} AS SELECT * FROM {target} WHERE 1=0"

    def render_staging_drop(self, staged: str) -> str:
        return f"DROP TABLE {staged}"

    def partition_key_match(
        self, left: str, right: str, partition_by: list[str]
    ) -> str:
        """Null-safe equality across every partition key, as a boolean expression.

        Spelled out as ``a = b OR (a IS NULL AND b IS NULL)`` rather than
        ``IS NOT DISTINCT FROM``: the long form is universal, and the operator
        form is missing on older SQLite and inconsistent elsewhere. A NULL slice
        is a real slice (the state format names it ``__NULL__``), so plain ``=``
        (or a row-value ``IN``, which has the same hole) would leave it behind to
        re-append on every run."""
        return " AND ".join(
            f"({left}.{self.quote(key)} = {right}.{self.quote(key)}"
            f" OR ({left}.{self.quote(key)} IS NULL"
            f" AND {right}.{self.quote(key)} IS NULL))"
            for key in partition_by
        )

    def render_partition_delete(
        self, target: str, staged: str, partition_by: list[str]
    ) -> str:
        """Clear exactly the partition keys the staged rows cover.

        A correlated ``EXISTS`` rather than a row-value ``IN`` so the match can
        be null-safe (see :meth:`partition_key_match`) and so multi-key
        partitioning works on engines without row-value ``IN``. MySQL forbids
        referencing the delete target in a subquery and overrides this with the
        multi-table ``DELETE ... FROM ... JOIN`` form."""
        matches = self.partition_key_match(staged, target, partition_by)
        return (
            f"DELETE FROM {target} WHERE EXISTS"
            f" (SELECT 1 FROM {staged} WHERE {matches})"
        )

    def staged_table_location(self, location: str, token: str) -> str:
        """Where an audited build lands before it is published: a permanent
        table beside the target, so the swap stays within one schema."""
        head, dot, table = location.rpartition(".")
        return f"{head}{dot}{table}_trilogy_stage_{token}"

    def render_empty_copy(self, target: str, staged: str) -> list[str]:
        """Statements that create ``staged`` as a permanent, empty table shaped
        like ``target`` (unquoted locations): where an audited append lands
        its new rows. Unlike ``render_staging_create`` it must outlive the
        statement, since the rows are merged twice (clone, then target)."""
        target, staged = self.safe_quote(target), self.safe_quote(staged)
        return [f"CREATE TABLE {staged} AS SELECT * FROM {target} WHERE 1=0"]

    def render_table_clone(self, target: str, staged: str) -> list[str]:
        """Statements that make ``staged`` a full copy of ``target``, rows and
        shape, for an append to be applied to before it is audited. Both are
        unquoted locations."""
        copy = f"INSERT INTO {self.safe_quote(staged)} SELECT * FROM {self.safe_quote(target)}"
        return [*self.render_empty_copy(target, staged), copy]

    def render_partition_merge(
        self, target: str, rows: str, partition_by: list[str]
    ) -> list[str]:
        """Replace in ``target`` exactly the slices ``rows`` covers (unquoted
        locations): the publish step of an audited partitioned append, the
        same delete-and-insert the unaudited path stages through a temp table.
        Runs inside the executor's write transaction where the engine has
        one, so a slice another writer published meanwhile is kept."""
        target, rows = self.safe_quote(target), self.safe_quote(rows)
        return [
            self.render_partition_delete(target, rows, partition_by),
            f"INSERT INTO {target} SELECT * FROM {rows}",
        ]

    def render_table_swap(self, target: str, staged: str, replace: bool) -> list[str]:
        """Statements that publish ``staged`` as ``target`` (unquoted locations).

        ``replace`` is False for a plain ``create``, which must still fail when
        the target exists. The portable form is a drop and a rename, which is
        not atomic; dialects with a swap, exchange or clone override it. The
        new name is qualified like the old one: Trino resolves a bare name
        against the session schema, not the table's.

        Whole-table by design: it publishes an overwrite, or an unpartitioned
        append. A partitioned append publishes through
        ``render_partition_merge`` instead, so that only its own slices move."""
        rename = (
            f"ALTER TABLE {self.safe_quote(staged)} RENAME TO {self.safe_quote(target)}"
        )
        if not replace:
            return [rename]
        return [self.render_drop_table(target), rename]

    def render_drop_table(self, location: str) -> str:
        return f"DROP TABLE IF EXISTS {self.safe_quote(location)}"

    def staging_table_name(self, query: ProcessedQueryPersist) -> str:
        """Name of the temp table a partitioned append stages through.

        Temp tables are connection-local, so concurrent per-partition writers
        never collide on it; the target name is folded in only to keep the
        statements readable in a debug log."""
        base = re.sub(r"\W+", "_", query.output_to.address.location)
        return f"_trilogy_stage_{base}"

    def generate_partitioned_insert(
        self,
        query: ProcessedQueryPersist,
        recursive: bool,
        compiled_ctes: list[CompiledCTE],
    ) -> str:
        return ";\n".join(
            self.generate_partitioned_insert_statements(query, recursive, compiled_ctes)
        )

    def render_partition_clause(self, target: CreateTableInfo) -> str:
        """The dialect's physical partitioning DDL for a create.

        Overridden where an engine can declare partitioning in a bare CREATE:
        BigQuery (``PARTITION BY``) and Presto/Trino (``partitioned_by`` table
        property). Everywhere else the default logs and skips, because emitting
        a partition clause would either be rejected or be actively harmful:

        - **DuckDB, SQLite**: no table partitioning at all. (DuckDB partitions
          *files*; that rides on ``Address.partition_columns``, not here.)
        - **Postgres, MySQL, SQL Server**: declarative partitioning exists but
          a partitioned parent is unusable until its child partitions/boundaries
          exist: Postgres rejects an insert with "no partition of relation found
          for row", MySQL RANGE needs explicit ``VALUES LESS THAN``, SQL Server
          needs a partition function and scheme created first. Emitting the
          parent clause alone would turn a working table into one that refuses
          every write. Doing it properly means creating each slice's partition
          as it is first written, which per-partition state has the information
          to drive, but which is a feature, not a render change.
        - **Snowflake**: no declarative partitioning; ``CLUSTER BY`` is the
          pruning analogue but it is clustering, not partitioning, and automatic
          reclustering bills credits. Not something to opt a user into silently.

        A logical ``partition by`` still does real work on every dialect: it
        drives per-partition state, expected-slice discovery, and per-slice
        replacement on write."""
        if target.partition_keys:
            logger.warning(
                "%s %s declares partition keys (%s), but %s cannot express "
                "partitioning in CREATE TABLE; creating an unpartitioned table",
                LOGGER_PREFIX,
                target.name,
                ", ".join(target.partition_keys),
                type(self).__name__,
            )
        return ""

    def render_column_type(self, column: ColumnInfo, target: CreateTableInfo) -> str:
        return self.render_expr(column.type)

    def compile_create_table_statements(
        self, target: CreateTableInfo, create_mode: CreateMode
    ) -> list[str]:
        """DDL for one target, split into individually executable statements.
        Dialects without a native CREATE OR REPLACE emit a separate DROP."""
        type_map = {}
        description_map = {}
        for c in target.columns:
            type_map[c.name] = self.render_column_type(c, target)
            description_map[c.name] = (
                self.render_string_literal(c.description) if c.description else ""
            )
        return [
            self.CREATE_TABLE_SQL_TEMPLATE.render(
                create_mode=create_mode.value,
                name=self.safe_quote(target.name),
                columns=target.columns,
                type_map=type_map,
                description_map=description_map,
                partition_clause=self.render_partition_clause(target),
            )
        ]

    def compile_create_table_statement(
        self, target: CreateTableInfo, create_mode: CreateMode
    ) -> str:
        return "\n".join(self.compile_create_table_statements(target, create_mode))

    def compile_statement(
        self,
        query: PROCESSED_STATEMENT_TYPES,
    ) -> str:
        if isinstance(query, ProcessedShowStatement):
            return ";\n".join(
                [
                    f"{self.EXPLAIN_KEYWORD} {self.compile_statement(x)}"
                    for x in query.output_values
                    if isinstance(x, (ProcessedQuery, ProcessedCopyStatement))
                ]
            )
        elif isinstance(query, ProcessedRawSQLStatement):
            return query.text

        elif isinstance(query, ProcessedValidateStatement):
            return "--Trilogy validate statements do not have a generic SQL representation;\nselect 1;"
        elif isinstance(query, ProcessedValidateNaturalStatement):
            return (
                "--Trilogy natural-query validation executes via trilogy "
                "unit/integration --include-type agent;\nselect 1;"
            )
        elif isinstance(query, ProcessedNaturalSelectStatement):
            return (
                "--Trilogy natural selects are answered by an agent at execution "
                "time and have no static SQL representation;\nselect 1;"
            )
        elif isinstance(query, ProcessedMockStatement):
            return "--Trilogy mock statements do not have a generic SQL representation;\nselect 1;"
        elif isinstance(query, ProcessedPublishStatement):
            return "--Trilogy publish statements do not have a generic SQL representation;\nselect 1;"
        elif isinstance(query, ProcessedCreateStatement):

            text = []
            for target in query.targets:
                text.append(
                    self.compile_create_table_statement(target, query.create_mode)
                )
            return "\n".join(text)
        elif isinstance(query, ProcessedChartStatement):
            return ";\n".join(
                self.compile_statement(layer.query)
                for layer in query.layers
                if layer.query is not None
            )
        elif isinstance(query, ProcessedChartCopyStatement):
            return self.compile_statement(query.chart)
        elif isinstance(query, ProcessedCallStatement):
            if query.query is not None:
                return (
                    "--Trilogy call statements run a script at execution time; "
                    f"argument select:\n{self.compile_statement(query.query)}"
                )
            return (
                "--Trilogy call statements do not have a SQL representation;\nselect 1;"
            )

        output = None
        if isinstance(query, ProcessedQueryPersist):
            if query.persist_mode == PersistMode.OVERWRITE:
                output = self._persist_overwrite_prefix(query)
            elif query.persist_mode == PersistMode.APPEND:
                if query.partition_by:
                    return self.generate_partitioned_insert(
                        query,
                        any(isinstance(x, RecursiveCTE) for x in query.ctes),
                        self.generate_ctes(query),
                    )
                else:
                    output = self._persist_insert_prefix(query)
            else:
                raise NotImplementedError(
                    f"Persist mode {query.persist_mode} not implemented"
                )

        return self._render_query(query, output)

    def _persist_overwrite_prefix(self, query: ProcessedQueryPersist) -> str:
        """What precedes the select in the one-string form of an OVERWRITE:
        the target's DDL, then the INSERT the select feeds."""
        info = datasource_to_create_table_info(query.datasource)
        ddl = self.compile_create_table_statement(info, query.create_mode)
        return f"{ddl} {self._persist_insert_prefix(query)}"

    def compile_overwrite_statements(self, query: ProcessedQueryPersist) -> list[str]:
        """An OVERWRITE as separately runnable statements: DDL, then INSERT.

        The executor runs these inside one implicit transaction and rolls it
        back on failure, which is what makes the pair atomic on engines with
        transactional DDL. An engine without one overrides this with a single
        statement instead (see BigQuery)."""
        info = datasource_to_create_table_info(query.datasource)
        return [
            *self.compile_create_table_statements(info, query.create_mode),
            self._render_query(query, self._persist_insert_prefix(query)),
        ]

    def _persist_insert_prefix(
        self, query: ProcessedQueryPersist, location: str | None = None
    ) -> str:
        return (
            "INSERT INTO "
            f"{self.safe_quote(location or query.output_to.address.location)} "
        )

    def render_insert_into(self, query: ProcessedQueryPersist, location: str) -> str:
        """The persist's select, written into ``location`` by positional INSERT.

        For a writer that performs the write through an engine API rather than
        by running SQL (see ``SupportsNativePersist``): it still needs the
        rows landed somewhere it can move them from, and the dialect remains
        the only thing that renders a select.

        It is an INSERT and not a bare select handed to an engine's
        destination-table setting, because a select's output columns are named
        after its *concepts* (``events_created_at_date``) while a datasource
        declares its own (``date``): a destination write would name the staged
        columns after the concepts and no longer match the target at all.

        ``INSERT INTO t <select>`` carries no column list, here or in
        ``_persist_insert_prefix``: the mapping from select to table is
        positional."""
        return self._render_query(query, self._persist_insert_prefix(query, location))

    def compile_statements(self, query: PROCESSED_STATEMENT_TYPES) -> list[str]:
        """The same SQL as ``compile_statement``, split into statements that can
        be run one per driver call. Some drivers (sqlite3) reject a multi-statement
        execute, so writers must issue a persist's DDL and INSERT separately."""
        if isinstance(query, ProcessedCreateStatement):
            return [
                statement
                for target in query.targets
                for statement in self.compile_create_table_statements(
                    target, query.create_mode
                )
            ]
        if isinstance(query, ProcessedQueryPersist):
            if query.persist_mode == PersistMode.OVERWRITE:
                return self.compile_overwrite_statements(query)
            if query.persist_mode == PersistMode.APPEND and query.partition_by:
                return self.generate_partitioned_insert_statements(
                    query,
                    any(isinstance(x, RecursiveCTE) for x in query.ctes),
                    self.generate_ctes(query),
                )
        return [self.compile_statement(query)]

    def render_settings(self, query: ProcessedQuery) -> str:
        """Engine settings a statement needs for its rows to mean what the
        query says, appended after its final select."""
        return ""

    def _render_query(self, query, output: str | None) -> str:
        recursive = any(isinstance(x, RecursiveCTE) for x in query.ctes)
        compiled_ctes = self.generate_ctes(query)
        final = self.render_sql_template(
            recursive=recursive,
            output=output,
            full_select=compiled_ctes[-1].statement + self.render_settings(query),
            ctes=compiled_ctes[:-1],
        )

        if CONFIG.strict_mode and BASE_INVALID in final:
            # Surface the embedded reason(s) (e.g. "Missing source CTE for x.y")
            # so the failure names the unsourceable reference instead of dumping
            # the whole query with a generic message.
            reasons = extract_invalid_reference_reasons(final)
            detail = "; ".join(reasons) if reasons else "an unresolved reference"
            raise ValueError(
                f"Could not render the query: {detail}. A planned reference has no "
                "backing source CTE -- typically an unsupported cross-rowset or "
                "membership shape the planner could not wire. Review the rowset/join "
                "structure (or file an issue if the query looks valid).\n\n"
                f"Full SQL with sentinel(s):\n{final}"
            )
        logger.info(f"{LOGGER_PREFIX} Compiled query: {final}")
        return final

    def compile_without_limit(self, query: ProcessedQuery) -> str:
        """Re-render the query SQL with its output LIMIT removed, structurally
        (clear the output CTE's limit and recompile), never by editing the SQL
        text. The output LIMIT lives on the final CTE (``query.ctes[-1]``, also
        ``query.base``); inner-CTE limits (e.g. a rowset's own limit) are
        deliberately preserved."""
        if not query.ctes or query.ctes[-1].limit is None:
            return self.compile_statement(replace(query, limit=None))
        new_last = replace(query.ctes[-1], limit=None)
        unlimited = replace(
            query,
            ctes=[*query.ctes[:-1], new_last],
            limit=None,
            base=new_last if query.base is query.ctes[-1] else query.base,
        )
        return self.compile_statement(unlimited)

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

    def compile_statement_with_params(
        self,
        query: PROCESSED_STATEMENT_TYPES,
    ) -> tuple[str, dict[str, Any]]:
        """Return (sql, parameters) where sql contains :name placeholders and
        parameters maps name -> value (keys without the leading colon).

        Returns ({}, ) as the second element when rendering.parameters is False
        or the statement type carries no parameters.
        """
        import re

        sql = self.compile_statement(query)
        if not self.rendering.parameters or not isinstance(query, ProcessedQuery):
            return sql, {}
        param_keys = re.findall(r"(?<!:):([a-zA-Z_][a-zA-Z0-9_]*)", sql)
        return sql, {
            k: query.parameters[k] for k in param_keys if k in query.parameters
        }
