from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.casts import (
    text_to_bool,
    text_to_decimal,
    text_to_float,
    text_to_instant,
    text_to_int,
)
from trilogy.core.constants import (
    ALL_ROWS_ADDRESS,
    GRAIN_NULL_SENTINEL,
    GRAIN_SEPARATOR,
)
from trilogy.core.construction.concepts import arbitrary_to_concept
from trilogy.core.enums import (
    NUMBERING_WINDOW_TYPES,
    AggregateGroupingMode,
    ComparisonOperator,
    FunctionType,
    Ordering,
    WindowType,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptArgs,
    ConceptRef,
    ReferenceReplaceable,
    UndefinedConcept,
    UndefinedConceptFull,
)
from trilogy.core.models.author.conditions import Comparison, WhereClause
from trilogy.core.models.author.expressions import ArgBinding
from trilogy.core.models.author.functions import (
    AggregateGrouping,
    AggregateWrapper,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
    WindowItem,
    WindowItemOrder,
    WindowItemOver,
)
from trilogy.core.models.author.lineage import SubselectItem
from trilogy.core.models.author.membership import like_or_equality
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    MapType,
    NumericType,
    TraitDataType,
    arg_to_datatype,
    is_map,
)
from trilogy.parsing.v2.rules.conditional_rules import negate_two_valued
from trilogy.parsing.v2.rules_context import (
    HydrateFunction,
    NodeHydrator,
    RuleContext,
    core_meta,
    fail,
    hydrated_children,
)
from trilogy.parsing.v2.syntax import SyntaxNode, SyntaxNodeKind

SIMPLE_FUNCTION_DISPATCH: dict[SyntaxNodeKind, FunctionType] = {
    # string
    SyntaxNodeKind.UPPER: FunctionType.UPPER,
    SyntaxNodeKind.FLOWER: FunctionType.LOWER,
    SyntaxNodeKind.FSPLIT: FunctionType.SPLIT,
    SyntaxNodeKind.FSTRPOS: FunctionType.STRPOS,
    SyntaxNodeKind.FSUBSTRING: FunctionType.SUBSTRING,
    SyntaxNodeKind.FCONTAINS: FunctionType.CONTAINS,
    SyntaxNodeKind.FTRIM: FunctionType.TRIM,
    SyntaxNodeKind.FLTRIM: FunctionType.LTRIM,
    SyntaxNodeKind.FRTRIM: FunctionType.RTRIM,
    SyntaxNodeKind.FREPLACE: FunctionType.REPLACE,
    SyntaxNodeKind.FREGEXP_CONTAINS: FunctionType.REGEXP_CONTAINS,
    SyntaxNodeKind.FREGEXP_REPLACE: FunctionType.REGEXP_REPLACE,
    SyntaxNodeKind.FHASH: FunctionType.HASH,
    SyntaxNodeKind.FHEX: FunctionType.HEX,
    SyntaxNodeKind.LEN: FunctionType.LENGTH,
    SyntaxNodeKind.CONCAT: FunctionType.CONCAT,
    SyntaxNodeKind.CONCAT_WS: FunctionType.CONCAT_WS,
    SyntaxNodeKind.FCOALESCE: FunctionType.COALESCE,
    SyntaxNodeKind.FGREATEST: FunctionType.GREATEST,
    SyntaxNodeKind.FLEAST: FunctionType.LEAST,
    SyntaxNodeKind.FNULLIF: FunctionType.NULLIF,
    SyntaxNodeKind.FRECURSE_EDGE: FunctionType.RECURSE_EDGE,
    SyntaxNodeKind.UNION: FunctionType.UNION,
    # math
    SyntaxNodeKind.FADD: FunctionType.ADD,
    SyntaxNodeKind.FSUB: FunctionType.SUBTRACT,
    SyntaxNodeKind.FMUL: FunctionType.MULTIPLY,
    SyntaxNodeKind.FDIV: FunctionType.DIVIDE,
    SyntaxNodeKind.FMOD: FunctionType.MOD,
    SyntaxNodeKind.FBIT_AND: FunctionType.BIT_AND,
    SyntaxNodeKind.FBIT_OR: FunctionType.BIT_OR,
    SyntaxNodeKind.FBIT_XOR: FunctionType.BIT_XOR,
    SyntaxNodeKind.FBIT_SHIFT_LEFT: FunctionType.BIT_SHIFT_LEFT,
    SyntaxNodeKind.FBIT_SHIFT_RIGHT: FunctionType.BIT_SHIFT_RIGHT,
    SyntaxNodeKind.FFLOOR: FunctionType.FLOOR,
    SyntaxNodeKind.FCEIL: FunctionType.CEIL,
    SyntaxNodeKind.FABS: FunctionType.ABS,
    SyntaxNodeKind.FPRIOR: FunctionType.PRIOR,
    SyntaxNodeKind.FSQRT: FunctionType.SQRT,
    SyntaxNodeKind.FRANDOM: FunctionType.RANDOM,
    # date
    SyntaxNodeKind.FDATE: FunctionType.DATE,
    SyntaxNodeKind.FDATETIME: FunctionType.DATETIME,
    SyntaxNodeKind.FTIMESTAMP: FunctionType.TIMESTAMP,
    SyntaxNodeKind.FSECOND: FunctionType.SECOND,
    SyntaxNodeKind.FMINUTE: FunctionType.MINUTE,
    SyntaxNodeKind.FHOUR: FunctionType.HOUR,
    SyntaxNodeKind.FDAY: FunctionType.DAY,
    SyntaxNodeKind.FDAY_NAME: FunctionType.DAY_NAME,
    SyntaxNodeKind.FDAY_OF_WEEK: FunctionType.DAY_OF_WEEK,
    SyntaxNodeKind.FWEEK: FunctionType.WEEK,
    SyntaxNodeKind.FMONTH: FunctionType.MONTH,
    SyntaxNodeKind.FMONTH_NAME: FunctionType.MONTH_NAME,
    SyntaxNodeKind.FFORMAT_TIME: FunctionType.FORMAT_TIME,
    SyntaxNodeKind.FPARSE_TIME: FunctionType.PARSE_TIME,
    SyntaxNodeKind.FQUARTER: FunctionType.QUARTER,
    SyntaxNodeKind.FYEAR: FunctionType.YEAR,
    SyntaxNodeKind.FDATE_TRUNC: FunctionType.DATE_TRUNCATE,
    SyntaxNodeKind.FDATE_PART: FunctionType.DATE_PART,
    SyntaxNodeKind.FDATE_ADD: FunctionType.DATE_ADD,
    SyntaxNodeKind.FDATE_SUB: FunctionType.DATE_SUB,
    SyntaxNodeKind.FDATE_DIFF: FunctionType.DATE_DIFF,
    SyntaxNodeKind.FDATE_SPINE: FunctionType.DATE_SPINE,
    # array
    SyntaxNodeKind.FARRAY_SUM: FunctionType.ARRAY_SUM,
    SyntaxNodeKind.FARRAY_DISTINCT: FunctionType.ARRAY_DISTINCT,
    SyntaxNodeKind.FARRAY_TO_STRING: FunctionType.ARRAY_TO_STRING,
    SyntaxNodeKind.FGENERATE_ARRAY: FunctionType.GENERATE_ARRAY,
    # map
    SyntaxNodeKind.FMAP_KEYS: FunctionType.MAP_KEYS,
    SyntaxNodeKind.FMAP_VALUES: FunctionType.MAP_VALUES,
    # geo
    SyntaxNodeKind.FGEO_FROM_TEXT: FunctionType.GEO_FROM_TEXT,
    SyntaxNodeKind.FGEO_POINT: FunctionType.GEO_POINT,
    SyntaxNodeKind.FGEO_DISTANCE: FunctionType.GEO_DISTANCE,
    SyntaxNodeKind.FGEO_CONTAINS: FunctionType.GEO_CONTAINS,
    SyntaxNodeKind.FGEO_X: FunctionType.GEO_X,
    SyntaxNodeKind.FGEO_Y: FunctionType.GEO_Y,
    SyntaxNodeKind.FGEO_CENTROID: FunctionType.GEO_CENTROID,
    SyntaxNodeKind.FGEO_TRANSFORM: FunctionType.GEO_TRANSFORM,
    # misc
    SyntaxNodeKind.UNNEST: FunctionType.UNNEST,
    SyntaxNodeKind.FBOOL: FunctionType.BOOL,
}

AGGREGATE_DISPATCH: dict[SyntaxNodeKind, FunctionType] = {
    SyntaxNodeKind.COUNT: FunctionType.COUNT,
    SyntaxNodeKind.COUNT_DISTINCT: FunctionType.COUNT_DISTINCT,
    SyntaxNodeKind.GROUPING: FunctionType.GROUPING,
    SyntaxNodeKind.GROUPING_ID: FunctionType.GROUPING_ID,
    SyntaxNodeKind.SUM: FunctionType.SUM,
    SyntaxNodeKind.AVG: FunctionType.AVG,
    SyntaxNodeKind.STDDEV: FunctionType.STDDEV,
    SyntaxNodeKind.VARIANCE: FunctionType.VARIANCE,
    SyntaxNodeKind.MAX: FunctionType.MAX,
    SyntaxNodeKind.MIN: FunctionType.MIN,
    SyntaxNodeKind.ARRAY_AGG: FunctionType.ARRAY_AGG,
    SyntaxNodeKind.BOOL_AND: FunctionType.BOOL_AND,
    SyntaxNodeKind.BOOL_OR: FunctionType.BOOL_OR,
    SyntaxNodeKind.ANY: FunctionType.ANY,
}

WINDOW_TO_AGGREGATE_MAP: dict[WindowType, FunctionType] = {
    WindowType.SUM: FunctionType.SUM,
    WindowType.AVG: FunctionType.AVG,
    WindowType.COUNT: FunctionType.COUNT,
    WindowType.COUNT_DISTINCT: FunctionType.COUNT_DISTINCT,
    WindowType.MAX: FunctionType.MAX,
    WindowType.MIN: FunctionType.MIN,
}

AGGREGATE_TO_WINDOW_MAP: dict[FunctionType, WindowType] = {
    v: k for k, v in WINDOW_TO_AGGREGATE_MAP.items()
}


def _expr_to_boolean(root: Any, context: RuleContext) -> Any:
    if not isinstance(root, Comparison):
        from trilogy.core.models.author.conditions import Between, Conditional

        if isinstance(root, (Conditional, Between)):
            return root
        return context.function_factory.bare_condition(root)
    return root


def fgrain(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    """``grain(a, b, ...)`` - a hash of the key tuple, at the tuple's grain.

    Desugars to ``hash(concat_ws(sep, coalesce(cast(a as string), sentinel), ...))``
    so every dialect's own spelling of those primitives is inherited. Two properties
    are load-bearing: the hash is TOTAL (a NULL member still yields a value, so
    ``count()`` never skips a combination) and INJECTIVE (so ``count(grain(...))``
    equals ``count_distinct(grain(...))``). Counting the combinations then falls out
    of the standard rule that an aggregate's population is the distinct grain of its
    arguments - no planner support is needed. Every argument is referenced in the
    emitted SQL, which is what keeps the tuple columns from being pruned out of the
    GROUP BY that does the deduping. A single key is accepted and runs the same
    pipeline, so ``count(grain(x))`` counts null-bearing rows uniformly.
    """
    args = hydrated_children(node, hydrate)
    if not args:
        raise fail(node, "grain() needs at least one key - grain(a).")
    return grain_hash(args, context.function_factory)


def grain_hash(args: list[Any], factory: Any) -> Function:
    """The grain() desugar core (see ``fgrain``), shared with multi-arg
    ``count_distinct`` which counts distinct combinations through it."""
    parts: list[Any] = [GRAIN_SEPARATOR]
    for arg in args:
        as_string = factory.create_function([arg, DataType.STRING], FunctionType.CAST)
        parts.append(
            factory.create_function(
                [as_string, GRAIN_NULL_SENTINEL], FunctionType.COALESCE
            )
        )
    joined = factory.create_function(parts, FunctionType.CONCAT_WS)
    return factory.create_function([joined, "md5"], FunctionType.HASH)


# --- Table-driven simple function handler ---


def simple_function(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    ft = SIMPLE_FUNCTION_DISPATCH[node.kind]  # type: ignore
    return context.function_factory.create_function(args, ft)


def like_comparison(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Comparison:
    """``X LIKE 'y'`` / ``X ILIKE 'y'`` are binary boolean predicates — emit
    them as ``Comparison`` so they slot into the proof / pushdown / unwrap
    machinery the same way other null-propagating comparisons do."""
    args = hydrated_children(node, hydrate)
    operator = (
        ComparisonOperator.ILIKE
        if node.kind == SyntaxNodeKind.ILIKE
        else ComparisonOperator.LIKE
    )
    return like_or_equality(args[0], args[1], operator)


# --- Aggregate handlers ---


def generic_aggregate(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    ft = AGGREGATE_DISPATCH[node.kind]  # type: ignore
    if ft == FunctionType.COUNT_DISTINCT and len(args) > 1:
        # SQL-habit `count_distinct(a, b)` / `count(distinct a, b)`: distinct
        # combinations, desugared through grain() like `count(grain(a, b))`.
        # Note grain() is total over NULLs, so unlike SQL's COUNT(DISTINCT a, b)
        # a combination with a missing member still counts.
        args = [grain_hash(args, context.function_factory)]
    elif ft == FunctionType.COUNT and len(args) == 1 and _is_distinct(args[0]):
        # `count(distinct(x))` is the canonical spelling of `count_distinct(x)`.
        ft, args = FunctionType.COUNT_DISTINCT, [args[0].arguments[0]]
    return context.function_factory.create_function(args, ft)


def _is_distinct(arg: Any) -> bool:
    return (
        isinstance(arg, Function)
        and arg.operator == FunctionType.GROUP
        and len(arg.arguments) == 2
        and arg.arguments[0] == arg.arguments[1]
    )


def aggregate_functions(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> AggregateWrapper:
    args = hydrated_children(node, hydrate)
    if len(args) == 2:
        return AggregateWrapper(function=args[0], by=args[1])
    return AggregateWrapper(function=args[0])


def aggregate_over(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Any:
    args = hydrated_children(node, hydrate)
    return args[0]


def _materialize_grouping_keys(
    items: list[Any], context: RuleContext, node: SyntaxNode
) -> list[Any]:
    """Resolve a parsed expression list of grouping keys to concept refs,
    promoting non-concept entries (casts, arithmetic, function calls) to virtual
    concepts — mirrors ``aggregate_paren_by`` so `by rollup (substring(x,1,2))`
    works the same as a paren `by`."""
    refs: list[Any] = []
    for item in items:
        if isinstance(item, ConceptRef):
            refs.append(context.concepts.require(item.address).reference)
        elif isinstance(item, Concept):
            refs.append(item.reference)
        elif isinstance(item, str):
            refs.append(context.concepts.require(item).reference)
        else:
            virt = arbitrary_to_concept(item, environment=context.environment)
            context.add_virtual_concept(virt, meta=core_meta(node.meta))
            refs.append(virt.reference)
    return refs


def grouping_spec(
    mode: AggregateGroupingMode,
    key_lists: list[list[Any]],
    context: RuleContext,
    node: SyntaxNode,
) -> AggregateGrouping:
    """The spec of a rollup/cube (one key list) or of grouping sets (one list
    per set)."""
    sets = [_materialize_grouping_keys(keys, context, node) for keys in key_lists]
    if mode != AggregateGroupingMode.GROUPING_SETS:
        return AggregateGrouping(mode=mode, by=sets[0] if sets else [])
    by: list[Any] = []
    seen: set[str] = set()
    for group in sets:
        for item in group:
            if item.address in seen:
                continue
            seen.add(item.address)
            by.append(item)
    return AggregateGrouping(mode=mode, by=by, grouping_sets=sets)


def grouping_set(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[Any]:
    args = hydrated_children(node, hydrate)
    if not args:
        return []
    return args[0]


_GROUPING_CALLS = {
    SyntaxNodeKind.SELECT_ROLLUP: "rollup((select ...), k1, k2)",
    SyntaxNodeKind.SELECT_CUBE: "cube((select ...), k1, k2)",
    SyntaxNodeKind.SELECT_GROUPING_SETS: "grouping_sets((select ...), (k1, k2), (k1), ())",
}


def select_grouping(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> AggregateGrouping:
    """The removed `by rollup|cube|grouping sets (...)` select clause still
    parses, to say what replaced it."""
    call = _GROUPING_CALLS[node.child_nodes()[0].kind]  # type: ignore[index]
    raise fail(
        node,
        "`by rollup|cube|grouping sets (...)` is no longer a select clause. "
        f"Wrap the select in a call and move the keys after it: `select *{call} "
        "having ... order by ... limit ...;` runs it (`*` spreads its columns "
        f"into the result), and `with r as {call};` names it to read as "
        "`r.<column>`.",
    )


def aggregate_all(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[ConceptRef]:
    return [
        ConceptRef(
            address=ALL_ROWS_ADDRESS,
            datatype=DataType.INTEGER,
        )
    ]


def aggregate_by(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    base = args[0]
    b_concept = str(base).split(" ")[-1]
    fargs = [context.concepts.require(a) for a in [b_concept] + args[1:]]
    return context.function_factory.create_function(fargs, FunctionType.GROUP)


def fgroup(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    if len(args) == 2:
        fargs = [args[0]] + list(args[1])
    else:
        fargs = [args[0]]
    return context.function_factory.create_function(fargs, FunctionType.GROUP)


def fdistinct(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    operand = hydrated_children(node, hydrate)[0]
    return context.function_factory.create_function(
        [operand, operand], FunctionType.GROUP
    )


def over_list(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[Any]:
    return hydrated_children(node, hydrate)


def over_component(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> ConceptRef:
    args = hydrated_children(node, hydrate)
    addr = str(args[0]).lstrip(",").strip()
    if "." not in addr and context.environment.namespace == DEFAULT_NAMESPACE:
        addr = f"{DEFAULT_NAMESPACE}.{addr}"
    mapping = context.concepts.require(addr)
    return ConceptRef(address=mapping.address, datatype=mapping.output_datatype)


def expr_over_list(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[Any]:
    """Hydrate a paren-bounded over list of arbitrary expressions. Returns
    the raw items; the build phase materializes anything that isn't already
    a concept reference into a factory-local concept (no environment mutation
    at parse time)."""
    return hydrated_children(node, hydrate)


def aggregate_paren_by(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[Any]:
    """``sum(x) by (expr, …)`` — paren-wrapped expression list. Unlike windows'
    ``partition by``, an aggregate's grain is the materialized expression
    itself, so we promote non-concept entries to virtual concept refs here.
    The build phase's ``instantiate_concept`` will produce concepts with the
    same deterministic addresses."""
    args = hydrated_children(node, hydrate)
    items = args[0] if args else []
    refs: list[Any] = []
    for item in items:
        if isinstance(item, ConceptRef):
            refs.append(context.concepts.require(item.address).reference)
        elif isinstance(item, Concept):
            refs.append(item.reference)
        elif isinstance(item, str):
            refs.append(context.concepts.require(item).reference)
        else:
            virt = arbitrary_to_concept(item, environment=context.environment)
            context.add_virtual_concept(virt, meta=core_meta(node.meta))
            refs.append(virt.reference)
    return refs


# --- Special function handlers ---


def fround(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    return _with_default(context, args, 2, 0, FunctionType.ROUND)


def flog(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    return _with_default(context, args, 2, 10, FunctionType.LOG)


def fregexp_extract(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    # -1 is the sentinel for "auto-detect capture group" used by dialect render
    return _with_default(context, args, 3, -1, FunctionType.REGEXP_EXTRACT)


def farray_sort(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    return _with_default(context, args, 2, Ordering.ASCENDING, FunctionType.ARRAY_SORT)


def _with_default(
    context: RuleContext,
    args: list[Any],
    arity: int,
    default: Any,
    operator: FunctionType,
) -> Function:
    """`operator` over `args`, its omitted last argument filled with `default`
    and marked so it renders omitted again."""
    if len(args) == arity:
        return context.function_factory.create_function(args, operator)
    output = context.function_factory.create_function([*args, default], operator)
    output.defaulted = 1
    return output


def _resolve_bare_trait_cast_target(
    name: str,
    value: Any,
    node: SyntaxNode,
    context: RuleContext,
) -> TraitDataType:
    # Grammar lets `::trait` / `cast(x as trait)` parse without naming a base
    # type. Resolve the identifier against registered types and promote to a
    # TraitDataType using the trait's declared base; downstream cast handling
    # is unchanged from the explicit `float::trait` form. For multi-base traits,
    # pick the base that matches the upstream value's datatype.
    matched = context.types.get(name)
    if matched is None:
        raise fail(
            node,
            f"Unknown cast target '{name}': expected a data type or a "
            f"registered trait.",
        )
    base = matched.type
    if isinstance(base, list):
        upstream = arg_to_datatype(value)
        if isinstance(upstream, TraitDataType):
            upstream = upstream.type
        compatible = [b for b in base if b == upstream]
        if len(compatible) == 1:
            base = compatible[0]
        else:
            raise fail(
                node,
                f"Cannot cast {upstream} directly to trait '{name}' with "
                f"base types {base}; specify an explicit base (e.g. "
                f"`::<type>::{name}`).",
            )
    return TraitDataType(type=base, traits=[name])


def _read_literal(node: SyntaxNode, value: str, dtype: Any, read: Any) -> Any:
    """A literal is read as a column is (`trilogy.core.casts`); one with no
    reading is refused here, where a column's would be NULL."""
    if read is None:
        raise fail(node, f"Cannot cast {value!r} to {dtype}")
    return read


def fcast(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    value, dtype = args[0], args[1]
    if isinstance(dtype, str):
        dtype = _resolve_bare_trait_cast_target(dtype, value, node, context)
        args = [value, dtype]
    if isinstance(value, str):
        processed: Any
        match dtype:
            case DataType.DATE | DataType.DATETIME | DataType.TIMESTAMP:
                read = text_to_instant(value, dtype)
                processed = _read_literal(node, value, dtype, read)
            case DataType.INTEGER:
                processed = _read_literal(node, value, dtype, text_to_int(value))
            case DataType.FLOAT:
                processed = _read_literal(node, value, dtype, text_to_float(value))
            case DataType.BOOL:
                try:
                    processed = text_to_bool(value)
                except ValueError as e:
                    raise fail(node, str(e))
            case DataType.STRING:
                processed = value
            case NumericType():
                # The one spelling of an exact decimal: a float_lit is a double.
                # It stays a CAST, as a Decimal parameter does not bind on SQLite.
                scaled = _read_literal(
                    node,
                    value,
                    dtype,
                    text_to_decimal(value, dtype.scale, dtype.precision),
                )
                return context.function_factory.create_function(
                    [scaled, dtype], FunctionType.CAST
                )
            case _:
                raise fail(node, f"Invalid cast type {dtype}")
        if isinstance(dtype, TraitDataType):
            return context.function_factory.create_function(
                [processed, dtype], FunctionType.TYPED_CONSTANT
            )
        return context.function_factory.create_function(
            [processed], FunctionType.CONSTANT
        )
    return context.function_factory.create_function(args, FunctionType.CAST)


_CURRENT_CONSTANT_MAP: dict[SyntaxNodeKind, FunctionType] = {
    SyntaxNodeKind.FCURRENT_DATE: FunctionType.CURRENT_DATE,
    SyntaxNodeKind.FCURRENT_DATETIME: FunctionType.CURRENT_DATETIME,
    SyntaxNodeKind.FCURRENT_TIMESTAMP: FunctionType.CURRENT_TIMESTAMP,
}


def fcurrent_constant(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    assert node.kind is not None
    return context.function_factory.create_function(
        args=[], operator=_CURRENT_CONSTANT_MAP[node.kind]
    )


def fnot(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Any:
    args = hydrated_children(node, hydrate)
    if arg_to_datatype(args[0]) == DataType.BOOL:
        return negate_two_valued(args[0], context)
    return context.function_factory.create_function(args, FunctionType.IS_NULL)


# --- Case handlers ---


def fcase(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    return context.function_factory.create_function(args, FunctionType.CASE)


def fcase_when(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> CaseWhen:
    args = hydrated_children(node, hydrate)
    root = _expr_to_boolean(args[0], context)
    return CaseWhen(comparison=root, expr=args[1])


def fcase_else(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> CaseElse:
    args = hydrated_children(node, hydrate)
    return CaseElse(expr=args[0])


def fcase_simple_when(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> CaseSimpleWhen:
    args = hydrated_children(node, hydrate)
    return CaseSimpleWhen(value_expr=args[0], expr=args[1])


def fcase_simple(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    switch_expr = args[0]
    case_args: list[CaseSimpleWhen | CaseElse] = [
        a for a in args[1:] if isinstance(a, (CaseSimpleWhen, CaseElse))
    ]
    return context.function_factory.create_function(
        [switch_expr] + case_args, FunctionType.SIMPLE_CASE  # type: ignore
    )


# --- Filter handler ---


def filter_item(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> FilterItem:
    args = hydrated_children(node, hydrate)
    expr = args[0]
    raw = args[1]
    if isinstance(raw, WhereClause):
        where = raw
    else:
        where = WhereClause(conditional=_expr_to_boolean(raw, context))
    if isinstance(expr, str):
        expr = context.concepts.reference(expr)
    return FilterItem(content=expr, where=where)


# --- Subselect handlers ---


def subselect(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> SubselectItem:
    from trilogy.core.models.author.functions import OrderItem

    args = hydrated_children(node, hydrate)
    content = args[0]
    if isinstance(content, Concept):
        content = content.reference
    where = None
    order_by: list[OrderItem] = []
    limit = None
    for arg in args[1:]:
        if isinstance(arg, WhereClause):
            where = arg
        elif isinstance(arg, list):
            order_by = arg
        elif isinstance(arg, int):
            limit = arg
    return SubselectItem(content=content, where=where, order_by=order_by, limit=limit)


def subselect_where(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> WhereClause:
    args = hydrated_children(node, hydrate)
    return WhereClause(conditional=_expr_to_boolean(args[0], context))


def subselect_order(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Any:
    args = hydrated_children(node, hydrate)
    return args[0]


def subselect_limit(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> int:
    args = hydrated_children(node, hydrate)
    return int(str(args[0]))


# --- Window handlers ---


_WINDOW_SINGLE_ARG_MAP: dict[SyntaxNodeKind, type[WindowItemOver | WindowItemOrder]] = {
    SyntaxNodeKind.WINDOW_ITEM_OVER: WindowItemOver,
    SyntaxNodeKind.WINDOW_ITEM_ORDER: WindowItemOrder,
    SyntaxNodeKind.WINDOW_SQL_PARTITION: WindowItemOver,
    SyntaxNodeKind.WINDOW_SQL_ORDER: WindowItemOrder,
}


def window_single_arg(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> WindowItemOver | WindowItemOrder:
    assert node.kind is not None
    args = hydrated_children(node, hydrate)
    return _WINDOW_SINGLE_ARG_MAP[node.kind](contents=args[0])


def window_sql_over(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> dict[str, list[Any]]:
    args = hydrated_children(node, hydrate)
    over: list[Any] = []
    order: list[Any] = []
    for item in args:
        if isinstance(item, WindowItemOver):
            over = item.contents
        elif isinstance(item, WindowItemOrder):
            order = item.contents
    return {"over": over, "order": order}


def window_item(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> WindowItem | AggregateWrapper:
    args = hydrated_children(node, hydrate)
    item: WindowItem = args[0]
    if (
        isinstance(item, NavigationWindowItem)
        and not item.order_by
        and item.type in WINDOW_TO_AGGREGATE_MAP
    ):
        func = context.function_factory.create_function(
            [item.content], WINDOW_TO_AGGREGATE_MAP[item.type]
        )
        # an empty `over ()` spans every row: `by *`, not the select's grain
        by = list(item.over) or [
            ConceptRef(address=ALL_ROWS_ADDRESS, datatype=DataType.INTEGER)
        ]
        return AggregateWrapper(function=func, by=by)
    return item


def _parse_window_args(
    args: list[Any], context: RuleContext
) -> tuple[WindowType, list[Concept], int | None, list[Any], list[Any]]:
    wtype = WindowType.ROW_NUMBER
    offset: int | None = None
    order_by: list[Any] = []
    over: list[Any] = []
    field_args: list[Concept] = []
    for item in args:
        if isinstance(item, int):
            offset = item
        elif isinstance(item, WindowItemOrder):
            order_by = item.contents
        elif isinstance(item, WindowItemOver):
            over = item.contents
        elif isinstance(item, dict):
            over = item.get("over", [])
            order_by = item.get("order", [])
        elif isinstance(item, str):
            field_args.append(context.concepts.require(item))
        elif isinstance(item, ConceptRef):
            field_args.append(context.concepts.require(item.address))
        elif isinstance(item, WindowType):
            wtype = item
        else:
            virt = arbitrary_to_concept(item, environment=context.environment)
            context.add_virtual_concept(virt, meta=core_meta(None))
            field_args.append(virt)
    return wtype, field_args, offset, order_by, over


_WINDOW_ITEM_MISSING_FIELD_ERROR: dict[SyntaxNodeKind, str] = {
    SyntaxNodeKind.WINDOW_ITEM_LEGACY: "Window statements must be on fields, not constants",
    SyntaxNodeKind.WINDOW_ITEM_SQL_NUMBERING: "Numbering window function requires at least one field argument",
    SyntaxNodeKind.WINDOW_ITEM_SQL_NAVIGATION: "Navigation window function requires a field argument",
}


def window_item_sql_aggregate(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> NavigationWindowItem:
    """``sum(x) over (partition by y order by z)`` — aggregate-as-window.

    Children are an ``AggregateWrapper`` (the aggregate call body) and a
    ``window_sql_over`` payload (``{"over": [...], "order": [...]}``). We
    map the aggregate's FunctionType back to a WindowType and build a
    NavigationWindowItem. The aggregate must not carry a ``by`` clause
    here — that form belongs to plain aggregate_functions, not windows.
    """
    args = hydrated_children(node, hydrate)
    aggregate: AggregateWrapper | None = None
    over: list[Any] = []
    order: list[Any] = []
    for item in args:
        if isinstance(item, AggregateWrapper):
            aggregate = item
        elif isinstance(item, dict):
            over = item.get("over", [])
            order = item.get("order", [])
    if aggregate is None:
        raise fail(node, "Aggregate-over-window form requires an aggregate body")
    if aggregate.by:
        raise fail(
            node,
            "Cannot mix `by` grouping with `over (...)` — choose aggregate or window form",
        )
    func = aggregate.function
    wtype = AGGREGATE_TO_WINDOW_MAP.get(func.operator)
    if wtype is None:
        raise fail(
            node,
            f"Aggregate {func.operator.value} cannot be used with a window over clause",
        )
    # ``sum(x)`` → arguments=[x]; lift the single argument into the
    # NavigationWindowItem's ``content`` slot the same way the lag/lead
    # path does.
    if not func.arguments:
        raise fail(node, "Aggregate-over-window form requires a field argument")
    content_arg = func.arguments[0]
    if isinstance(content_arg, str):
        content_arg = context.concepts.require(content_arg).reference
    elif isinstance(content_arg, ConceptRef):
        content_arg = context.concepts.require(content_arg.address).reference
    elif not isinstance(content_arg, Concept):
        virt = arbitrary_to_concept(content_arg, environment=context.environment)
        context.add_virtual_concept(virt, meta=core_meta(None))
        content_arg = virt.reference
    else:
        content_arg = content_arg.reference
    return NavigationWindowItem(
        type=wtype,
        content=content_arg,
        over=over,
        order_by=order,
        offset=None,
    )


def window_item_from_args(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> WindowItem:
    assert node.kind is not None
    args = hydrated_children(node, hydrate)
    wtype, field_args, offset, order_by, over = _parse_window_args(args, context)
    if not field_args:
        has_fieldlike_arg = any(
            not isinstance(item, (WindowType, WindowItemOrder, WindowItemOver, dict))
            for item in args
        )
        if (
            node.kind == SyntaxNodeKind.WINDOW_ITEM_SQL_NUMBERING
            and not has_fieldlike_arg
        ):
            return NumberingWindowItem(
                type=wtype,
                arguments=[],
                over=over,
                order_by=order_by,
            )
        raise fail(node, _WINDOW_ITEM_MISSING_FIELD_ERROR[node.kind])
    if wtype in NUMBERING_WINDOW_TYPES:
        return NumberingWindowItem(
            type=wtype,
            arguments=[c.reference for c in field_args],
            over=over,
            order_by=order_by,
        )
    return NavigationWindowItem(
        type=wtype,
        content=field_args[0].reference,
        over=over,
        order_by=order_by,
        offset=offset,
    )


# --- Access handlers ---


def index_access(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    base = args[0]
    if hasattr(base, "datatype") and (
        base.datatype == DataType.MAP or isinstance(base.datatype, MapType)
    ):
        return context.function_factory.create_function(args, FunctionType.MAP_ACCESS)
    return context.function_factory.create_function(args, FunctionType.INDEX_ACCESS)


def map_key_access(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    return context.function_factory.create_function(args, FunctionType.MAP_ACCESS)


def attr_access(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    return context.function_factory.create_function(args, FunctionType.ATTR_ACCESS)


def chained_access(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    args = hydrated_children(node, hydrate)
    base = args[0]
    for accessor, written in zip(args[1:], node.children[1:]):
        if isinstance(accessor, int):
            base = context.function_factory.create_function(
                [base, accessor], FunctionType.INDEX_ACCESS
            )
        elif isinstance(written, SyntaxNode) or is_map(arg_to_datatype(base)):
            # a quoted key; on a struct the factory reads the field
            base = context.function_factory.create_function(
                [base, accessor], FunctionType.MAP_ACCESS
            )
        else:
            base = context.function_factory.create_function(
                [base, accessor], FunctionType.ATTR_ACCESS
            )
    return base


# --- Transform lambda + custom function ---


def transform_lambda(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Any:
    args = hydrated_children(node, hydrate)
    name = str(args[0])
    return LambdaRef(name=name, factory=context.functions[name])


@dataclass
class LambdaRef:
    """A `@name` passed as an array function's lambda, as written."""

    name: str
    factory: Any


_ARRAY_LAMBDA_MAP: dict[SyntaxNodeKind, tuple[FunctionType, str]] = {
    SyntaxNodeKind.FARRAY_TRANSFORM: (FunctionType.ARRAY_TRANSFORM, "transform"),
    SyntaxNodeKind.FARRAY_FILTER: (FunctionType.ARRAY_FILTER, "filter"),
}


def farray_lambda(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    assert node.kind is not None
    operator, label = _ARRAY_LAMBDA_MAP[node.kind]
    args = hydrated_children(node, hydrate)
    ref: LambdaRef = args[1]
    factory = ref.factory
    if not len(factory.function_arguments) == 1:
        raise fail(node, f"Array {label} lambda must have exactly 1 argument")
    array_type = arg_to_datatype(args[0])
    if not isinstance(array_type, ArrayType):
        raise fail(
            node,
            f"Array {label} function must be applied to an array, not {array_type}",
        )
    binding = factory.function_arguments[0]
    output = context.function_factory.create_function(
        [
            args[0],
            binding,
            factory(ArgBinding(name=binding.name, datatype=array_type.value_data_type)),
        ],
        operator,
        meta=core_meta(node.meta),
    )
    output.lambda_name = ref.name
    return output


def farray_reduce(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Function:
    array, ref, initial = hydrated_children(node, hydrate)
    factory = ref.factory
    if not len(factory.function_arguments) == 2:
        raise fail(
            node, "Array reduce lambda must have exactly 2 arguments (state, element)"
        )
    array_type = arg_to_datatype(array)
    if not isinstance(array_type, ArrayType):
        raise fail(
            node, f"Array reduce function must be applied to an array, not {array_type}"
        )
    state, element = factory.function_arguments
    output = context.function_factory.create_function(
        [
            array,
            state,
            element,
            factory(
                ArgBinding(name=state.name, datatype=arg_to_datatype(initial)),
                ArgBinding(name=element.name, datatype=array_type.value_data_type),
            ),
            initial,
        ],
        FunctionType.ARRAY_REDUCE,
        meta=core_meta(node.meta),
    )
    output.lambda_name = ref.name
    return output


def _bind_forward_references(expr: Any, context: RuleContext) -> Any:
    """A `def` body hydrates before the file's concept declarations, so a
    concept it reads by name rather than as a parameter is an UNKNOWN-typed
    placeholder there; bind each to the concept declared by now, or
    `min(tree_id) by cell` types as UNKNOWN and drops out of every grain."""
    if not isinstance(expr, ReferenceReplaceable) or not isinstance(expr, ConceptArgs):
        return expr
    replacements = [
        (ref.address, found.reference)
        for ref in expr.concept_arguments
        if isinstance(ref, UndefinedConcept)
        and (found := context.concepts.get(ref.address)) is not None
        and not isinstance(found, (UndefinedConcept, UndefinedConceptFull))
    ]
    if not replacements:
        return expr
    return expr.with_reference_replacement(replacements)


def custom_function(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> FunctionCallWrapper:
    args = hydrated_children(node, hydrate)
    name = str(args[0])
    fn_args = args[1:]
    if name not in context.functions:
        raise fail(node, f"Unknown function @{name}")
    factory = context.functions[name]
    expanded = _bind_forward_references(factory(*fn_args), context)
    # The body was typed at declaration against unbound parameters, so every
    # type-dependent check passed vacuously; re-derive now that the arguments
    # are bound (see FunctionFactory.retype_expression).
    context.function_factory.retype_expression(expanded)
    return FunctionCallWrapper(content=expanded, name=name, args=fn_args)


# --- Build hydrator dict ---

FUNCTION_NODE_HYDRATORS: dict[SyntaxNodeKind, NodeHydrator] = {
    # aggregates
    SyntaxNodeKind.AGGREGATE_FUNCTIONS: aggregate_functions,
    SyntaxNodeKind.AGGREGATE_OVER: aggregate_over,
    SyntaxNodeKind.AGGREGATE_ALL: aggregate_all,
    SyntaxNodeKind.GROUPING_SET: grouping_set,
    SyntaxNodeKind.AGGREGATE_BY: aggregate_by,
    SyntaxNodeKind.AGGREGATE_PAREN_BY: aggregate_paren_by,
    SyntaxNodeKind.SELECT_GROUPING: select_grouping,
    SyntaxNodeKind.FGROUP: fgroup,
    SyntaxNodeKind.FDISTINCT: fdistinct,
    SyntaxNodeKind.OVER_LIST: over_list,
    SyntaxNodeKind.OVER_COMPONENT: over_component,
    SyntaxNodeKind.EXPR_OVER_LIST: expr_over_list,
    # special functions
    SyntaxNodeKind.FROUND: fround,
    SyntaxNodeKind.FLOG: flog,
    SyntaxNodeKind.FREGEXP_EXTRACT: fregexp_extract,
    SyntaxNodeKind.FARRAY_SORT: farray_sort,
    SyntaxNodeKind.FCAST: fcast,
    SyntaxNodeKind.FGRAIN: fgrain,
    SyntaxNodeKind.FCURRENT_DATE: fcurrent_constant,
    SyntaxNodeKind.FCURRENT_DATETIME: fcurrent_constant,
    SyntaxNodeKind.FCURRENT_TIMESTAMP: fcurrent_constant,
    SyntaxNodeKind.FNOT: fnot,
    # case
    SyntaxNodeKind.FCASE: fcase,
    SyntaxNodeKind.FCASE_WHEN: fcase_when,
    SyntaxNodeKind.FCASE_ELSE: fcase_else,
    SyntaxNodeKind.FCASE_SIMPLE: fcase_simple,
    SyntaxNodeKind.FCASE_SIMPLE_WHEN: fcase_simple_when,
    # filter
    SyntaxNodeKind.FILTER_ITEM: filter_item,
    # subselect
    SyntaxNodeKind.SUBSELECT: subselect,
    SyntaxNodeKind.SUBSELECT_WHERE: subselect_where,
    SyntaxNodeKind.SUBSELECT_ORDER: subselect_order,
    SyntaxNodeKind.SUBSELECT_LIMIT: subselect_limit,
    # window
    SyntaxNodeKind.WINDOW_ITEM: window_item,
    SyntaxNodeKind.WINDOW_ITEM_LEGACY: window_item_from_args,
    SyntaxNodeKind.WINDOW_ITEM_SQL_NUMBERING: window_item_from_args,
    SyntaxNodeKind.WINDOW_ITEM_SQL_NAVIGATION: window_item_from_args,
    SyntaxNodeKind.WINDOW_ITEM_SQL_AGGREGATE: window_item_sql_aggregate,
    SyntaxNodeKind.WINDOW_ITEM_OVER: window_single_arg,
    SyntaxNodeKind.WINDOW_ITEM_ORDER: window_single_arg,
    SyntaxNodeKind.WINDOW_SQL_OVER: window_sql_over,
    SyntaxNodeKind.WINDOW_SQL_PARTITION: window_single_arg,
    SyntaxNodeKind.WINDOW_SQL_ORDER: window_single_arg,
    # access
    SyntaxNodeKind.INDEX_ACCESS: index_access,
    SyntaxNodeKind.MAP_KEY_ACCESS: map_key_access,
    SyntaxNodeKind.ATTR_ACCESS: attr_access,
    SyntaxNodeKind.CHAINED_ACCESS: chained_access,
    # transform lambda
    SyntaxNodeKind.TRANSFORM_LAMBDA: transform_lambda,
    SyntaxNodeKind.FARRAY_TRANSFORM: farray_lambda,
    SyntaxNodeKind.FARRAY_FILTER: farray_lambda,
    SyntaxNodeKind.FARRAY_REDUCE: farray_reduce,
    # custom function
    SyntaxNodeKind.CUSTOM_FUNCTION: custom_function,
    # binary boolean predicates emitted as ``Comparison``
    SyntaxNodeKind.LIKE: like_comparison,
    SyntaxNodeKind.ILIKE: like_comparison,
}

# Add all table-driven simple functions
for _kind in SIMPLE_FUNCTION_DISPATCH:
    FUNCTION_NODE_HYDRATORS[_kind] = simple_function

# Add all table-driven aggregates
for _kind in AGGREGATE_DISPATCH:
    FUNCTION_NODE_HYDRATORS[_kind] = generic_aggregate
