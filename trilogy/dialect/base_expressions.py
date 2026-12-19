"""Rendering an expression: operators, literals, functions, windows and
comparisons (`ExpressionRenderer`)."""

import math
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from functools import partial
from typing import TYPE_CHECKING, Any, Optional, cast

from trilogy.constants import DEFAULT_NAMESPACE, MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    DatePart,
    Derivation,
    FunctionClass,
    FunctionType,
    Ordering,
)
from trilogy.core.like_patterns import ESCAPE, canonical
from trilogy.core.models.author.expressions import ArgBinding
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildParamaterizedConceptReference,
)
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildExpr,
    BuildFilterItem,
    BuildFunction,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
    BuildOrderItem,
    BuildWindowItem,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSubselectItem,
)
from trilogy.core.models.build.rowsets import body_column
from trilogy.core.models.core import (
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
    arg_to_datatype,
)
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.dialect.base_catalog import DialectCatalog
from trilogy.dialect.read_decisions import unwrap_parenthetical as _unwrap_parenthetical

LIKE_OPERATORS = (
    ComparisonOperator.LIKE,
    ComparisonOperator.NOT_LIKE,
    ComparisonOperator.ILIKE,
    ComparisonOperator.NOT_ILIKE,
)


WINDOW_ITEMS = (BuildNumberingWindowItem, BuildNavigationWindowItem)


RenderableExpr = (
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
)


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


_ZERO_TEST_OPERATORS: dict[str, Callable[[int, int], bool]] = {
    ">": lambda n, k: n > k,
    ">=": lambda n, k: n >= k,
    "<": lambda n, k: n < k,
    "<=": lambda n, k: n <= k,
    "=": lambda n, k: n == k,
    "!=": lambda n, k: n != k,
}


_MIRRORED = {">": "<", "<": ">", ">=": "<=", "<=": ">="}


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


def _constant_column(c: BuildConcept, cte: CTE | UnionCTE) -> bool:
    """A constant, a rowset's column of one, or a scalar over constants, that
    this CTE renders itself: one read off a parent may be NULL on the rows a
    join pads (`union join`), so it is a column there."""
    if cte.source_map.get(c.address):
        return False
    c = body_column(c)
    if c.derivation == Derivation.BASIC and isinstance(c.lineage, BuildFunction):
        args = c.lineage.rendered_concept_arguments
        return bool(args) and all(_constant_column(a, cte) for a in args)
    return c.derivation == Derivation.CONSTANT


def _constant_bindable(lineage: BuildFunction) -> bool:
    """A CONSTANT whose value is a MagicConstants (e.g. NULL) cannot be bound: no
    driver can transform the enum into a value. Render it inline instead."""
    return not (lineage.arguments and isinstance(lineage.arguments[0], MagicConstants))


CASE_WHEN_ITEMS = (BuildCaseWhen,)


CASE_ELSE_ITEMS = (BuildCaseElse,)


SUBSELECT_COMPARISON_ITEMS = (BuildSubselectComparison,)


COMPARISON_ITEMS = (BuildComparison,)


CONDITIONAL_ITEMS = (BuildConditional,)


BETWEEN_ITEMS = (BuildBetween,)


_DATATYPE_ITEMS = (
    DataType,
    NumericType,
    EnumType,
    ValidatedType,
    TraitDataType,
    ArrayType,
)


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


class ExpressionRenderer(DialectCatalog):
    """Rendering an expression. A concept reference and a membership test
    render in the layers above (`ConceptRenderer`, `MembershipRenderer`)."""

    if TYPE_CHECKING:

        def render_concept_sql(
            self,
            c: BuildConcept,
            cte: CTE | UnionCTE,
            alias: bool = True,
            raise_invalid: bool = False,
        ) -> str: ...

        def _render_membership(
            self,
            e: BuildComparison,
            cte: CTE | UnionCTE | None,
            raise_invalid: bool,
            aliases: set[str] | None,
        ) -> str: ...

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

    def render_order_by(self, cte: CTE | UnionCTE) -> list[str] | None:
        """The ORDER BY items, less any constant: it orders nothing, and a
        bare integer renders as a column position."""
        items = [
            i
            for i in (cte.order_by.items if cte.order_by else [])
            if not (isinstance(i.expr, BuildConcept) and _constant_column(i.expr, cte))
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

    def render_expr(
        self,
        e: RenderableExpr,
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
        aliases = materialized_addresses
        if isinstance(e, SUBSELECT_COMPARISON_ITEMS) or (
            isinstance(e, COMPARISON_ITEMS) and e.operator in MEMBERSHIP_OPERATORS
        ):
            return self._render_membership(e, cte, raise_invalid, aliases)
        elif isinstance(e, COMPARISON_ITEMS):
            return self._render_zero_tested_comparison(e, cte, raise_invalid, aliases)
        elif isinstance(e, (*CONDITIONAL_ITEMS, *BETWEEN_ITEMS)):
            return self._render_predicate(e, cte, raise_invalid, aliases)
        elif isinstance(e, WINDOW_ITEMS):
            over = [self.render_expr(x, cte, raise_invalid, aliases) for x in e.over]
            return self._render_window(e, over, cte, raise_invalid, aliases)
        elif isinstance(
            e,
            (
                *PARENTHETICAL_ITEMS,
                *CASE_WHEN_ITEMS,
                BuildCaseSimpleWhen,
                *CASE_ELSE_ITEMS,
            ),
        ):
            return self._render_case_part(e, cte, raise_invalid, aliases)
        elif isinstance(e, FUNCTION_ITEMS):
            return self._render_function(e, cte, raise_invalid, aliases)
        elif isinstance(e, AGGREGATE_ITEMS):
            # aggregate input columns must resolve from FROM, not the
            # projection: don't propagate alias addresses into the function
            return self.render_expr(e.function, cte, raise_invalid=raise_invalid)
        elif isinstance(e, FILTER_ITEMS):
            return f"CASE WHEN {self.render_expr(e.where.conditional, cte, raise_invalid, aliases)} THEN {self.render_expr(e.content, cte, raise_invalid, aliases)} ELSE NULL END"
        elif isinstance(e, BuildConcept):
            return self._render_concept_reference(e, cte, raise_invalid, aliases)
        elif isinstance(e, BuildParamaterizedConceptReference):
            return self._render_parameter_reference(e, cte)
        elif isinstance(e, _DATATYPE_ITEMS):
            return self._render_datatype(e, cte)
        return self._render_literal(e, cte, raise_invalid)

    def _render_predicate(
        self,
        e: BuildConditional | BuildBetween,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
        if isinstance(e, CONDITIONAL_ITEMS):
            left = self.render_expr(e.left, cte, raise_invalid, aliases)
            right = self.render_expr(e.right, cte, raise_invalid, aliases)
            return (
                f"{_protect_conditional_child(e.left, e.operator, left)}"
                f" {e.operator.value} "
                f"{_protect_conditional_child(e.right, e.operator, right)}"
            )
        return (
            f"{self.render_expr(e.left, cte, raise_invalid, aliases)} "
            f"BETWEEN {self.render_expr(e.low, cte, raise_invalid, aliases)} "
            f"AND {self.render_expr(e.high, cte, raise_invalid, aliases)}"
        )

    def _render_case_part(
        self,
        e: BuildParenthetical | BuildCaseWhen | BuildCaseSimpleWhen | BuildCaseElse,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
        if isinstance(e, PARENTHETICAL_ITEMS):
            # conditions need to be nested in parentheses
            if isinstance(e.content, list):
                return f"( {','.join([self.render_expr(x, cte, raise_invalid, aliases) for x in e.content])} )"
            return f"( {self.render_expr(e.content, cte, raise_invalid, aliases)} )"
        elif isinstance(e, CASE_WHEN_ITEMS):
            return f"WHEN {self.render_expr(e.comparison, cte, raise_invalid, aliases)} THEN {self.render_expr(e.expr, cte, raise_invalid, aliases)}"
        elif isinstance(e, BuildCaseSimpleWhen):
            return f"{self.render_expr(e.value_expr, cte, raise_invalid, aliases)} THEN {self.render_expr(e.expr, cte, raise_invalid, aliases)}"
        return f"ELSE {self.render_expr(e.expr, cte, raise_invalid, aliases)}"

    def _render_zero_tested_comparison(
        self,
        e: BuildComparison,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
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
                materialized_addresses=aliases,
            )
        finally:
            self._zero_tested_counts = prior_tested

    def _render_window(
        self,
        e: BuildNumberingWindowItem | BuildNavigationWindowItem,
        over: list[str],
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
        """A window over its rendered OVER terms; a concept's lineage and an
        inline window differ only in how those are rendered."""
        sort_str = ",".join(
            self.render_ordering(
                self.render_expr(x.expr, cte, raise_invalid, aliases), x.order
            )
            for x in e.order_by
        )
        window_str = ",".join(over)
        if isinstance(e, BuildNumberingWindowItem):
            return self.NUMBERING_WINDOW_FUNCTION_MAP[e.type](window_str, sort_str)
        return self.NAVIGATION_WINDOW_FUNCTION_MAP[e.type](
            self.render_expr(e.content, cte, raise_invalid, aliases),
            window_str,
            sort_str,
            e.offset,
        )

    def _render_function(
        self,
        e: BuildFunction,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
        # propagate aliases for scalar functions, drop for aggregates
        # (DuckDB resolves aggregate inputs against FROM, not projection)
        arg_aliases = (
            None if e.operator in FunctionClass.AGGREGATE_FUNCTIONS.value else aliases
        )
        arguments = [
            self.render_expr(
                (
                    BuildParenthetical(content=cast(BuildExpr, arg))
                    if _needs_arithmetic_parentheses(arg, e.operator)
                    else arg
                ),
                cte,
                raise_invalid,
                arg_aliases,
            )
            for arg in e.arguments
        ]
        # types come from the unrendered arguments; `arguments` at this
        # point are SQL strings, which would type every argument as STRING
        arg_types = [arg_to_datatype(x) for x in e.arguments]
        return self._function_template(e, cte)(arguments, arg_types)

    def _function_template(
        self, e: BuildFunction, cte: CTE | UnionCTE | None
    ) -> Callable[[list[Any], list[Any]], str]:
        if cte and cte.group_to_grain and not _aggregates_a_constant(e):
            return self.FUNCTION_MAP[e.operator]
        return self.FUNCTION_GRAIN_MATCH_MAP[e.operator]

    def _render_concept_reference(
        self,
        e: BuildConcept,
        cte: CTE | UnionCTE | None,
        raise_invalid: bool,
        aliases: set[str] | None,
    ) -> str:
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
        if aliases is not None and e.address in aliases:
            # we're at a top-level position in a HAVING on an alias-capable
            # dialect and the SELECT already computes this expression
            # under e.safe_address
            return f"{self.QUOTE_CHARACTER}{e.safe_address}{self.QUOTE_CHARACTER}"
        if cte:
            return self.render_concept_sql(
                e, cte, alias=False, raise_invalid=raise_invalid
            )
        return f"{self.QUOTE_CHARACTER}{e.safe_address}{self.QUOTE_CHARACTER}"

    def _render_parameter_reference(
        self, e: BuildParamaterizedConceptReference, cte: CTE | UnionCTE | None
    ) -> str:
        if self._renders_as_parameter(e):
            if e.concept.namespace == DEFAULT_NAMESPACE:
                return f":{e.concept.name}"
            return f":{e.concept.address.replace('.', '_')}"
        elif e.concept.lineage:
            return self.render_expr(e.concept.lineage, cte=cte)
        return f"{self.QUOTE_CHARACTER}{e.concept.address}{self.QUOTE_CHARACTER}"

    def _render_datatype(
        self,
        e: (
            DataType
            | NumericType
            | EnumType
            | ValidatedType
            | TraitDataType
            | ArrayType
        ),
        cte: CTE | UnionCTE | None,
    ) -> str:
        if isinstance(e, DataType):
            return self.DATATYPE_MAP.get(e, e.value)
        elif isinstance(e, NumericType):
            name = self.NUMERIC_TYPE_NAME or self.DATATYPE_MAP[DataType.NUMERIC]
            return f"{name}({e.precision},{e.scale})"
        elif isinstance(e, EnumType):
            return self.render_expr(e.data_type, cte=cte)  # type: ignore[arg-type]
        elif isinstance(e, (ValidatedType, TraitDataType)):
            return self.render_expr(e.type, cte=cte)  # type: ignore[arg-type]
        return f"{self.COMPLEX_DATATYPE_MAP[DataType.ARRAY](self.render_expr(e.value_data_type, cte=cte))}"  # type: ignore[arg-type]

    def _render_literal(
        self, e: Any, cte: CTE | UnionCTE | None, raise_invalid: bool
    ) -> str:
        if isinstance(e, bool):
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
        elif isinstance(e, (DatePart, Ordering)):
            return str(e.value)
        elif isinstance(e, MagicConstants):
            if e == MagicConstants.NULL:
                return "null"
            return str(e.value)
        elif isinstance(e, datetime):
            return self.FUNCTION_MAP[FunctionType.DATETIME_LITERAL](e, [])
        elif isinstance(e, date):
            return self.FUNCTION_MAP[FunctionType.DATE_LITERAL](e, [])
        elif isinstance(e, ArgBinding):
            return e.name
        elif isinstance(e, list):
            return f"{self.FUNCTION_MAP[FunctionType.ARRAY]([self.render_expr(x, cte=cte) for x in e], [])}"
        raise TypeError(f"Unable to render type {type(e)} {e}")
