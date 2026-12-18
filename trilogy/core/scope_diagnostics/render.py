"""Rendering derived-value scopes and the expressions they hold for a
reader."""

from __future__ import annotations

from datetime import date, datetime

from trilogy.constants import VIRTUAL_CONCEPT_PREFIX, MagicConstants
from trilogy.core.enums import FunctionType, JoinType
from trilogy.core.models.author.concept import Concept, ConceptRef
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    Parenthetical,
    WhereClause,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    FilterItem,
    Function,
    NavigationWindowItem,
    NumberingWindowItem,
)
from trilogy.core.models.author.lineage import RowsetItem, SubqueryItem, SubselectItem
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildWhereClause,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseWhen,
    BuildFilterItem,
    BuildFunction,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
)
from trilogy.core.models.build.lineage import BuildRowsetItem, BuildSubselectItem
from trilogy.core.models.core import ListWrapper, TupleWrapper
from trilogy.core.scope_diagnostics.scopes import DerivedValueScope, _short
from trilogy.core.statements.author import SelectJoin

_UNRESTRICTED = "NONE — unrestricted population"


_INFIX_OPERATORS: dict[FunctionType, str] = {
    FunctionType.ADD: "+",
    FunctionType.SUBTRACT: "-",
    FunctionType.MULTIPLY: "*",
    FunctionType.DIVIDE: "/",
}


def render_scope_expr(expr: object, depth: int = 0) -> str:
    """Compact, namespace-stripped rendering of author/build expressions for
    diagnostics. Deliberately lossy (no grains, no datatypes); semantically
    identical plans should render equivalently. Anonymous virtual concepts
    (minted names) render through their lineage so internal names never leak.
    ``depth`` guards against pathological lineage recursion."""
    if depth > 24:
        return "..."
    sub = depth + 1
    if expr is None:
        return "null"
    if isinstance(expr, MagicConstants):
        return str(expr.value)
    if isinstance(expr, bool):
        return str(expr)
    if isinstance(expr, str):
        return f"'{expr}'"
    if isinstance(expr, (int, float)):
        return str(expr)
    if isinstance(expr, (date, datetime)):
        return expr.isoformat()
    if isinstance(expr, BuildConcept):
        if expr.name.startswith(VIRTUAL_CONCEPT_PREFIX) and expr.lineage is not None:
            return render_scope_expr(expr.lineage, sub)
        return _short(expr.address)
    if isinstance(expr, (Concept, ConceptRef)):
        return _short(expr.address)
    if isinstance(expr, (BuildWhereClause, WhereClause)):
        return render_scope_expr(expr.conditional, sub)
    if isinstance(expr, (BuildComparison, Comparison, BuildConditional, Conditional)):
        # comparison covers the subselect-comparison subclasses of both families
        return (
            f"{render_scope_expr(expr.left, sub)} {expr.operator.value}"
            f" {render_scope_expr(expr.right, sub)}"
        )
    if isinstance(expr, (BuildBetween, Between)):
        return (
            f"{render_scope_expr(expr.left, sub)} between"
            f" {render_scope_expr(expr.low, sub)} and"
            f" {render_scope_expr(expr.high, sub)}"
        )
    if isinstance(expr, (BuildParenthetical, Parenthetical)):
        return f"({render_scope_expr(expr.content, sub)})"
    if isinstance(expr, (BuildFilterItem, FilterItem)):
        return (
            f"{render_scope_expr(expr.content, sub)}"
            f" ? {render_scope_expr(expr.where.conditional, sub)}"
        )
    if isinstance(expr, (BuildSubselectItem, SubselectItem, SubqueryItem)):
        return f"(select {render_scope_expr(expr.content, sub)})"
    if isinstance(expr, (BuildRowsetItem, RowsetItem)):
        return render_scope_expr(expr.content, sub)
    if isinstance(expr, (BuildAggregateWrapper, AggregateWrapper)):
        return render_scope_expr(expr.function, sub)
    if isinstance(expr, (BuildNavigationWindowItem, NavigationWindowItem)):
        inner = render_scope_expr(expr.content, sub)
        if expr.offset is not None:
            return f"{expr.type.value}({inner}, {expr.offset})"
        return f"{expr.type.value}({inner})"
    if isinstance(expr, (BuildNumberingWindowItem, NumberingWindowItem)):
        args = ", ".join(render_scope_expr(a, sub) for a in expr.arguments)
        return f"{expr.type.value}({args})"
    if isinstance(expr, BuildCaseWhen):
        return (
            f"when {render_scope_expr(expr.comparison, sub)}"
            f" then {render_scope_expr(expr.expr, sub)}"
        )
    if isinstance(expr, BuildCaseElse):
        return f"else {render_scope_expr(expr.expr, sub)}"
    if isinstance(expr, (BuildFunction, Function)):
        operator = expr.operator
        if operator in (FunctionType.CONSTANT, FunctionType.ALIAS) and expr.arguments:
            return render_scope_expr(expr.arguments[0], sub)
        rendered = [render_scope_expr(a, sub) for a in expr.arguments]
        infix = _INFIX_OPERATORS.get(operator)
        if infix and len(rendered) == 2:
            return f"{rendered[0]} {infix} {rendered[1]}"
        return f"{operator.value}({', '.join(rendered)})"
    if isinstance(expr, (ListWrapper, list)):
        return f"[{', '.join(render_scope_expr(a, sub) for a in expr)}]"
    if isinstance(expr, (TupleWrapper, tuple)):
        return f"({', '.join(render_scope_expr(a, sub) for a in expr)})"
    return str(expr)


_JOIN_LABELS: dict[JoinType, str] = {
    JoinType.INNER: "inner",
    JoinType.LEFT_OUTER: "left",
    JoinType.RIGHT_OUTER: "right",
    JoinType.FULL: "full",
    JoinType.CROSS: "cross",
    JoinType.SUBSET: "subset",
    JoinType.UNION: "union",
    JoinType.EQUAL: "equal",
}


def _render_scoped_join(join: SelectJoin) -> str:
    """Render a scoped join in its AUTHORED surface form. A subset join is stored
    with operands swapped onto the superset anchor; undo that so the displayed
    equality matches what the author wrote."""
    authored = join.authored or join.join_type
    if authored is JoinType.SUBSET:
        left, right = join.target_address, join.source_address
    else:
        left, right = join.source_address, join.target_address
    label = _JOIN_LABELS.get(authored, authored.value)
    return f"{label} join {_short(left)} = {_short(right)}"


def render_derived_value_scopes(scopes: list[DerivedValueScope]) -> str:
    """Stable line-oriented text block (no ANSI styling). Empty string when
    there is nothing to report. An unrestricted input population renders
    loudly rather than by omission."""
    if not scopes:
        return ""
    lines: list[str] = ["Derived value scopes", ""]
    for scope in scopes:
        lines.append(scope.name)
        lines.append(f"  expression: {scope.expression}")
        if scope.input_values:
            lines.append(f"  input values: {', '.join(scope.input_values)}")
        if scope.input_row_filters:
            lines.append(f"  input row filters: {'; '.join(scope.input_row_filters)}")
        elif not scope.admitted_by:
            lines.append(f"  input row filters: {_UNRESTRICTED}")
        if scope.normalized_input_row_filters:
            lines.append(
                "  normalized input row filters: "
                f"{'; '.join(scope.normalized_input_row_filters)}"
            )
        if scope.scoped_joins:
            lines.append(f"  scoped joins: {'; '.join(scope.scoped_joins)}")
        if scope.admitted_by:
            lines.append(f"  admitted by: {'; '.join(scope.admitted_by)}")
        if scope.input_grain:
            lines.append(f"  input grain: {', '.join(scope.input_grain)}")
        if scope.argument_grain:
            lines.append(f"  argument grain: {', '.join(scope.argument_grain)}")
        if scope.group_by:
            lines.append(f"  group by: {', '.join(scope.group_by)}")
        if scope.partition_by:
            lines.append(f"  partition by: {', '.join(scope.partition_by)}")
        if scope.output_row_filters:
            lines.append(f"  output row filters: {'; '.join(scope.output_row_filters)}")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"
