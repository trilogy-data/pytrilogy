from __future__ import annotations

from dataclasses import replace as dc_replace
from typing import Any

from trilogy.core.enums import BooleanOperator, ComparisonOperator, FunctionType
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    HavingClause,
    NegatedCondition,
    NegatedConditional,
    Parenthetical,
    WhereClause,
)
from trilogy.parsing.v2.rules_context import (
    HydrateFunction,
    NodeHydrator,
    RuleContext,
    hydrated_children,
)
from trilogy.parsing.v2.syntax import SyntaxNode, SyntaxNodeKind


def negate_two_valued(operand: Any, context: RuleContext) -> Comparison | Conditional:
    """`not operand`, where an UNKNOWN operand negates to TRUE. Membership is
    total, so its negation is the complementary membership, which keeps the
    set an existence input rather than a value read inside `coalesce`; De
    Morgan carries the negation down to it (exact for this `not`,
    formal/Trilogy/Logic.lean `not_and`, `not_or`)."""
    negated = _negate(operand, context)
    if isinstance(negated, Conditional):
        return NegatedConditional(
            left=negated.left,
            operator=negated.operator,
            right=negated.right,
            written=operand,
        )
    return negated


def _negate(operand: Any, context: RuleContext) -> Comparison | Conditional:
    inner = operand
    while isinstance(inner, Parenthetical):
        inner = inner.content
    if isinstance(inner, Conditional):
        return Conditional(
            left=_negate(inner.left, context),
            operator=(
                BooleanOperator.OR
                if inner.operator == BooleanOperator.AND
                else BooleanOperator.AND
            ),
            right=_negate(inner.right, context),
        )
    if isinstance(inner, Comparison) and inner.operator == ComparisonOperator.IN:
        return dc_replace(inner, operator=ComparisonOperator.NOT_IN)
    if isinstance(inner, Comparison) and inner.operator == ComparisonOperator.NOT_IN:
        return dc_replace(inner, operator=ComparisonOperator.IN)
    return NegatedCondition(
        left=context.function_factory.create_function(
            [operand, False], FunctionType.COALESCE
        ),
        right=False,
        operator=ComparisonOperator.EQ,
    )


def _expr_to_boolean(root: Any, context: RuleContext) -> Any:
    if not isinstance(root, (Comparison, Conditional, Between)):
        return context.function_factory.bare_condition(root)
    return root


def _operand_to_boolean(operand: Any, context: RuleContext) -> Any:
    """A bare `active` beside `and`/`or` becomes `active = true`, as a lone
    `where active` does, so conjunct decomposition sees every operand as a
    condition instead of refusing to split the conjunction."""
    if isinstance(operand, Parenthetical):
        return operand
    return _expr_to_boolean(operand, context)


def _munch(args: list[Any], context: RuleContext) -> Any:
    if len(args) == 1:
        return args[0]
    return Conditional(
        left=_operand_to_boolean(args[0], context),
        operator=args[1],
        right=_operand_to_boolean(_munch(args[2:], context), context),
    )


def conditional(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Any:
    return _munch(hydrated_children(node, hydrate), context)


def condition_parenthetical(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Any:
    args = hydrated_children(node, hydrate)
    if len(args) == 2:
        # Two-valued like `fnot`: an UNKNOWN operand negates to TRUE, so
        # `not (a or b)` agrees with `not a and not b`.
        return negate_two_valued(Parenthetical(content=args[1]), context)
    return Parenthetical(content=args[0])


def where_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> WhereClause:
    args = hydrated_children(node, hydrate)
    root = args[0]
    # `where (a and b)` is the conjunction, not `(a and b) = true`: an
    # opaque bare value hides its conjuncts from every placement rule
    while isinstance(root, Parenthetical) and isinstance(
        root.content, (Comparison, Conditional, Parenthetical, Between)
    ):
        root = root.content
    return WhereClause(conditional=_expr_to_boolean(root, context))


class StagedWhere:
    """Carrier for a `where ... then where ...` chain, one WhereClause per stage."""

    def __init__(self, stages: list[WhereClause]):
        self.stages = stages


def where_series(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> StagedWhere:
    stages = hydrated_children(node, hydrate)
    return StagedWhere(stages=[s for s in stages if isinstance(s, WhereClause)])


def having_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> HavingClause:
    args = hydrated_children(node, hydrate)
    root = args[0]
    if not isinstance(root, (Comparison, Conditional, Parenthetical, Between)):
        root = context.function_factory.bare_condition(root)
    return HavingClause(conditional=root)


CONDITIONAL_NODE_HYDRATORS: dict[SyntaxNodeKind, NodeHydrator] = {
    SyntaxNodeKind.CONDITIONAL: conditional,
    SyntaxNodeKind.CONDITION_PARENTHETICAL: condition_parenthetical,
    SyntaxNodeKind.WHERE: where_clause,
    SyntaxNodeKind.WHERE_SERIES: where_series,
    SyntaxNodeKind.HAVING: having_clause,
}
