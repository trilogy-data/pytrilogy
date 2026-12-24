"""What a select's WHERE says before it is planned.

A conjunct true with every column unknown is true of every row
(`independent_truth_suffices` in `formal/Trilogy/Population.lean`), so it is
dropped: `where true or x > 100` keeps the select's row over no records. A total
the select shows and the WHERE tests by one name is two totals: the WHERE's
reads the rows before it.

How a select's totals, scalars and rows then stand beside each other is
`trilogy.core.processing.spine`.
"""

from collections.abc import Callable
from dataclasses import replace
from functools import reduce
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.assertions import map_expression
from trilogy.core.enums import BooleanOperator, ComparisonOperator, FunctionType
from trilogy.core.models.author.concept import Concept, ConceptRef
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    Parenthetical,
    WhereClause,
)
from trilogy.core.models.author.functions import AggregateWrapper, Function
from trilogy.core.models.author.lineage import SelectLineage
from trilogy.core.models.environment.environment import Environment

Lookup = Callable[[str], Concept | None]


def _lookup(statement: SelectLineage, environment: Environment) -> Lookup:
    def find(address: str) -> Concept | None:
        return statement.local_concepts.get(address) or environment.concepts.get(
            address
        )

    return find


def _conjuncts(condition: Any) -> list[Any]:
    if isinstance(condition, Conditional) and condition.operator == BooleanOperator.AND:
        return _conjuncts(condition.left) + _conjuncts(condition.right)
    if isinstance(condition, Parenthetical):
        inner = _conjuncts(condition.content)
        if len(inner) > 1:
            return inner
    return [condition]


def _and(parts: list[Any]) -> Any:
    return reduce(
        lambda left, right: Conditional(
            left=left, right=right, operator=BooleanOperator.AND
        ),
        parts,
    )


_UNKNOWN = object()

_COMPARE: dict[str, Callable[[Any, Any], bool]] = {
    ComparisonOperator.EQ.value: lambda a, b: a == b,
    ComparisonOperator.NE.value: lambda a, b: a != b,
    ComparisonOperator.LT.value: lambda a, b: a < b,
    ComparisonOperator.GT.value: lambda a, b: a > b,
    ComparisonOperator.LTE.value: lambda a, b: a <= b,
    ComparisonOperator.GTE.value: lambda a, b: a >= b,
}


def _literal(expr: Any) -> Any:
    """A literal expression's value (None for NULL), or `_UNKNOWN` for one
    that reads a column or is not folded here."""
    if isinstance(expr, (bool, int, float, str)):
        return expr
    if expr is MagicConstants.NULL:
        return None
    if isinstance(expr, Parenthetical):
        return _literal(expr.content)
    if isinstance(expr, Conditional):
        return _truth(expr)
    if isinstance(expr, Comparison):
        compare = _COMPARE.get(expr.operator.value)
        left, right = _literal(expr.left), _literal(expr.right)
        if compare is None or _UNKNOWN in (left, right):
            return _UNKNOWN
        if left is None or right is None:
            return None
        return compare(left, right)
    if isinstance(expr, Function) and expr.operator == FunctionType.COALESCE:
        for argument in expr.arguments:
            value = _literal(argument)
            if value is not None:
                return value
        return None
    return _UNKNOWN


def _truth(condition: Any) -> bool | None:
    """Kleene truth with every column unknown."""
    if isinstance(condition, Conditional):
        left, right = _truth(condition.left), _truth(condition.right)
        if condition.operator == BooleanOperator.AND:
            if False in (left, right):
                return False
            return True if left and right else None
        if True in (left, right):
            return True
        return False if left is False and right is False else None
    value = _literal(condition)
    return value if isinstance(value, bool) else None


def _inline_tested_totals(statement: SelectLineage, lookup: Lookup) -> SelectLineage:
    """A total the select shows and the WHERE tests by one name: the WHERE
    reads the rows before it and the select those after, so the WHERE's is
    written out, and gating the name leaves it."""
    shown = {ref.address: lookup(ref.address) for ref in statement.selection}
    totals = {
        address: Parenthetical(content=c.lineage)
        for address, c in shown.items()
        if c is not None
        and isinstance(c.lineage, AggregateWrapper)
        and c.grain.total
        and c.lineage.function.concept_arguments
    }
    if not any(
        a.address in totals
        for w in statement.where_clauses
        for a in w.conditional.concept_arguments
    ):
        return statement
    return replace(
        statement,
        where_clauses=[
            WhereClause(
                conditional=map_expression(
                    w.conditional,
                    lambda n: (
                        totals.get(n.address) if isinstance(n, ConceptRef) else None
                    ),
                )
            )
            for w in statement.where_clauses
        ],
    )


def settle_where(statement: SelectLineage, environment: Environment) -> SelectLineage:
    """The select with its always true conjuncts dropped and the totals its
    WHERE tests written out."""
    if len(statement.where_clauses) != 1:
        return statement
    statement = _inline_tested_totals(statement, _lookup(statement, environment))
    conjuncts = _conjuncts(statement.where_clauses[0].conditional)
    kept = [c for c in conjuncts if _truth(c) is not True]
    if len(kept) == len(conjuncts):
        return statement
    clauses = [WhereClause(conditional=_and(kept))] if kept else []
    return replace(statement, where_clauses=clauses)
