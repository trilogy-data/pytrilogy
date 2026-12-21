"""A keyless select's totals read the WHERE's population
(`formal/Trilogy/Population.lean`).

A select with no keys and a total is one row whatever its WHERE keeps: its
scalars are filled in, and each total reads the rows the WHERE kept at its
argument's grain. Two of those populations have no rows the plan can host the
WHERE on:

- a condition over scalars alone (`where fun > 50`) holds of every row or of
  none, so it empties every total's population, never the select's row;
- a scalar argument (`sum(1)`, `count(fun)`) has one record, present when the
  WHERE kept any row.

A WHERE conjunct true with every column unknown is true of every row
(`independent_truth_suffices`), so it is dropped: `where true or x > 100`
keeps the select's row over no records.

The two scalar populations become a CASE around the total, `CASE WHEN <scalar conditions> AND
<population exists> THEN agg ELSE <agg over nothing> END`, the population's
existence a `by *` count of the rest of the WHERE's rows, which the plan does
read under the WHERE.
"""

from collections.abc import Callable
from dataclasses import replace
from functools import reduce
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.construction.concepts import arbitrary_to_concept
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    FunctionType,
    Granularity,
)
from trilogy.core.functions.factory import FunctionFactory
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    Parenthetical,
    SubselectComparison,
    WhereClause,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    CaseElse,
    CaseWhen,
    FilterItem,
    Function,
)
from trilogy.core.models.author.lineage import SelectLineage
from trilogy.core.models.environment.environment import Environment

ZERO_ON_EMPTY = (FunctionType.COUNT, FunctionType.COUNT_DISTINCT)

Lookup = Callable[[str], Concept | None]


def _lookup(statement: SelectLineage, environment: Environment) -> Lookup:
    def find(address: str) -> Concept | None:
        return statement.local_concepts.get(address) or environment.concepts.get(
            address
        )

    return find


def _is_scalar(concept: Concept | None, lookup: Lookup) -> bool:
    """A value of the `<*>` grain that reads no population: a constant, a
    stored `<*>` root, or an expression over them."""
    if concept is None or concept.granularity != Granularity.SINGLE_ROW:
        return False
    if concept.derivation in (Derivation.CONSTANT, Derivation.ROOT):
        return True
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    return _reads_scalars(concept.lineage, lookup)


def _reads_scalars(expr: Any, lookup: Lookup) -> bool:
    return all(_is_scalar(lookup(a.address), lookup) for a in expr.concept_arguments)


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
        try:
            return compare(left, right)
        except TypeError:
            return _UNKNOWN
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


def _scalar_condition(condition: Any, lookup: Lookup) -> bool:
    return not isinstance(condition, SubselectComparison) and _reads_scalars(
        condition, lookup
    )


def _global(aggregate: AggregateWrapper) -> bool:
    return all(b.address == ALL_ROWS_ADDRESS for b in aggregate.by)


class _Gate:
    def __init__(
        self,
        environment: Environment,
        lookup: Lookup,
        scalar: list[Any],
        rest: list[Any],
    ):
        self.factory = FunctionFactory(environment)
        self.lookup = lookup
        self.scalar = scalar
        self.exists = (
            Comparison(
                left=AggregateWrapper(
                    function=self.factory.create_function(
                        [
                            FilterItem(
                                content=1, where=WhereClause(conditional=_and(rest))
                            )
                        ],
                        FunctionType.COUNT,
                    ),
                    by=[environment.concepts[ALL_ROWS_ADDRESS].reference],
                ),
                right=0,
                operator=ComparisonOperator.GT,
            )
            if rest
            else None
        )

    def total(self, aggregate: AggregateWrapper) -> Any:
        if not _global(aggregate):
            return aggregate
        conditions = list(self.scalar)
        if self.exists is not None and _reads_scalars(aggregate.function, self.lookup):
            conditions.append(self.exists)
        if not conditions:
            return aggregate
        empty = (
            0 if aggregate.function.operator in ZERO_ON_EMPTY else MagicConstants.NULL
        )
        return self.factory.create_function(
            [
                CaseWhen(comparison=_and(conditions), expr=aggregate),
                CaseElse(expr=empty),
            ],
            FunctionType.CASE,
        )

    def expr(self, expr: Any) -> Any:
        """The expression with each outermost total gated."""
        if isinstance(expr, AggregateWrapper):
            return self.total(expr)
        if isinstance(expr, Function):
            return replace(expr, arguments=[self.expr(a) for a in expr.arguments])
        if isinstance(expr, (Parenthetical,)):
            return replace(expr, content=self.expr(expr.content))
        if isinstance(expr, CaseWhen):
            return replace(
                expr, comparison=self.expr(expr.comparison), expr=self.expr(expr.expr)
            )
        if isinstance(expr, CaseElse):
            return replace(expr, expr=self.expr(expr.expr))
        if isinstance(expr, (Comparison, Conditional)):
            return replace(expr, left=self.expr(expr.left), right=self.expr(expr.right))
        return expr


def _contains_total(expr: Any) -> bool:
    if isinstance(expr, AggregateWrapper):
        return _global(expr)
    if isinstance(expr, Function):
        return any(_contains_total(a) for a in expr.arguments)
    if isinstance(expr, Parenthetical):
        return _contains_total(expr.content)
    if isinstance(expr, (CaseWhen, CaseElse)):
        return _contains_total(expr.expr)
    if isinstance(expr, (Comparison, Conditional)):
        return _contains_total(expr.left) or _contains_total(expr.right)
    return False


def _keyless_with_totals(statement: SelectLineage, lookup: Lookup) -> bool:
    outputs = [lookup(ref.address) for ref in statement.selection]
    return all(
        c is not None
        and c.granularity == Granularity.SINGLE_ROW
        and c.derivation != Derivation.ROWSET
        for c in outputs
    ) and any(
        c is not None
        and c.address in statement.local_concepts
        and _contains_total(c.lineage)
        for c in outputs
    )


def _gated_locals(
    statement: SelectLineage, environment: Environment, gate: _Gate
) -> dict[str, Concept] | None:
    """The local concepts with each total gated, or None if none changed."""
    local = dict(statement.local_concepts)
    changed = False
    for address, concept in statement.local_concepts.items():
        if concept.lineage is None or not _contains_total(concept.lineage):
            continue
        lineage = gate.expr(concept.lineage)
        if lineage == concept.lineage:
            continue
        changed = True
        local[address] = arbitrary_to_concept(
            lineage,
            environment,
            namespace=concept.namespace,
            name=concept.name,
            metadata=concept.metadata,
        )
    return local if changed else None


def scope_totals(statement: SelectLineage, environment: Environment) -> SelectLineage:
    """The select with its independently true conjuncts dropped and, keyless,
    its scalar conditions and scalar-argument totals rewritten to read the
    WHERE's population."""
    if len(statement.where_clauses) != 1:
        return statement
    parts = [
        p
        for p in _conjuncts(statement.where_clauses[0].conditional)
        if _truth(p) is not True
    ]
    lookup = _lookup(statement, environment)
    if not parts:
        return replace(statement, where_clauses=[])
    if not _keyless_with_totals(statement, lookup):
        if len(parts) == len(_conjuncts(statement.where_clauses[0].conditional)):
            return statement
        return replace(statement, where_clauses=[WhereClause(conditional=_and(parts))])
    scalar = [p for p in parts if _scalar_condition(p, lookup)]
    rest = [p for p in parts if not _scalar_condition(p, lookup)]
    local = _gated_locals(
        statement, environment, _Gate(environment, lookup, scalar, rest)
    )
    if statement.having_clause is not None or statement.grouping is not None:
        return replace(statement, where_clauses=[WhereClause(conditional=_and(parts))])
    if local is None and not scalar:
        return replace(statement, where_clauses=[WhereClause(conditional=_and(parts))])
    return replace(
        statement,
        local_concepts=local or statement.local_concepts,
        where_clauses=[WhereClause(conditional=_and(rest))] if rest else [],
    )
