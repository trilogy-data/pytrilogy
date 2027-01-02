"""Null reads of a network's expressions: null-sensitive and null-absorbing."""

from __future__ import annotations

from trilogy.core.enums import ComparisonOperator, Derivation, FunctionType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildFunction,
)


def absorbs_null(concept: BuildConcept | None) -> bool:
    """A BASIC row value that takes a value where its inputs are NULL: a
    COALESCE or a CASE with an ELSE in its lineage."""
    if concept is None or concept.derivation is not Derivation.BASIC:
        return False
    return _expr_absorbs_null(concept.lineage)


def _expr_absorbs_null(expr: object) -> bool:
    if isinstance(expr, BuildConcept):
        return absorbs_null(expr)
    if isinstance(expr, BuildParenthetical):
        return _expr_absorbs_null(expr.content)
    if not isinstance(expr, BuildFunction):
        return False
    if expr.operator == FunctionType.COALESCE or (
        expr.operator == FunctionType.CASE
        and any(isinstance(arg, BuildCaseElse) for arg in expr.arguments)
    ):
        return True
    return any(_expr_absorbs_null(arg) for arg in expr.arguments)


# skip NULL arguments rather than propagate them
_NULL_SKIPPING_FUNCTIONS = frozenset(
    {
        FunctionType.COALESCE,
        FunctionType.CONCAT,
        FunctionType.CONCAT_WS,
        FunctionType.GREATEST,
        FunctionType.LEAST,
    }
)


def null_sensitive(concept: BuildConcept | None, seen: set[str] | None = None) -> bool:
    """A row value that is not NULL where its inputs are (`coalesce(x, 0)`, `x
    is null`, `concat`, a CASE with an ELSE), or an aggregate over one: under a
    `union join` it is evaluated on the padded rows, not padded after."""
    if concept is None:
        return False
    # lineage is a DAG: a concept already walked was not sensitive
    seen = set() if seen is None else seen
    if concept.address in seen:
        return False
    seen.add(concept.address)
    if concept.derivation is Derivation.AGGREGATE and isinstance(
        concept.lineage, BuildAggregateWrapper
    ):
        return any(
            _expr_null_sensitive(a, seen) for a in concept.lineage.function.arguments
        )
    if concept.derivation is not Derivation.BASIC:
        return False
    return _expr_null_sensitive(concept.lineage, seen)


def takes_a_default(expr: object) -> bool:
    """`null_sensitive`, of an expression named or written out."""
    return _expr_null_sensitive(expr, set())


def _expr_null_sensitive(expr: object, seen: set[str]) -> bool:
    if isinstance(expr, BuildConcept):
        return expr.derivation is Derivation.BASIC and null_sensitive(expr, seen)
    if isinstance(expr, BuildParenthetical):
        return _expr_null_sensitive(expr.content, seen)
    if isinstance(expr, BuildComparison):
        # membership matches by identity, so it is never NULL
        if expr.operator in (
            ComparisonOperator.IS,
            ComparisonOperator.IS_NOT,
            ComparisonOperator.IN,
            ComparisonOperator.NOT_IN,
        ):
            return True
        return _expr_null_sensitive(expr.left, seen) or _expr_null_sensitive(
            expr.right, seen
        )
    if isinstance(expr, BuildConditional):
        return _expr_null_sensitive(expr.left, seen) or _expr_null_sensitive(
            expr.right, seen
        )
    if isinstance(expr, BuildCaseWhen):
        return _expr_null_sensitive(expr.comparison, seen) or _expr_null_sensitive(
            expr.expr, seen
        )
    if isinstance(expr, BuildCaseSimpleWhen):
        return _expr_null_sensitive(expr.value_expr, seen) or _expr_null_sensitive(
            expr.expr, seen
        )
    if not isinstance(expr, BuildFunction):
        return False
    if expr.operator in _NULL_SKIPPING_FUNCTIONS or (
        expr.operator in (FunctionType.CASE, FunctionType.SIMPLE_CASE)
        and any(isinstance(arg, BuildCaseElse) for arg in expr.arguments)
    ):
        return True
    return any(_expr_null_sensitive(arg, seen) for arg in expr.arguments)
