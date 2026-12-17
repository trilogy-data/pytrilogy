"""Which aggregates roll up from partials, and how they re-aggregate."""

from __future__ import annotations

from typing import TYPE_CHECKING

from trilogy.core.enums import FunctionType, Purpose
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs

if TYPE_CHECKING:
    from trilogy.core.models.build.conditions import BuildWhereClause
    from trilogy.core.models.build.functions import BuildFunction

# Rollable aggregates re-aggregate their precomputed per-group values into the
# coarser-grain value (`Rollup.lean`). Additive ones re-sum, so each base row
# must sit in exactly one summary group (`Rollup.sum_exact` needs `Nodup`).
# Idempotent ones re-apply themselves and tolerate a row read twice
# (`Rollup.min_exact` does not). (`trilogy.core.processing.aggregate_rollup`
# builds on this; it lives here so the datasource column lookup can use it
# without a cycle.)
ADDITIVE_ROLLUP_FUNCTIONS = {FunctionType.COUNT, FunctionType.SUM}


IDEMPOTENT_ROLLUP_FUNCTIONS = {
    FunctionType.MIN,
    FunctionType.MAX,
    FunctionType.BOOL_AND,
    FunctionType.BOOL_OR,
}


ROLLUP_REAGGREGATES = {
    **{f: FunctionType.SUM for f in ADDITIVE_ROLLUP_FUNCTIONS},
    **{f: f for f in IDEMPOTENT_ROLLUP_FUNCTIONS},
}


def rollup_operator(function: BuildFunction) -> FunctionType | None:
    """The rollable aggregate `function` computes, if any. A distinct count of
    a key is a count of it (`Cover.count_distinct_of_key_exact`): each value
    is counted once either way, so partials of one are partials of the other,
    additive wherever the grain summed away partitions the key (the guard
    every re-summed count passes, `get_rollup_concepts`)."""
    operator = function.operator
    if operator in ROLLUP_REAGGREGATES:
        return operator
    if operator != FunctionType.COUNT_DISTINCT or len(function.arguments) != 1:
        return None
    filtered = aggregate_filter(function.arguments[0])
    key = filtered[0] if filtered else function.arguments[0]
    if isinstance(key, BuildConcept) and key.purpose == Purpose.KEY:
        return FunctionType.COUNT
    return None


def rollup_reaggregate(concept: BuildConcept) -> FunctionType:
    """The function that re-aggregates `concept`'s precomputed values."""
    aggregate = concept.aggregate_lineage
    assert aggregate is not None
    operator = rollup_operator(aggregate.function)
    assert operator is not None
    return ROLLUP_REAGGREGATES[operator]


def aggregate_filter(
    argument: object,
) -> tuple[BuildConcept, BuildWhereClause] | None:
    """`(x, c)` for an aggregate argument that is `x` where `c` holds and NULL
    elsewhere: `x ? c`, or `case when c then x [else null] end`, inline or
    through a concept. Both spellings are one value per row
    (`Cover.filtered`), so discovery reads either as the pair."""
    if isinstance(argument, BuildConcept):
        return argument.lineage.concept_filter if argument.lineage else None
    if isinstance(argument, BuildConceptArgs):
        return argument.case_filter
    return None
