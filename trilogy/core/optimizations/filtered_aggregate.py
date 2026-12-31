from dataclasses import replace

from trilogy.core.enums import NULL_STRICT_FUNCTIONS, FunctionType, JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import (
    decompose_condition,
    is_null_literal,
)
from trilogy.core.models.build.condition_null_proofs import condition_proves_non_null
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildParenthetical,
    BuildWhereClause,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseWhen,
    BuildFilterItem,
    BuildFunction,
)
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.core.optimizations.utils import append_condition
from trilogy.core.processing.consumer_proofs import (
    NULL_IGNORING_AGGREGATES,
    filtered_aggregate,
)
from trilogy.utility import assume_unique


def _remove_filter(
    cte: CTE, concept: BuildConcept, filtered: BuildConcept, item: BuildFilterItem
) -> None:
    """Swap ``concept`` in ``cte`` for a copy aggregating the unfiltered content;
    the concept itself is shared with every other holder of it."""
    assert isinstance(concept.lineage, BuildAggregateWrapper)
    assert isinstance(item.content, BuildConcept)
    function = replace(
        concept.lineage.function,
        arguments=[
            item.content if argument is filtered else argument
            for argument in concept.lineage.function.arguments
        ],
    )
    unfiltered = replace(concept, lineage=replace(concept.lineage, function=function))
    # same-address swaps keep each list unique
    cte.output_columns = assume_unique(
        [unfiltered if c.address == concept.address else c for c in cte.output_columns]
    )
    cte.source.output_concepts = assume_unique(
        [
            unfiltered if c.address == concept.address else c
            for c in cte.source.output_concepts
        ]
    )


def _global_rollup_ignores_null_groups(
    consumer: CTE, aggregate_addresses: set[str]
) -> bool:
    if (
        not consumer.group_to_grain
        or consumer.group_concepts
        or consumer.condition is not None
    ):
        return False
    outputs = [
        concept
        for concept in consumer.output_columns
        if not consumer.source_map.get(concept.address)
    ]
    if not outputs:
        return False
    for concept in outputs:
        lineage = concept.lineage
        if (
            not isinstance(lineage, BuildAggregateWrapper)
            or lineage.function.operator not in NULL_IGNORING_AGGREGATES
        ):
            return False
        arguments = {
            argument.address
            for argument in lineage.function.arguments
            if isinstance(argument, BuildConcept)
        }
        if not arguments or not arguments.issubset(aggregate_addresses):
            return False
    return True


def _reads_unwired_set(cte: CTE, where: BuildWhereClause, required: set[str]) -> bool:
    """A membership renders against the CTE holding its set. The CTE that
    computed the filtered column was wired to one; this one may name none, or
    the row parent the column passed through, which joins no set."""
    rows = {source for address in required for source in cte.source_map[address]}
    return any(
        not (wired := cte.existence_source_map.get(member.address))
        or not rows.isdisjoint(wired)
        for group in where.existence_arguments
        for member in group
    )


# evaluated at their anchors' grain, so not a filter on this row
_ROW_STRICT_FUNCTIONS = NULL_STRICT_FUNCTIONS - {
    FunctionType.GROUP,
    FunctionType.GRAIN_PIN,
}


def _single_branch(case: BuildFunction) -> BuildCaseWhen | None:
    """The WHEN of a ``case when p then x else null end``."""
    when, *rest = case.arguments
    if not isinstance(when, BuildCaseWhen):
        return None
    if all(isinstance(r, BuildCaseElse) and is_null_literal(r.expr) for r in rest):
        return when
    return None


def _row_filters(value: object) -> list[BoolExpr]:
    """Conditions true of every row on which ``value`` is not NULL."""
    if isinstance(value, BuildParenthetical):
        return _row_filters(value.content)
    if isinstance(value, BuildConcept):
        return _row_filters(value.lineage)
    if isinstance(value, BuildFilterItem):
        return [
            *decompose_condition(value.where.conditional),
            *_row_filters(value.content),
        ]
    if not isinstance(value, BuildFunction):
        return []
    if value.operator == FunctionType.CASE:
        when = _single_branch(value)
        if when is None:
            return []
        return [*decompose_condition(when.comparison), *_row_filters(when.expr)]
    if value.operator not in _ROW_STRICT_FUNCTIONS:
        return []
    return [atom for argument in value.arguments for atom in _row_filters(argument)]


def _aggregate_filters(concept: BuildConcept) -> list[BoolExpr]:
    """Conditions a row must pass to add anything to ``concept``."""
    lineage = concept.lineage
    if (
        not isinstance(lineage, BuildAggregateWrapper)
        or lineage.function.operator not in NULL_IGNORING_AGGREGATES
        or len(lineage.function.arguments) != 1
    ):
        return []
    return _row_filters(lineage.function.arguments[0])


def _bound_row_condition(cte: CTE, atom: BoolExpr) -> bool:
    where = BuildWhereClause(conditional=atom)
    return (
        bool(where.row_arguments)
        and not where.existence_arguments
        and all(cte.source_map.get(arg.address) for arg in where.row_arguments)
    )


def _applied_filters(cte: CTE | UnionCTE) -> list[BoolExpr]:
    """Conditions ``cte`` or anything it reads applies: predicate pushdown may
    have moved one this rule placed, and it is not to be placed again."""
    applied: list[BoolExpr] = []
    seen: set[str] = set()
    todo: list[CTE | UnionCTE] = [cte]
    while todo:
        node = todo.pop()
        if node.name in seen:
            continue
        seen.add(node.name)
        if isinstance(node, UnionCTE):
            todo.extend(node.internal_ctes)
        elif node.condition is not None:
            applied.extend(decompose_condition(node.condition))
        todo.extend(node.dependency_nodes())
    return applied


def _shared_filters(cte: CTE, aggregates: list[BuildConcept]) -> list[BoolExpr]:
    """Conditions every aggregate reads its rows through and ``cte`` can
    evaluate, less those already applied."""
    first, *rest = [_aggregate_filters(concept) for concept in aggregates]
    applied = _applied_filters(cte)
    shared: list[BoolExpr] = []
    for atom in first:
        if (
            all(atom in filters for filters in rest)
            and atom not in applied
            and atom not in shared
            and _bound_row_condition(cte, atom)
        ):
            shared.append(atom)
    return shared


def _empty_groups_rejected(
    cte: CTE, aggregate_addresses: set[str], consumers: list[CTE | UnionCTE]
) -> bool:
    if cte.condition is not None and aggregate_addresses.intersection(
        condition_proves_non_null(cte.condition)
    ):
        return True
    return bool(consumers) and all(
        isinstance(consumer, CTE)
        and (
            (
                consumer.condition is not None
                and bool(
                    aggregate_addresses.intersection(
                        condition_proves_non_null(consumer.condition)
                    )
                )
            )
            or _global_rollup_ignores_null_groups(consumer, aggregate_addresses)
        )
        for consumer in consumers
    )


class PushFilteredAggregateInput(OptimizationRule):
    """Apply the filters a group's aggregates share before grouping, when the
    groups that leaves empty are rejected."""

    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if not isinstance(cte, CTE) or not cte.group_to_grain:
            return False, None
        aggregates = [
            concept
            for concept in cte.output_columns
            if concept.is_aggregate and not cte.source_map.get(concept.address)
        ]
        if not aggregates:
            return False, None
        if not _empty_groups_rejected(
            cte,
            {concept.address for concept in aggregates},
            inverse_map.get(cte.name, []),
        ):
            return False, None
        if self._replace_filter(cte, aggregates):
            return True, None
        shared = _shared_filters(cte, aggregates)
        for atom in shared:
            cte.condition = append_condition(cte.condition, atom)
        return bool(shared), None

    @staticmethod
    def _replace_filter(cte: CTE, aggregates: list[BuildConcept]) -> bool:
        """Move one filter common to every aggregate into the WHERE outright."""
        filtered = [
            match
            for concept in aggregates
            if (match := filtered_aggregate(concept)) is not None
        ]
        if len(filtered) != len(aggregates):
            return False
        where = filtered[0][1].where
        if any(item.where.conditional != where.conditional for _, item in filtered):
            return False
        required = {
            argument.address
            for _, item in filtered
            for argument in [
                *item.content_concept_arguments,
                *item.where.row_arguments,
            ]
        }
        if not required or any(not cte.source_map.get(address) for address in required):
            return False
        if _reads_unwired_set(cte, where, required):
            return False
        for concept, (argument, item) in zip(aggregates, filtered):
            _remove_filter(cte, concept, argument, item)
        cte.condition = append_condition(cte.condition, where.conditional)
        return True


def _filtered_count(
    concept: BuildConcept,
) -> tuple[BuildConcept, BuildFilterItem] | None:
    """As `_filtered_aggregate`, restricted to COUNT."""
    lineage = concept.lineage
    if not isinstance(lineage, BuildAggregateWrapper):
        return None
    if lineage.function.operator != FunctionType.COUNT:
        return None
    return filtered_aggregate(concept)


def _reads_source(
    cte: CTE, concept: BuildConcept, source: str, seen: frozenset[str] = frozenset()
) -> bool:
    """True when rendering ``concept`` in ``cte`` reaches a column of ``source``.

    Follows ``CTE.render_binding``: a bound column reads its
    ``CTE.column_reads``, and an unbound one reads through its lineage or
    through a pseudonym sibling this CTE does bind."""
    if concept.address in seen:
        return False
    seen = seen | {concept.address}
    reads = cte.column_reads(concept)
    if reads:
        return any(read == source for _, read in reads)
    lineage = concept.lineage
    if lineage is not None:
        return any(
            _reads_source(cte, argument, source, seen)
            for argument in lineage.concept_arguments
        )
    return any(
        _reads_source(cte, other, source, seen)
        for other in cte.output_columns
        if other.canonical_address == concept.canonical_address
        or other.address in concept.pseudonyms
        or concept.address in other.pseudonyms
    )


def _other_right_readers(cte: CTE, aggregate: BuildConcept, source: str) -> bool:
    """True when anything but ``aggregate`` reads ``source``.

    Moving the filter onto the ON predicate leaves the count alone but stops a
    rejected right row from matching, so every other column read from that side
    renders NULL where it used to render the row's value."""
    readers = [
        concept
        for concept in cte.output_columns
        if concept.address != aggregate.address
    ]
    if cte.condition is not None:
        readers.extend(cte.condition.concept_arguments)
    for item in cte.order_by.items if cte.order_by else []:
        readers.extend(item.concept_arguments)
    return any(_reads_source(cte, concept, source) for concept in readers)


class PushFilteredCountIntoJoin(OptimizationRule):
    """Move a sole filtered COUNT onto its LEFT JOIN's ON predicate."""

    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        # ungrouped, the COUNT renders per row, and a predicate moved onto the
        # ON changes which rows there are, not just the count
        if not isinstance(cte, CTE) or not cte.group_to_grain:
            return False, None
        joins = [join for join in cte.joins if isinstance(join, Join)]
        aggregates = [concept for concept in cte.output_columns if concept.is_aggregate]
        if len(joins) != 1 or len(aggregates) != 1:
            return False, None
        join = joins[0]
        if join.join_type != JoinType.LEFT_OUTER:
            return False, None
        match = _filtered_count(aggregates[0])
        if match is None:
            return False, None
        filtered, item = match
        right_source = cte.source_key_for(join.right)
        required = {
            argument.address
            for argument in [
                *item.content_concept_arguments,
                *item.where.row_arguments,
            ]
        }
        if not required or any(
            right_source not in cte.source_map.get(address, ()) for address in required
        ):
            return False, None
        if _other_right_readers(cte, aggregates[0], right_source):
            return False, None
        _remove_filter(cte, aggregates[0], filtered, item)
        join.condition = append_condition(join.condition, item.where.conditional)
        return True, None
