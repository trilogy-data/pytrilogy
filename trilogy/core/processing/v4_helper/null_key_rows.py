"""The rows of an aggregate's input whose key is NULL, kept apart through the
dedup to the grain it reads."""

from collections.abc import Mapping
from functools import reduce

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    FunctionType,
    Purpose,
)
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_null_proofs import (
    concepts_implied_non_null,
    gather_non_null_proofs,
)
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseWhen,
    BuildConceptArgs,
    BuildFilterItem,
    BuildFunction,
)
from trilogy.core.processing.aggregate_rollup import sourced_function_arguments
from trilogy.core.processing.nodes import StrategyNode

from .constants import REPEAT_BLIND_AGGREGATES
from .network_nulls import expr_null_sensitive
from .projection import (
    concept_satisfiable,
    lineage_crosses_row_shape_barrier,
    renderable_addresses,
    widen_projection,
)
from .strategy_common import _concept_at


def _row_leaves(arg: object) -> list[BuildConcept]:
    if isinstance(arg, BuildConcept):
        return [arg]
    return list(arg.concept_arguments) if isinstance(arg, BuildConceptArgs) else []


def _valued_off_its_key(arg: object) -> bool:
    """`arg` takes a value where its key is NULL (`case ... else 'other'` on a
    line with no return), named or inline. A key ranges over its members, and an
    inner aggregate has one row for its NULL group: neither is such a value."""
    if isinstance(arg, BuildConcept):
        if arg.purpose == Purpose.KEY:
            return False
        if isinstance(arg.lineage, BuildFilterItem):
            return _valued_off_its_key(arg.lineage.content)
    return expr_null_sensitive(arg, set()) and not any(
        c.derivation == Derivation.AGGREGATE or lineage_crosses_row_shape_barrier(c)
        for c in _row_leaves(arg)
    )


def _null_where(concept: BuildConcept, key: str, nullable: set[str]) -> bool:
    """`concept` is NULL on every row whose `key` is: the key, a column of it,
    or a value either makes NULL."""
    if concept.address == key:
        return True
    if concept.lineage is None:
        keys = concept.grain.components
        return key in keys and keys <= nullable
    return _is_null_where(concept.lineage, key, nullable)


def _is_null_where(value: object, key: str, nullable: set[str]) -> bool:
    if isinstance(value, BuildConcept):
        return _null_where(value, key, nullable)
    if isinstance(value, BuildFilterItem):
        return _is_null_where(value.content, key, nullable)
    implied = concepts_implied_non_null(value)
    return any(
        _null_where(c, key, nullable)
        for c in _row_leaves(value)
        if c.address in implied
    )


def _never_true_where(when: BuildCaseWhen, key: str, nullable: set[str]) -> bool:
    proven = gather_non_null_proofs(when.comparison)
    return any(
        _null_where(c, key, nullable)
        for c in when.concept_arguments
        if c.address in proven
    )


def _adds_nothing_where(
    value: object, key: str, nullable: set[str], summed: bool
) -> bool:
    """An aggregate reads nothing from `value` where `key` is NULL: it is NULL
    there, or a 0 that a sum adds (`case when <key> is not null then 1 else 0`)."""
    if summed and type(value) in (int, float) and value == 0:
        return True
    if _is_null_where(value, key, nullable):
        return True
    if isinstance(value, BuildConcept):
        value = value.lineage
    if isinstance(value, (BuildFilterItem, BuildParenthetical)):
        return _adds_nothing_where(value.content, key, nullable, summed)
    if not isinstance(value, BuildFunction):
        return False
    if value.operator == FunctionType.COALESCE:
        return all(
            _adds_nothing_where(a, key, nullable, summed) for a in value.arguments
        )
    return value.operator == FunctionType.CASE and all(
        (
            isinstance(arm, BuildCaseWhen)
            and (
                _never_true_where(arm, key, nullable)
                or _adds_nothing_where(arm.expr, key, nullable, summed)
            )
        )
        or (
            isinstance(arm, BuildCaseElse)
            and _adds_nothing_where(arm.expr, key, nullable, summed)
        )
        for arm in value.arguments
    )


def _null_keys_counted_by_row(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    input_grain: frozenset[str],
    nullable: set[str],
    partials: Mapping[str, BuildConcept],
) -> set[str]:
    """Input-grain keys whose NULL rows are each counted. None where another
    argument is not keyed by them all: it has one value over several of those
    rows, which would then repeat."""
    counted: set[str] = set()
    read: list[set[str]] = []
    for concept in outputs:
        if (
            concept.address not in primary_addrs
            or not isinstance(concept.lineage, BuildAggregateWrapper)
            or concept.lineage.function.operator in REPEAT_BLIND_AGGREGATES
        ):
            continue
        for arg in sourced_function_arguments(concept, partials):
            keys = {k for c in _row_leaves(arg) for k in c.grain.components}
            if keys:
                read.append(keys)
            if _valued_off_its_key(arg):
                summed = concept.lineage.function.operator == FunctionType.SUM
                counted |= {
                    k
                    for k in keys & input_grain & nullable
                    if not _adds_nothing_where(arg, k, nullable, summed)
                }
    return counted if all(counted <= keys for keys in read) else set()


def _row_key_where_null(
    row_key: BuildConcept, keys: list[BuildConcept]
) -> BuildConcept:
    """`case when <key> is null then <row_key> end`"""
    tests: list[BuildComparison | BuildConditional] = [
        BuildComparison(
            left=key, right=MagicConstants.NULL, operator=ComparisonOperator.IS
        )
        for key in keys
    ]
    lineage = BuildFunction(
        operator=FunctionType.CASE,
        arguments=[
            BuildCaseWhen(
                comparison=reduce(
                    lambda a, b: BuildConditional(
                        left=a, right=b, operator=BooleanOperator.OR
                    ),
                    tests,
                ),
                expr=row_key,
            )
        ],
        output_data_type=row_key.datatype,
        output_purpose=Purpose.PROPERTY,
        arg_count=-1,
    )
    name = "_".join(
        ["_null_key_row", row_key.safe_address, *(k.safe_address for k in keys)]
    )
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=row_key.datatype,
        purpose=Purpose.PROPERTY,
        build_is_aggregate=False,
        derivation=Derivation.BASIC,
        lineage=lineage,
        grain=BuildGrain(components={row_key.address}),
    )


def null_key_row_columns(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    input_grain: frozenset[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """Columns that hold a row's own key where its input-grain key is NULL, and
    NULL elsewhere. Those rows name no one entity, so each is counted: a dedup
    grouped on these too keeps them apart, and still reads each entity once."""
    columns: list[BuildConcept] = []
    for parent in parents:
        resolved = parent.resolve()
        counted = _null_keys_counted_by_row(
            outputs,
            primary_addrs,
            input_grain,
            {c.address for c in resolved.nullable_concepts},
            environment.partial_sources,
        )
        keys = [c for a in sorted(counted) if (c := _concept_at(environment, a))]
        row_keys = [
            c
            for a in sorted(resolved.grain.components - input_grain)
            if not strict_fd_determines(environment, set(input_grain), a)
            and (c := _concept_at(environment, a))
        ]
        if not keys or not row_keys:
            continue
        available = renderable_addresses(parent)
        held = [_row_key_where_null(row_key, keys) for row_key in row_keys]
        if not all(concept_satisfiable(c, available) for c in held):
            continue
        for column in held:
            environment.concepts.setdefault(column.address, column)
        widen_projection(
            parent,
            held,
            input_candidates=[*keys, *row_keys],
            available_addresses=available,
        )
        columns.extend(held)
    return columns
