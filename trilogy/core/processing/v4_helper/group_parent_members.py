"""Aggregates over rows that name no member of what they cover."""

from dataclasses import replace as dc_replace
from functools import reduce
from operator import add
from typing import cast

from trilogy.constants import MagicConstants
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import ComparisonOperator, Derivation, FunctionType, Purpose
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildComparison, BuildConditional
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseWhen,
    BuildExpr,
    BuildFunction,
)
from trilogy.core.models.core import arg_to_datatype
from trilogy.core.processing.nodes import StrategyNode

from .absent_key_values import adds_nothing_without
from .models import GroupAttrs
from .network_nulls import null_sensitive
from .strategy_common import _row_lineage_closure


def _is_of(value: BuildConcept, key: str, environment: BuildEnvironment) -> bool:
    """`value` is one of `key`'s members'. Not one its other keys look `key` up
    for (a tree's prediction, read by genus): the row names a tree."""
    keys = value.keys or set()
    return key in keys and not strict_fd_determines(environment, set(keys) - {key}, key)


def _unnamed_keys(
    aggregate: BuildConcept,
    group: frozenset[str],
    nullable: dict[str, BuildConcept],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The keys whose NULL rows stand for nothing `aggregate` reads (NULL is no
    member: no `weight` of a supplier) and would change it."""
    if not isinstance(aggregate.lineage, BuildAggregateWrapper):
        return []
    values = aggregate.lineage.function.concept_arguments
    if not values or not any(
        null_sensitive(read) for read in _row_lineage_closure(aggregate)
    ):
        return []
    return [
        c
        for address, c in sorted(nullable.items())
        if not c.is_nullable
        and group <= {address, ALL_ROWS_ADDRESS}
        and all(_is_of(v, address, environment) for v in values)
        and not adds_nothing_without(aggregate, address)
    ]


def _over_members(aggregate: BuildConcept, keys: list[BuildConcept]) -> BuildConcept:
    """`sum(w)` as `sum(case when <keys are not null> then w end)`."""
    lineage = aggregate.lineage
    if not keys or not isinstance(lineage, BuildAggregateWrapper):
        return aggregate
    tests: list[BuildComparison | BuildConditional] = [
        BuildComparison(
            left=key, right=MagicConstants.NULL, operator=ComparisonOperator.IS_NOT
        )
        for key in keys
    ]
    value, *rest = lineage.function.arguments
    members_only = BuildFunction(
        operator=FunctionType.CASE,
        arguments=[
            BuildCaseWhen(comparison=reduce(add, tests), expr=cast(BuildExpr, value))
        ],
        output_data_type=arg_to_datatype(value),
        output_purpose=Purpose.PROPERTY,
        arg_count=-1,
    )
    function = dc_replace(lineage.function, arguments=[members_only, *rest])
    return dc_replace(aggregate, lineage=dc_replace(lineage, function=function))


def _aggregates_over_members(
    a: GroupAttrs,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """Outputs whose aggregates read NULL on a row naming no member of what
    they cover: a line with no supplier has no weight for `coalesce(weight, 1)`
    to default. The row stays: the group of no supplier holds no other. A group
    of another key reads the default on its own rows (`docs/grain_pin.md`)."""
    if a.derivation != Derivation.AGGREGATE:
        return outputs
    group = frozenset(a.grain_components)
    nullable = {c.address: c for p in parents for c in p.nullable_concepts}
    return [
        (
            _over_members(c, _unnamed_keys(c, group, nullable, environment))
            if c.address in primary_addrs
            else c
        )
        for c in outputs
    ]
