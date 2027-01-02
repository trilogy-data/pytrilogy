"""Which members of a key the source of an aggregate gate (`sum(v) by
supplier_id > 0`) has to hold. An aggregate is NULL for a member it has no row
of, as the join back to the gated rows pads it, unless it defaults that
member's value (`v <- coalesce(weight, 1)`)."""

from collections.abc import Sequence

from trilogy.constants import MagicConstants
from trilogy.core.enums import ComparisonOperator, Derivation
from trilogy.core.models.build.concept import BuildConcept, get_concept_arguments
from trilogy.core.models.build.condition_null_proofs import condition_proves_non_null
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.conditions import BuildComparison, BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines_all
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    is_grain_pinned,
)

from .network_nulls import takes_a_default
from .projection import iter_row_lineage


def unfiltered(value: object) -> object:
    """What a filter keeps rows of, NULL wherever its content is."""
    lineage = value.lineage if isinstance(value, BuildConcept) else value
    return lineage.content if isinstance(lineage, BuildFilterItem) else value


def aggregate_arguments(aggregate: BuildConcept) -> Sequence[object]:
    lineage = aggregate.lineage
    return (
        lineage.function.arguments if isinstance(lineage, BuildAggregateWrapper) else ()
    )


def _default_reads(aggregate: BuildConcept) -> list[BuildConcept]:
    """The columns `aggregate` defaults a value of."""
    values = [unfiltered(argument) for argument in aggregate_arguments(aggregate)]
    return [
        column
        for value in values
        if takes_a_default(value)
        for read in get_concept_arguments(value)
        for column in iter_row_lineage(read)
        if column.derivation == Derivation.ROOT
        and column.address not in aggregate.grain.components
    ]


def defaults_a_lacking_member(
    gates: Sequence[BuildConcept], environment: BuildEnvironment
) -> bool:
    """A gate defaults a value whose table may lack the member it is of
    (`supplier_id: ~supplier_id`): the member has the default all the same."""
    reads = [r for gate in gates for r in _default_reads(gate)]
    return any(
        read.address in datasource.output_lcl
        and any(c.address in (read.keys or ()) for c in datasource.partial_concepts)
        for read in reads
        for datasource in environment.datasources.values()
        if isinstance(datasource, BuildDatasource)
    )


def gated_members(
    gates: Sequence[BuildConcept],
    conditions: BuildWhereClause,
    environment: BuildEnvironment,
) -> list[BuildWhereClause]:
    """`key is not null` for each key whose members alone pass: naming none, a
    row has no value to default, and the gate rejects the NULL."""
    rejected = condition_proves_non_null(conditions.conditional)
    shared = frozenset.intersection(
        *(
            frozenset(
                g.grain.components if g.derivation == Derivation.AGGREGATE else ()
            )
            for g in gates
        )
    )
    keys = {
        key
        for gate in gates
        if gate.address in rejected and (reads := _default_reads(gate))
        for key in shared & environment.unnamed_keys
        if not any(is_grain_pinned(c) for c in iter_row_lineage(gate))
        and strict_fd_determines_all(
            environment, {key}, {k for read in reads for k in read.keys or ()}
        )
    }
    named = where_of(
        BuildComparison(
            left=environment.concepts[key],
            right=MagicConstants.NULL,
            operator=ComparisonOperator.IS_NOT,
        )
        for key in sorted(keys)
    )
    return [named] if named is not None else []
