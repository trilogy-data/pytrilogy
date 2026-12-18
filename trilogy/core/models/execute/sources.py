"""What a CTE reads from its sources: a source binding, an unnest, a
semi-join filter, an input restriction and the column a datasource
binds a concept to."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildParamaterizedConceptReference,
)
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.datasource.columns import RawColumnExpr

if TYPE_CHECKING:
    from trilogy.core.models.execute.cte import CTE, UnionCTE
    from trilogy.core.models.execute.datasource import QueryDatasource


def _datasource_column_for_concept(
    datasource: BuildDatasource,
    concept: BuildConcept,
) -> str | RawColumnExpr | BuildFunction | BuildAggregateWrapper | None:
    canonical_match = None
    for column in datasource.columns:
        if (
            column.concept == concept
            or column.concept.equals_at_grain_of(concept)
            or concept.address in column.concept.pseudonyms
            or column.concept.address in concept.pseudonyms
        ):
            return column.alias
        if column.concept.canonical_address == concept.canonical_address:
            canonical_match = column.alias
    if canonical_match is None:
        # Last tier: a finer-grain aggregate this scan will roll up.
        rollup = datasource.rollup_column_for(concept)
        if rollup is not None:
            return rollup.alias
    return canonical_match


@dataclass(frozen=True)
class SourceBinding:
    key: str
    node: CTE | UnionCTE | None = None
    datasource: BuildDatasource | QueryDatasource | None = None
    emitted: bool = True
    inlined: bool = False
    branch: bool = False


@dataclass
class SemiJoinFilter:
    """A generated ``key IN (SELECT key FROM <feeder>)`` restriction on an
    aggregate CTE, mirroring an INNER join that a downstream consumer applies to
    that CTE's group key.

    Restricting the set of groups an aggregate produces can never change a
    surviving group's value, so this is sound wherever the consuming join is an
    INNER equi-join on (a subset of) the group key, unlike pushing the
    consumer's predicate itself, which is only sound at the predicate's own
    grain. Emitted as a plain uncorrelated ``IN (SELECT ...)`` rather than the
    null-safe existence render: engines plan the semi-join form better, and the
    mirrored INNER join already drops NULL keys, so null-safe identity
    semantics are not what is being expressed."""

    feeder: str
    # (probe rendered in the hosting CTE, member exposed by ``feeder``)
    keys: list[tuple[BuildConcept, BuildConcept]]
    # The feeder itself, where it is no CTE of the query: rendered in place,
    # its outputs the members in key order.
    source: CTE | None = None

    @property
    def identity(self) -> tuple[str, tuple[tuple[str, str], ...]]:
        return self.feeder, tuple(
            (probe.address, member.address) for probe, member in self.keys
        )


@dataclass(frozen=True)
class ConditionPlacement:
    """Where a CTE's condition renders: atoms over the rows it reads go to
    WHERE, atoms over values it aggregates to HAVING, atoms over window
    functions it emits to QUALIFY."""

    where: BoolExpr | None = None
    having: BoolExpr | None = None
    qualify: BoolExpr | None = None


@dataclass(frozen=True)
class InputRestriction:
    """A source inner-joined to an input provider (or to another restriction
    of it) on ``keys`` (the outer source's concept, this one's): only an outer
    row with a partner among the rows of ``datasource`` that pass
    ``condition`` and ``restrictions`` reaches a row the query keeps."""

    datasource: BuildDatasource
    keys: tuple[tuple[BuildConcept, BuildConcept], ...]
    condition: BoolExpr | None = None
    restrictions: tuple[InputRestriction, ...] = ()


@dataclass(frozen=True)
class InputProvider:
    """Where a source's unpinned column inputs come from (see
    ``trilogy.core.address_inputs``): the distinct values of ``columns``
    (input column, the provider's concept) over the rows of ``datasource``
    that pass ``condition`` and have a partner in each of ``restrictions``."""

    datasource: BuildDatasource
    columns: tuple[tuple[str, BuildConcept], ...]
    condition: BoolExpr | None = None
    restrictions: tuple[InputRestriction, ...] = ()


@dataclass
class UnnestJoin:
    concepts: list[BuildConcept]
    parent: BuildFunction
    alias: str = "unnest"

    def __hash__(self):
        return self.safe_identifier.__hash__()

    def __eq__(self, other):
        if type(other) is not UnnestJoin:
            return NotImplemented
        return self.safe_identifier == other.safe_identifier

    @property
    def safe_identifier(self) -> str:
        return self.alias + "".join([str(s.address) for s in self.concepts])

    @property
    def object_to_unnest(
        self,
    ) -> BuildConcept | BuildParamaterizedConceptReference | BuildFunction:
        target = self.parent.arguments[0]
        if not isinstance(
            target,
            (BuildConcept | BuildParamaterizedConceptReference | BuildFunction),
        ):
            raise TypeError(f"Unnest join must be a concept; got {target}")
        return target
