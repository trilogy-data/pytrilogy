"""The decisions a render makes about what a CTE reads: which source a
concept comes off, whether it is a rollup, a column or its lineage, which
existence source a membership reads, which column a join key is.

Each is made here once. The renderer formats the answer as SQL
(`trilogy.dialect.base`); the read resolver records it as a read
(`trilogy.dialect.read_resolution`)."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from trilogy.constants import PRESENCE_MARKER_PREFIX
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
from trilogy.core.models.execute.joins import GuardTerm, Join
from trilogy.core.models.execute.pairs import ConceptPair
from trilogy.core.models.execute.sources import _datasource_column_for_concept

ColumnAlias = str | RawColumnExpr | BuildFunction | BuildAggregateWrapper


@dataclass(frozen=True)
class ColumnRead:
    """The parent columns a concept reads, as (concept, source); more than
    one renders coalesced. `inlined` is the folded datasource supplying it as
    a raw column when no source is mapped."""

    reads: list[tuple[BuildConcept, str]] = field(default_factory=list)
    inlined: DatasourceCTE | None = None


def column_read(cte: CTE | UnionCTE, c: BuildConcept) -> ColumnRead | None:
    """`c` read off this CTE's sources; None when it has none."""
    if isinstance(cte, CTE):
        reads = cte.column_reads(c)
    else:
        reads = [(c, s) for s in cte.source_map.get(c.address, [])]
    if reads:
        return ColumnRead(reads=reads)
    # No mapped source, but an inlined datasource may still expose the
    # concept as a raw column (not in its pruned projection).
    inlined = cte.inlined_parent_providing(c) if isinstance(cte, CTE) else None
    return ColumnRead(inlined=inlined) if inlined is not None else None


class ConceptForm(Enum):
    PLANNED_ROLLUP = "planned_rollup"
    UNGROUPED_ROLLUP = "ungrouped_rollup"
    LINEAGE = "lineage"
    COLUMN = "column"


def planned_rollup(cte: CTE | UnionCTE, c: BuildConcept) -> BuildConcept | None:
    """The copy of `c` this CTE planned the rollup of, when it rolls one up."""
    if not cte.group_to_grain:
        return None
    return next((r for r in cte.rollup_concepts if r.address == c.address), None)


def _ungrouped_rollup_partial(
    cte: CTE | UnionCTE, c: BuildConcept
) -> BuildConcept | None:
    """A rollup whose group was skipped (its parent already sits at the
    target grain, one partial per group) is its partial's value; a parent
    holding the rollup itself is read as usual."""
    if not isinstance(cte, CTE) or cte.group_to_grain:
        return None
    partial = cte.partial_sources.get(c.address)
    if partial is None:
        return None
    parents = {p.name: p for p in cte.parent_ctes}
    sources = cte.source_map.get(c.address, [])
    if not sources or any(
        (p := parents.get(s)) is None or p.get_concept(c.address) is not None
        for s in sources
    ):
        return None
    return partial if column_read(cte, partial) is not None else None


def concept_form(
    cte: CTE | UnionCTE, c: BuildConcept
) -> tuple[ConceptForm, BuildConcept]:
    """How `c` renders in `cte`, and the concept that form reads: the planned
    copy of a rollup, an ungrouped rollup's partial, else `c`. A concept this
    CTE does not source renders from its lineage; a pseudonym twin that is
    sourced is the caller's choice, not this one."""
    planned = planned_rollup(cte, c)
    if planned is not None:
        return ConceptForm.PLANNED_ROLLUP, planned
    partial = _ungrouped_rollup_partial(cte, c)
    if partial is not None:
        return ConceptForm.UNGROUPED_ROLLUP, partial
    if c.lineage and not cte.source_map.get(c.address, []):
        return ConceptForm.LINEAGE, c
    return ConceptForm.COLUMN, c


def union_arm(lineage: BuildFunction, cte: CTE | UnionCTE) -> BuildConcept | None:
    """The arm of a union this CTE holds; None where it holds none (ordering
    by the union's output) and the column is read by name."""
    for argument in lineage.arguments:
        if (
            isinstance(argument, BuildConcept)
            and argument.address in cte.output_columns
        ):
            return argument
    return None


def existence_alias(target: str, cte: CTE | UnionCTE | None) -> str:
    """The name a membership subselect reads its set under. Reusing an alias
    the outer FROM already binds would shadow it, so the probe would read the
    subselect's own rows instead of the outer row."""
    if isinstance(cte, CTE) and target in cte.from_scope_aliases():
        return f"{target}_set"
    return target


@dataclass(frozen=True)
class ExistenceSource:
    """Where a membership's set side reads a concept: the source's key in
    this CTE, the name the subselect reads it under, and the folded
    datasource it is when inlined. `target` is None when nothing sources it."""

    target: str | None
    alias: str = ""
    inlined: DatasourceCTE | None = None
    mapped: bool = True

    @property
    def from_clause(self) -> str | None:
        """What tells one existence source from another."""
        if self.target is None:
            return None
        if self.inlined is not None:
            return f"{self.inlined.datasource.safe_location} as {self.alias}"
        return (
            self.target
            if self.alias == self.target
            else f"{self.target} as {self.alias}"
        )


def existence_source(
    rc: BuildConcept, cte: CTE | UnionCTE, preferred: str | None = None
) -> ExistenceSource:
    """`preferred` pins the source: a composite tuple's common one."""
    mapped = rc.address in cte.existence_source_map or rc.address in cte.source_map
    if rc.address in cte.existence_source_map:
        lookup = cte.existence_source_map[rc.address]
    else:
        lookup = cte.source_map.get(rc.address, [])
    target = preferred or (lookup[0] if lookup else None)
    if target is None:
        return ExistenceSource(target=None, mapped=mapped)
    inlined = cte.inlined_parent_for_source(target) if isinstance(cte, CTE) else None
    if inlined is not None and isinstance(cte, CTE):
        target = cte.source_key_for(target)
    return ExistenceSource(
        target=target, alias=existence_alias(target, cte), inlined=inlined
    )


@dataclass(frozen=True)
class JoinSide:
    """One side of a join key as its consumer reads it: the consumer's own
    instance of the parent, the alias it is read under and its column there."""

    parent: CTE | UnionCTE
    alias: str
    column: ColumnAlias


def join_side(
    consumer: CTE | UnionCTE, side: CTE | UnionCTE, concept: BuildConcept
) -> JoinSide:
    parent = consumer.parent_instance(side)
    column: ColumnAlias = (
        consumer.column_for(parent, concept)
        if isinstance(consumer, CTE)
        else concept.safe_address
    )
    return JoinSide(parent=parent, alias=consumer.alias_of(parent), column=column)


def guard_side(consumer: CTE | UnionCTE, term: GuardTerm) -> JoinSide:
    side = join_side(consumer, term.node, term.concept)
    if PRESENCE_MARKER_PREFIX in term.concept.address and not isinstance(
        side.column, str
    ):
        # inlined, the constant would test itself, not the side's row
        raise ValueError(f"Presence marker {term.concept.address} lost its column")
    return side


def local_left_key(
    consumer: CTE | UnionCTE, join: Join, pair: ConceptPair
) -> tuple[str, str] | None:
    """The (alias, column) of a left key pinned to the consumer's own base
    datasource. A key that also resolves through a hoisted dim would
    otherwise COALESCE the fact FK with the dim's own key into a
    tautological ON clause (a cross join)."""
    local = join.left_local
    sources = (
        consumer.source_map.get(pair.left.address)
        if isinstance(consumer, CTE)
        else None
    )
    if not isinstance(local, BuildDatasource) or not sources or len(sources) < 2:
        return None
    column = _datasource_column_for_concept(local, pair.left)
    return (local.safe_identifier, column) if isinstance(column, str) else None
