"""The decisions a render makes about what a CTE reads: which source a
concept comes off, whether it is a rollup, a column or its lineage, which
existence source a membership reads, which column a join key is.

Each is made here once. The renderer formats the answer as SQL
(`trilogy.dialect.base`); the read resolver records it as a read
(`trilogy.dialect.read_resolution`)."""

from __future__ import annotations

from collections.abc import Callable, Container
from dataclasses import dataclass, field
from datetime import date, datetime
from enum import Enum
from typing import Any

from trilogy.constants import PRESENCE_MARKER_PREFIX, MagicConstants
from trilogy.core.enums import AggregateGroupingMode, FunctionType, UnnestMode
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildParamaterizedConceptReference,
)
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildParenthetical,
    BuildSubselectComparison,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.core import ArrayType, ListWrapper, TupleWrapper
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
from trilogy.core.models.execute.joins import GuardTerm, Join
from trilogy.core.models.execute.pairs import ConceptPair
from trilogy.core.models.execute.sources import _datasource_column_for_concept
from trilogy.core.processing.aggregate_rollup import at_own_grain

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
    FILTERED_PARTIAL = "filtered_partial"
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


def stored_unfiltered_partial(
    cte: CTE | UnionCTE, concept: BuildConcept
) -> bool | None:
    """Whether the table `cte` scans `concept`, an `agg(x ? c)`, off stores
    the unfiltered `agg(x)` and not the value; None when it scans none."""
    sources = set(cte.source_map.get(concept.address, []))
    for datasource in cte.source.datasources:
        if isinstance(datasource, BuildDatasource) and (
            {datasource.name, datasource.safe_identifier} & sources
        ):
            return (
                datasource.aggregate_column_for(concept) is None
                and datasource.filtered_column_for(concept) is not None
            )
    return None


def filtered_partial(cte: CTE | UnionCTE, c: BuildConcept) -> bool:
    """`agg(x ? c)` at the grain of the summary rows this CTE scans without
    grouping: each row is its group's one partial, so the value is the CASE
    over it (`Cover.filtered_own_grain_exact`)."""
    return (
        isinstance(cte, CTE)
        and not cte.group_to_grain
        and c.filtered_rollup is not None
        and any(
            r.address == c.address and at_own_grain(r, cte.grain)
            for r in cte.rollup_concepts
        )
        and stored_unfiltered_partial(cte, c) is True
    )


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
    if filtered_partial(cte, c):
        return ConceptForm.FILTERED_PARTIAL, c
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


def unwrap_parenthetical(e: Any) -> Any:
    while isinstance(e, BuildParenthetical):
        e = e.content
    return e


def is_build_row_tuple(x: Any) -> bool:
    """True for a ROW_TUPLE operand of composite (row-wise) membership."""
    return isinstance(x, BuildFunction) and x.operator == FunctionType.ROW_TUPLE


def parameterized_list_value(
    ref: BuildParamaterizedConceptReference,
) -> ListWrapper[Any] | TupleWrapper[Any] | None:
    """The literal element list behind a parameterized array constant, if any."""
    lineage = ref.concept.lineage
    if (
        isinstance(lineage, BuildFunction)
        and lineage.arguments
        and isinstance(lineage.arguments[0], (ListWrapper, TupleWrapper))
    ):
        return lineage.arguments[0]
    return None


class MembershipForm(Enum):
    COMPOSITE = "composite"  # a row tuple in a tuple of set columns
    ROW_ARRAY = "row_array"  # a list held on this row
    EXISTENCE = "existence"  # a concept read off its existence source
    VALUE_LIST = "value_list"
    PARAMETER = "parameter"  # a bound parameter
    EXPRESSION = "expression"


def membership_form(
    e: BuildComparison,
    binds: Callable[[BuildParamaterizedConceptReference], bool],
) -> tuple[MembershipForm, Any]:
    """How a membership test renders, and the set side that form reads: the
    unwrapped right side, or the value list an inlined parameter holds."""
    right: Any = unwrap_parenthetical(e.right)
    if (
        isinstance(e.left, BuildFunction)
        and is_build_row_tuple(e.left)
        and is_build_row_tuple(right)
    ):
        return MembershipForm.COMPOSITE, right
    if isinstance(right, BuildConcept):
        # An array-valued set (`x in split(s, ',')`) holds a list per row;
        # only a subselect reads it off an existence source.
        if isinstance(right.datatype, ArrayType) and not isinstance(
            e, BuildSubselectComparison
        ):
            return MembershipForm.ROW_ARRAY, right
        return MembershipForm.EXISTENCE, right
    if isinstance(right, BuildParamaterizedConceptReference):
        literal = parameterized_list_value(right)
        if literal is not None and not binds(right):
            # inlined rather than bound: it is a plain value list, and the
            # portable `in (a, b, c)` beats unnesting an array literal
            return MembershipForm.VALUE_LIST, literal
        return MembershipForm.PARAMETER, right
    if isinstance(right, (ListWrapper, TupleWrapper)):
        return MembershipForm.VALUE_LIST, right
    return MembershipForm.EXPRESSION, right


_LITERALS = (int, float, str, bool, date, datetime)


def null_literal(value: Any) -> bool:
    return value is None or value is MagicConstants.NULL


def value_list(right: ListWrapper[Any] | TupleWrapper[Any]) -> tuple[list[Any], bool]:
    """A value list's elements, and whether all are literals: those keep the
    flat `IN (…)` form and read nothing."""
    # TupleWrapper carries its elements on .val; ListWrapper IS a list
    elements = list(right.val) if isinstance(right, TupleWrapper) else list(right)
    return elements, all(isinstance(x, _LITERALS) or null_literal(x) for x in elements)


def existence_expression_concepts(
    right: Any, cte: CTE | UnionCTE | None
) -> list[BuildConcept]:
    """The concepts an expression set side (`x in (rs.col::string)`) reads
    off existence sources; empty unless every one is existence-sourced, when
    the expression is a local scalar and renders inline."""
    if not isinstance(right, BuildFunction) or cte is None:
        return []
    concepts = list(right.concept_arguments)
    if any(c.address not in cte.existence_source_map for c in concepts):
        return []
    return concepts


def one_existence_from(from_clauses: set[str]) -> str | None:
    """The one FROM an expression's existence subselect reads. None when its
    concepts split across sources or read an inlined parent's physical
    columns (`<base> as <target>`), which a rendered expression cannot be
    redirected to."""
    if len(from_clauses) != 1:
        return None
    (from_clause,) = from_clauses
    return None if " as " in from_clause else from_clause


_SELECTS_AN_ALIAS = (
    UnnestMode.CROSS_APPLY,
    UnnestMode.SNOWFLAKE,
    UnnestMode.CROSS_JOIN_UNNEST,
    UnnestMode.PRESTO,
)


def select_columns(
    cte: CTE, unnest_mode: UnnestMode
) -> tuple[list[BuildConcept], list[BuildConcept]]:
    """The visible outputs a select list renders, and those it projects by
    alias: under a cross apply the unnest is derived in the join."""
    aliased: list[BuildConcept] = []
    if unnest_mode in _SELECTS_AN_ALIAS:
        aliased = list(cte.join_derived_concepts)
    by_alias = {c.address for c in aliased}
    visible = [c for c in cte.output_columns if c.address not in cte.hidden_concepts]
    return (
        [c for c in visible if c.address not in by_alias],
        [c for c in aliased if c.address not in cte.hidden_concepts],
    )


def grouping_keys(cte: CTE | UnionCTE) -> list[list[BuildConcept]] | None:
    """The key lists of a ROLLUP/CUBE (one) or GROUPING SETS (one a set);
    None for a plain group by. A keyless grouping mode is one grand-total
    set (`ROLLUP ()` is a syntax error) and groups plainly."""
    spec = cte.grouping_sets if isinstance(cte, CTE) else None
    if spec is None or not (spec.by or spec.sets):
        return None
    if spec.mode is AggregateGroupingMode.GROUPING_SETS:
        return [list(grouping_set) for grouping_set in spec.sets]
    return [list(spec.by)]


def matches_select_positions(cte: CTE | UnionCTE, by_position: bool) -> bool:
    """Whether the group by looks a key's select position up by its render,
    so renders every selected column to compare."""
    return by_position or grouping_keys(cte) is not None


def renders_group_key(
    concept: BuildConcept, by_position: bool, selected: Container[str]
) -> bool:
    """A grouping-set key in the select list is written as its position."""
    return not (by_position and concept.address in selected)
