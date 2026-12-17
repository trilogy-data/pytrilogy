"""A built statement's lineage: a select and a union or rollup over a
multi-select (`BuildSelectLineage`...), a rowset, a subselect, and the grouping sets
of an aggregate."""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import AggregateGroupingMode, Purpose, SetOperator
from trilogy.core.models.author import (
    Metadata,
    MultiSelectLineage,
    SelectLineage,
    WhereClause,
)
from trilogy.core.models.build_args import BuildConceptArgs
from trilogy.core.models.build_concept import (
    BuildAggregateWrapper,
    BuildGrain,
    BuildMultiSelectLineage,
    LooseBuildConceptList,
)
from trilogy.core.models.core import ArrayType, DataTyped

if TYPE_CHECKING:
    from trilogy.core.models.build import BuildExpr, BuildHavingClause, BuildWhereClause
    from trilogy.core.models.build_concept import BuildConcept
    from trilogy.core.models.build_items import BuildOrderItem


@dataclass(slots=True)
class BuildGroupingSets:
    """The ROLLUP/CUBE/GROUPING SETS a GroupNode groups by in place of its
    plain GROUP BY: owned by the node (and its datasource and CTE), never by
    the aggregates it computes, which stay standard to the planner."""

    mode: AggregateGroupingMode
    by: list[BuildConcept]
    sets: list[list[BuildConcept]] = field(default_factory=list)

    @property
    def keys(self) -> set[str]:
        return {c.address for c in self.by} | {c.address for s in self.sets for c in s}

    def computes(self, concept: BuildConcept) -> bool:
        """An aggregate at the pass's keys: one of its outputs."""
        lineage = concept.lineage
        return isinstance(lineage, BuildAggregateWrapper) and {
            c.address for c in lineage.by
        } == {c.address for c in self.by}

    @property
    def has_empty_set(self) -> bool:
        if self.mode in (AggregateGroupingMode.ROLLUP, AggregateGroupingMode.CUBE):
            return True
        return any(not s for s in self.sets)

    def __str__(self) -> str:
        sets = ";".join(",".join(c.address for c in s) for s in self.sets)
        return f"{self.mode.value}({','.join(c.address for c in self.by)}|{sets})"


@dataclass(slots=True)
class BuildRowsetLineage(BuildConceptArgs):
    name: str
    derived_concepts: list[str]
    select: SelectLineage | MultiSelectLineage
    scalar: bool = False


@dataclass(slots=True)
class BuildRowsetItem(DataTyped, BuildConceptArgs):
    content: BuildConcept
    rowset: BuildRowsetLineage

    def __repr__(self):
        return f"<Rowset<{self.rowset.name}>: {self.content!s}>"

    def __str__(self):
        return self.__repr__()

    @property
    def output_datatype(self):
        return self.content.datatype

    @property
    def output_purpose(self):
        return self.content.purpose

    @property
    def concept_arguments(self):
        return [self.content]


def get_grouped_aggregate_wrapper(
    concept: BuildConcept,
) -> BuildAggregateWrapper | None:
    lineage = concept.lineage
    if isinstance(lineage, BuildAggregateWrapper):
        return lineage
    if isinstance(lineage, BuildRowsetItem) and isinstance(
        lineage.content.lineage, BuildAggregateWrapper
    ):
        return lineage.content.lineage
    return None


@dataclass(slots=True)
class BuildSubselectItem(DataTyped, BuildConceptArgs):
    content: BuildConcept
    where: BuildWhereClause | None = None
    order_by: list[BuildOrderItem] = field(default_factory=list)
    limit: int | None = None
    outer_arguments: list[BuildConcept] = field(default_factory=list)

    def __repr__(self):
        return f"<Subselect: {self.content!s}>"

    def __str__(self):
        return self.__repr__()

    @property
    def output_datatype(self):
        return ArrayType(type=self.content.datatype)

    @property
    def output_purpose(self):
        return Purpose.PROPERTY

    @cached_property
    def concept_arguments(self) -> list[BuildConcept]:
        # When outer_arguments exist, only expose those to the main query.
        # Inner concepts are resolved separately in gen_subselect_node.
        if self.outer_arguments:
            return list(self.outer_arguments)
        args: list[BuildConcept] = [self.content]
        if self.where:
            args += self.where.concept_arguments
        for item in self.order_by:
            args += item.concept_arguments
        return args

    @cached_property
    def inner_concept_arguments(self) -> list[BuildConcept]:
        """Inner concepts for separate resolution in subselect node."""
        args: list[BuildConcept] = [self.content]
        if self.where:
            args += self.where.concept_arguments
        for item in self.order_by:
            args += item.concept_arguments
        if self.outer_arguments:
            outer_addrs = {a.address for a in self.outer_arguments}
            args = [a for a in args if a.address not in outer_addrs]
        return args


@dataclass(slots=True)
class BuildOrderBy:
    items: list[BuildOrderItem]

    @property
    def concept_arguments(self):
        return [x.expr for x in self.items]


@dataclass(slots=True)
class BuildAlignClause:
    items: list[BuildAlignItem]


@dataclass(slots=True)
class BuildDeriveClause:
    items: list[BuildDeriveItem]


@dataclass(slots=True)
class BuildDeriveItem:
    expr: BuildExpr
    name: str
    namespace: str = field(default=DEFAULT_NAMESPACE)

    @property
    def address(self) -> str:
        return f"{self.namespace}.{self.name}"


@dataclass(slots=True)
class BuildSelectLineage:
    selection: list[BuildConcept]
    hidden_components: set[str]
    local_concepts: dict[str, BuildConcept]
    order_by: BuildOrderBy | None = None
    limit: int | None = None
    meta: Metadata = field(default_factory=lambda: Metadata())
    grain: BuildGrain = field(default_factory=BuildGrain)
    where_clause: BuildWhereClause | None = field(default=None)
    # Ordered `then where` stages, built with the same WHERE factory as the
    # combined `where_clause` so every address aligns with it. This is THE
    # place that decides what counts as staged: populated only for a chain that
    # actually stages something (2+), because a flat where is a one-stage chain
    # that says nothing `where_clause` does not. Downstream code can therefore
    # test it for truth rather than re-deriving the length rule. Discovery uses
    # these to deliver earlier-stage atoms as input filters on later stages'
    # cross-row computations; `where_clause` stays the canonical full row gate.
    where_clauses: list[BuildWhereClause] = field(default_factory=list)
    having_clause: BuildHavingClause | None = field(default=None)
    # Author-side WHERE retained for diagnostics only (never planning). Scoped-
    # join key canonicalization rewrites `where_clause` endpoints to their group
    # representative, so reporting authored row filters needs the original.
    authored_where_clause: WhereClause | None = field(default=None)

    @property
    def output_components(self) -> list[BuildConcept]:
        return self.selection


@dataclass(slots=True)
class BuildUnionSelectLineage(BuildMultiSelectLineage):
    """Build form of a relational `union(...)`/`except(...)`/`intersect(...)`
    TVF: a positional column-stack (SQL set operation) of arm selects. Same
    arm/align machinery as the multiselect build lineage; the distinct type
    routes the planner to the union combiner (`UnionNode`) instead of the
    FULL-JOIN merge. `build_output_components` holds only the bound columns.
    For EXCEPT the arm order is semantic (left-fold)."""

    operator: SetOperator = SetOperator.UNION_ALL


@dataclass(slots=True)
class BuildRollupSelectLineage(BuildUnionSelectLineage):
    """Build form of a relational `rollup`/`cube`/`grouping sets` TVF: one arm
    select, its columns re-exposed as this relation's own outputs."""


@dataclass(slots=True)
class BuildAlignItem:
    alias: str
    concepts: list[BuildConcept]
    namespace: str = field(default=DEFAULT_NAMESPACE)
    hidden: bool = False
    concepts_lcl: LooseBuildConceptList = field(init=False)

    def __post_init__(self):
        self.concepts_lcl = LooseBuildConceptList(concepts=self.concepts)

    @property
    def aligned_concept(self) -> str:
        return f"{self.namespace}.{self.alias}"
