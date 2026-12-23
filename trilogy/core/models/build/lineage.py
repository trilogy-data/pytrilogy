"""A built statement's lineage: a select and a union or rollup over a
multi-select (`BuildSelectLineage`...), a rowset, a subselect, and the grouping sets
of an aggregate."""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import AggregateGroupingMode, Purpose, SetOperator
from trilogy.core.exceptions import UnionOutputResolutionError
from trilogy.core.models.author.concept import Metadata
from trilogy.core.models.author.conditions import WhereClause
from trilogy.core.models.author.lineage import MultiSelectLineage, SelectLineage
from trilogy.core.models.build.concept import (
    BuildConceptArgs,
    BuildGrain,
    LooseBuildConceptList,
)
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.core import ArrayType, DataTyped

if TYPE_CHECKING:
    from trilogy.core.models.build.concept import BuildConcept
    from trilogy.core.models.build.conditions import BuildHavingClause, BuildWhereClause
    from trilogy.core.models.build.functions import BuildExpr, BuildOrderItem
    from trilogy.core.models.execute.cte import UnionCTE
    from trilogy.core.models.execute.cte_sources import CTESources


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

    @property
    def reads_total(self) -> bool:
        """A body's column is its row's, whatever the body read."""
        return False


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
    # see `SelectLineage.row_gate`
    row_gate: BuildWhereClause | None = field(default=None)

    @property
    def output_components(self) -> list[BuildConcept]:
        return self.selection


@dataclass(slots=True)
class BuildMultiSelectLineage(BuildConceptArgs):
    selects: list[SelectLineage]
    grain: BuildGrain
    align: BuildAlignClause
    namespace: str
    local_concepts: dict[str, BuildConcept]
    build_concept_arguments: list[BuildConcept]
    build_output_components: list[BuildConcept]
    hidden_components: set[str]
    order_by: BuildOrderBy | None = None
    limit: int | None = None
    where_clause: BuildWhereClause | None = field(default=None)
    having_clause: BuildHavingClause | None = field(default=None)
    derive: BuildDeriveClause | None = None

    @property
    def derived_concepts(self) -> set[str]:
        output = set()
        for item in self.align.items:
            output.add(item.aligned_concept)
        if self.derive:
            for ditem in self.derive.items:
                output.add(ditem.address)
        return output

    @property
    def output_components(self) -> list[BuildConcept]:
        return self.build_output_components

    @property
    def calculated_derivations(self) -> set[str]:
        output: set[str] = set()
        if not self.derive:
            return output
        for item in self.derive.items:
            output.add(item.address)
        return output

    @property
    def concept_arguments(self) -> list[BuildConcept]:
        return self.build_concept_arguments

    # these are needed to help disambiguate between parents
    def get_merge_concept(self, check: BuildConcept) -> str | None:
        for item in self.align.items:
            if check in item.concepts_lcl:
                return f"{item.namespace}.{item.alias}"
        return None

    def get_merge_concept_resolved(self, check: BuildConcept) -> str | None:
        """`get_merge_concept`, but tolerant of a scoped-join partner or
        pseudonym standing in for the authored align member. A subset/union
        join inside an arm canonicalizes the authored key onto its partner's
        address (`wr.order_number` emitted as `ws.order_number`), so the arm
        node exposes the partner column; the pairing is the same merged key by
        declaration. Mirrors `find_source`'s partner recovery on the planning
        side, so the arm re-exposes its i-th column under the union output."""
        direct = self.get_merge_concept(check)
        if direct is not None:
            return direct
        joined: set[frozenset[str]] = {
            frozenset((s, t))
            for select in self.selects
            for s, t, _ in select.scoped_joins
        }
        for item in self.align.items:
            for c in item.concepts:
                if (
                    frozenset((c.address, check.address)) in joined
                    or check.address in c.pseudonyms
                    or c.address in check.pseudonyms
                ):
                    return f"{item.namespace}.{item.alias}"
        return None

    def find_source(
        self, concept: BuildConcept, cte: CTESources | UnionCTE
    ) -> BuildConcept:
        for x in self.align.items:
            if concept.name == x.alias:
                # the CTE's own column: its lineage is what this CTE renders
                # (a pass rewrites its aggregates' arguments in place)
                for c in x.concepts:
                    if c.address in cte.output_lcl:
                        return next(
                            (o for o in cte.output_columns if o.address == c.address),
                            c,
                        )
                # A scoped join inside an arm can canonicalize an authored
                # member onto its join partner's address (`wr.order_number`
                # emitted as `ws.order_number`), so the arm CTE carries only
                # the partner column. The pairing is the same merged key by
                # declaration — accept a scoped-join partner (or pseudonym
                # twin) among the CTE outputs.
                joined: set[frozenset[str]] = {
                    frozenset((s, t))
                    for select in self.selects
                    for s, t, _ in select.scoped_joins
                }
                for c in x.concepts:
                    for out in cte.output_columns:
                        if (
                            frozenset((c.address, out.address)) in joined
                            or out.address in c.pseudonyms
                            or c.address in out.pseudonyms
                        ):
                            return out

                # a consumer folded into this CTE reads the arm column off the
                # parent it came from, where the CTE itself no longer projects it
                for c in x.concepts:
                    if cte.source_map.get(c.address):
                        return c
                # ... under its join partner's address there too
                for c in x.concepts:
                    for parent in cte.parent_ctes:
                        for out in parent.output_columns:
                            if cte.source_map.get(out.address) and (
                                frozenset((c.address, out.address)) in joined
                                or out.address in c.pseudonyms
                                or c.address in out.pseudonyms
                            ):
                                return out

        # Reaching here means this CTE can't source the column directly
        # (typically an outer aggregate grouped it away before a projection
        # re-referenced it, or a collapsed join kept it only as a pseudonym).
        # The dedicated ValueError subclass lets the renderer's candidate
        # probing recover via a pseudonym twin; unrecovered, it surfaces as an
        # internal planner error, not a "Syntax error" blaming the query.
        raise UnionOutputResolutionError(
            f"Internal planner error: could not resolve union/multiselect output "
            f"'{concept.address}' against CTE '{cte.name}' (it is not in that CTE's "
            f"outputs {sorted(cte.output_lcl.addresses)}). If this came from an "
            f"ORDER BY on a union column, order by the projected output column "
            f"instead."
        )

    @property
    def concept_arguments_are_sources(self) -> bool:
        return False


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
