"""A CTE's fields (`CTEFields`) and its sources: its base, its parents
and the datasources folded into it."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from trilogy.constants import CONFIG
from trilogy.core.constants import CONSTANT_DATASET
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    LooseBuildConceptList,
)
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.lineage import BuildGroupingSets, BuildOrderBy
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.filters import collapsed_filters
from trilogy.core.models.execute.joins import Join, NamedSource
from trilogy.core.models.execute.sources import _datasource_column_for_concept
from trilogy.utility import UniqueList, assume_unique, unique

if TYPE_CHECKING:
    from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
    from trilogy.core.models.execute.sources import (
        InputProvider,
        SemiJoinFilter,
        UnnestJoin,
    )


@dataclass
class RenderScope:
    """What a CTE's FROM clause names, held for one render: every column
    read asks for it, and deriving it walks every join and parent."""

    inlined_alias_map: dict[str, str] | None = None
    from_scope_aliases: frozenset[str] | None = None


@dataclass
class CTEFields(NamedSource):
    """A CTE's fields. Every CTE is one (`CTE`, `DatasourceCTE`); a
    `UnionCTE` is not."""

    name: str
    source: QueryDatasource
    output_columns: UniqueList[BuildConcept]
    source_map: dict[str, list[str]]
    grain: BuildGrain
    group_to_grain: bool = False
    existence_source_map: dict[str, list[str]] = field(default_factory=dict)
    # Generated semi-join restrictions (see SemiJoinFilter). Deliberately not
    # part of ``condition``: these are derived row restrictions, not authored
    # predicates, and must stay invisible to the condition-rewriting rules
    # (pushdown, dedup, nullability refinement) that reason about author intent.
    semi_join_filters: list[SemiJoinFilter] = field(default_factory=list)
    parent_ctes: UniqueList[CTE | UnionCTE] = field(default_factory=UniqueList)
    joins: list[Join | UnnestJoin] = field(default_factory=list)
    condition: BoolExpr | None = None
    partial_concepts: list[BuildConcept] = field(default_factory=list)
    rollup_concepts: list[BuildConcept] = field(default_factory=list)
    nullable_concepts: list[BuildConcept] = field(default_factory=list)
    join_derived_concepts: list[BuildConcept] = field(default_factory=list)
    hidden_concepts: set[str] = field(default_factory=set)
    # See `QueryDatasource.region_zero_filled` and `.zero_filled`.
    region_zero_filled: frozenset[str] = frozenset()
    zero_filled: frozenset[str] = frozenset()
    # See `QueryDatasource.distinct_counts`.
    distinct_counts: frozenset[str] = frozenset()
    # See `QueryDatasource.at_grain_aggregates`.
    at_grain_aggregates: frozenset[str] = frozenset()
    # See `QueryDatasource.partial_sources`.
    partial_sources: dict[str, BuildConcept] = field(default_factory=dict)
    # See `QueryDatasource.grouping_sets`.
    grouping_sets: BuildGroupingSets | None = None
    # The filters this CTE collapses to its grain (`collapsed_filters`),
    # decided on the grain it is born with; None until then.
    collapsed_filters: frozenset[str] | None = None
    order_by: BuildOrderBy | None = None
    limit: int | None = None
    # The statement's final CTE whose select pairs constants with rows: its
    # FROM is joined onto one row, so an empty source still returns the
    # constants (`select tree_id, 1` is `(NULL, 1)` over no trees).
    pad_rows: bool = False
    # A select's or rowset body's last CTE that may be no row where the select
    # still is one: its result is joined onto one row, which holds the
    # aggregates over no rows.
    pad_total: bool = False
    # What that row holds, for a value that is not NULL, and the unfiltered
    # one-row CTEs its stored scalars are read off.
    padded_row: dict[str, Any] = field(default_factory=dict)
    padded_scalars: list[NamedSource] = field(default_factory=list)
    # A CTE of a keyless select's aggregates alone over a one-row input that
    # may be none: it aggregates, so no input row is one row over no rows,
    # where a collapse to the row's own values is none.
    total_over_kept: bool = False
    # A CTE with no keys holding a keyless select's own total: it is one row
    # over no input rows, never the empty group a keyed select drops.
    keeps_empty_total: bool = False
    # A keyless rowset body's constants, its aggregates unread: still one row.
    total_of_constants: bool = False
    # The final CTE of a select that pads nothing under its own WHERE: that
    # WHERE filters a body's padded row like any other row.
    where_filters_total: bool = False
    # The final CTE's HAVING atoms folded into its condition: they filter the
    # completed rows, a padded total's own included.
    completed_atoms: list[BoolExpr] = field(default_factory=list)
    # The values read off the CTEs in `row_marks`, as the row padded beside a
    # total holds them; it is the row none of those CTEs marks.
    padded_values: dict[str, Any] = field(default_factory=dict)
    row_marks: list[str] = field(default_factory=list)
    # Its FROM marks its own base's rows: the base is a table, or padded there.
    marks_base: bool = False
    # Selects a `ROW_MARK` column for a reader's `row_marks`: a constant, or
    # the mark this CTE reads off its own.
    marks_rows: bool = False
    # Its `ROW_MARK` is on every row it returns, one it padded itself too.
    marks_result: bool = False
    base_name_override: Address | str | None = None
    base_alias_override: str | None = None
    # Datasource leaves folded into this consumer by inline-datasource.
    # Render-only: deliberately *not* in ``parent_ctes`` so optimizer rules
    # see the consumer exactly as if the datasource were scanned directly.
    inlined_parents: list[DatasourceCTE] = field(default_factory=list)
    # For a CTE reading a source whose inputs a joined source supplies: that
    # source, and (once the query runs, where a call cannot be made per row)
    # the distinct input values, one dict of input column -> value each.
    input_provider: InputProvider | None = None
    input_values: list[dict[str, Any]] | None = None
    _render_scope: RenderScope | None = field(
        default=None, init=False, repr=False, compare=False
    )

    def __post_init__(self):
        if len(self.join_derived_concepts) > 1:
            raise NotImplementedError(
                "Multiple join derived concepts not yet supported."
            )
        # Own the list: callers pass a node's or a source's, which the
        # optimizers grow in place.
        self.output_columns = assume_unique(list(self.output_columns))
        if self.collapsed_filters is None:
            self.collapsed_filters = collapsed_filters(self)


class CTESources(CTEFields):
    """A CTE's sources: its base and its alias, its parents, and the datasources
    folded into it."""

    if TYPE_CHECKING:

        def source_key_for(self, source: str | CTE | UnionCTE) -> str: ...

    @property
    def identifier(self):
        return self.name

    @property
    def safe_identifier(self):
        return self.name

    @property
    def output_lcl(self) -> LooseBuildConceptList:
        return LooseBuildConceptList(concepts=self.output_columns)

    @property
    def comment(self) -> str:
        base = f"Target: {self.grain!s}. Group: {self.group_to_grain}"
        base += f" Source: {self.source.source_type}. Grains: {[str(ds.grain) for ds in self.parent_ctes]}"
        if self.parent_ctes:
            base += f" References: {', '.join([x.name for x in self.parent_ctes])}."
        if self.joins and CONFIG.comments.joins:
            base += f"\n-- Joins: {', '.join([str(x) for x in self.joins])}."
        if self.partial_concepts and CONFIG.comments.partial:
            base += (
                f"\n-- Partials: {', '.join([str(x) for x in self.partial_concepts])}."
            )
        if self.rollup_concepts:
            base += (
                f"\n-- Rollups: {', '.join([str(x) for x in self.rollup_concepts])}."
            )
        if CONFIG.comments.source_map:
            base += f"\n-- Source Map: {self.source_map}."
        base += f"\n-- Output: {', '.join([str(x) for x in self.output_columns])}."
        if self.source.input_concepts:
            base += f"\n-- Inputs: {', '.join([str(x) for x in self.source.input_concepts])}."
        if self.hidden_concepts:
            base += f"\n-- Hidden: {', '.join([str(x) for x in self.hidden_concepts])}."
        if self.nullable_concepts and CONFIG.comments.nullable:
            base += (
                f"\n-- Nullable: {', '.join([str(x) for x in self.nullable_concepts])}."
            )
        base += "\n"
        return base

    @property
    def relevant_base_ctes(self):
        return self.parent_ctes

    @property
    def is_root_datasource(self) -> bool:
        base = self.source.base_datasource
        return isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET

    @property
    def source_address(self) -> Address | str:
        if self.base_name_override:
            return self.base_name_override
        base = self.source.base_datasource
        if isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET:
            if isinstance(base.address, Address):
                return base.address
            return base.safe_location
        elif len(self.source.datasources) == 1 and len(self.parent_ctes) == 1:
            return self.parent_ctes[0].name
        elif self.relevant_base_ctes:
            return self.relevant_base_ctes[0].name
        return self.source.name

    @property
    def base_name(self) -> str:
        addr = self.source_address
        if isinstance(addr, Address):
            return addr.location
        return addr

    @property
    def quote_address(self) -> bool:
        base = self.source.base_datasource
        if isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET:
            if isinstance(base.address, Address):
                return not base.address.is_query
            return True
        if not self.source.datasources:
            return False
        # No explicit base: the first listed datasource decides quoting.
        first = self.source.datasources[0]
        if isinstance(first, BuildDatasource):
            if isinstance(first.address, Address):
                return not first.address.is_query
            return True
        return True

    @property
    def base_alias(self) -> str:
        if self.base_alias_override:
            return self.base_alias_override
        base = self.source.base_datasource
        if isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET:
            return base.identifier
        elif self.relevant_base_ctes:
            return self.relevant_base_ctes[0].name
        elif self.parent_ctes:
            return self.parent_ctes[0].name
        return self.name

    def get_concept(self, address: str) -> BuildConcept | None:
        for cte in self.parent_ctes:
            if address in cte.output_columns:
                match = [x for x in cte.output_columns if x.address == address].pop()
                if match:
                    return match

        for array in [self.source.input_concepts, self.source.output_concepts]:
            match_list = [x for x in array if x.address == address]
            if match_list:
                return match_list.pop()
        match_list = [x for x in self.output_columns if x.address == address]
        if match_list:
            return match_list.pop()
        return None

    def _plan_of(self, source: str) -> str:
        """The plan a source name stands for: a parent CTE's name is drawn
        from the session's name map, so choosing by it follows history."""
        for parent in self.parent_ctes:
            if parent.name == source:
                return parent.source.identifier
        return source

    @property
    def inlined_alias_map(self) -> dict[str, str]:
        """Map inlined CTE names to the raw table aliases this consumer emits."""
        scope = self._render_scope
        if scope is None:
            return self._inlined_alias_map()
        if scope.inlined_alias_map is None:
            scope.inlined_alias_map = self._inlined_alias_map()
        return scope.inlined_alias_map

    @contextmanager
    def frozen_scope(self) -> Iterator[None]:
        """Derive this CTE's FROM scope once inside the block. Sound while
        its joins and parents do not change, as under one render."""
        if self._render_scope is not None:
            yield
            return
        self._render_scope = RenderScope()
        try:
            yield
        finally:
            self._render_scope = None

    def _inlined_alias_map(self) -> dict[str, str]:
        used: set[str] = {p.name for p in self.parent_ctes}
        mapping: dict[str, str] = {}
        for p in sorted(self.inlined_parents, key=lambda x: x.name):
            token = p.datasource.safe_identifier
            if token in used:
                token = p.name
            used.add(token)
            mapping[p.name] = token
        return mapping

    def resolve_render_alias(self, source: str) -> str:
        """Translate a source_map token into the SQL alias to emit."""
        return self.inlined_alias_map.get(source, source)

    def dependency_nodes(
        self,
        include_inlined: bool = False,
    ) -> list[CTE | UnionCTE]:
        # The node list of source_bindings without building the bindings: the
        # optimizer walks this per CTE per rule pass.
        nodes: list[CTE | UnionCTE] = list(self.parent_ctes)
        if include_inlined:
            nodes.extend(self.inlined_parents)
        return nodes

    def add_dependency(self, parent: CTE | UnionCTE) -> None:
        self.parent_ctes = unique(self.parent_ctes + [parent], "name")

    def add_inlined_datasource(self, parent: DatasourceCTE) -> str:
        existing = {p.name for p in self.inlined_parents}
        if parent.name not in existing:
            self.inlined_parents.append(parent)
        return self.source_key_for(parent)

    def inlined_parent_for_source(self, source: str) -> DatasourceCTE | None:
        for p in self.inlined_parents:
            if source in {p.name, p.datasource.safe_identifier}:
                return p
        return None

    def inlined_parent_providing(self, concept: BuildConcept) -> DatasourceCTE | None:
        """An inlined datasource exposing ``concept`` as a raw column."""
        for p in self.inlined_parents:
            if _datasource_column_for_concept(p.datasource, concept) is not None:
                return p
        return None

    def renders_inline(self, node: CTE | UnionCTE) -> bool:
        """Whether this consumer renders ``node`` as a folded raw datasource."""
        return self.inlined_parent_for_source(node.name) is not None
