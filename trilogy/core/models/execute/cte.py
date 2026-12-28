from __future__ import annotations

from dataclasses import dataclass, field, replace

from trilogy.constants import DEFAULT_NAMESPACE, logger
from trilogy.core.constants import CONSTANT_DATASET
from trilogy.core.enums import Derivation, Granularity
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    LooseBuildConceptList,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.build.lineage import BuildOrderBy
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.execute.cte_grouping import CTEGrouping
from trilogy.core.models.execute.cte_reads import INVALID_ALIAS_PREFIX
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.filters import _same_conjunction
from trilogy.core.models.execute.joins import (
    Join,
    NamedSource,
    _fold_rejoined_base,
    coalesce_duplicate_joins,
)
from trilogy.core.models.execute.merges import merge_ctes
from trilogy.core.models.execute.sources import (
    ConditionPlacement,
    SourceBinding,
    _datasource_column_for_concept,
)
from trilogy.core.utility import safe_quote
from trilogy.utility import UniqueList, assume_unique, unique


class CTE(CTEGrouping):
    @classmethod
    def from_datasource(cls, datasource: BuildDatasource) -> DatasourceCTE:
        qds = QueryDatasource.from_datasource(datasource)
        return DatasourceCTE(
            name=datasource.name,
            source=qds,
            output_columns=qds.output_concepts,
            source_map={
                c.address: [datasource.safe_identifier] for c in qds.output_concepts
            },
            grain=datasource.grain,
            partial_concepts=datasource.partial_concepts,
            nullable_concepts=datasource.nullable_concepts,
            hidden_concepts={c.address for c in datasource.hidden_concepts},
            base_alias_override=datasource.safe_identifier,
            datasource=datasource,
        )

    def inline_parent_datasource(self, parent: CTE, force_group: bool = False) -> bool:
        """Fold a single-datasource parent into this consumer.

        The parent QDS is replaced by its ``BuildDatasource`` in
        ``source.datasources``, ``base_datasource`` and the source maps are
        repointed, and the parent leaves ``parent_ctes``, so downstream
        optimizer rules (predicate placement, ``is_root_datasource``, grouping)
        see the consumer as if the datasource were scanned directly. The folded
        leaf is parked on ``inlined_parents`` and rendered from the raw
        datasource in this consumer's scope.
        """
        if not isinstance(parent, DatasourceCTE):
            return False
        qds_being_inlined = parent.source
        ds_being_inlined = parent.datasource
        existing_aliases = {
            x.safe_identifier
            for x in self.source.datasources
            if x is not qds_being_inlined
        }
        inline_datasource = ds_being_inlined
        if ds_being_inlined.safe_identifier in existing_aliases:
            inline_datasource = replace(
                ds_being_inlined, name=parent.name, namespace=DEFAULT_NAMESPACE
            )
        self.source.datasources = sorted(
            [
                inline_datasource,
                *[
                    x
                    for x in self.source.datasources
                    if x is not qds_being_inlined
                    and x.safe_identifier != inline_datasource.safe_identifier
                ],
            ],
            key=lambda ds: ds.identifier,
        )
        if (
            self.source.base_datasource is not None
            and self.source.base_datasource.safe_identifier
            == qds_being_inlined.safe_identifier
        ):
            self.source.base_datasource = inline_datasource
        if self.base_name == parent.name:
            self.base_name_override = inline_datasource.safe_location
            self.base_alias_override = inline_datasource.safe_identifier
        # An entry the consumer only carried as metadata (never rendered off
        # this parent) names a column the raw table lacks: drop it rather than
        # point it at the table, where a later pass would trust it.
        renders = set(inline_datasource.output_lcl.addresses)
        for c in inline_datasource.output_concepts:
            renders |= c.pseudonyms
        for k, v in list(self.source_map.items()):
            if parent.safe_identifier not in v:
                continue
            kept = [x for x in v if x != parent.safe_identifier]
            if k in renders:
                kept.append(inline_datasource.safe_identifier)
            if kept:
                self.source_map[k] = kept
            else:
                del self.source_map[k]
        for k, v in self.existence_source_map.items():
            self.existence_source_map[k] = [
                inline_datasource.safe_identifier if x == parent.safe_identifier else x
                for x in v
            ]
        for k in inline_datasource.output_lcl.addresses:
            if self.source_map.get(k):
                continue
            self.source_map[k] = [inline_datasource.safe_identifier]
        self.parent_ctes = assume_unique(
            [x for x in self.parent_ctes if x.safe_identifier != parent.safe_identifier]
        )
        if force_group:
            self.regroup(True)
        rendered_parent = parent
        if inline_datasource is not ds_being_inlined:
            rendered_parent = replace(parent, datasource=inline_datasource)
        self.add_inlined_datasource(rendered_parent)
        return True

    def __add__(self, other: CTE | UnionCTE):
        return self.merge(other)

    def merge(self, other: CTE | UnionCTE, merge_parents: bool = True) -> CTE:
        """Fold `other`, a copy of this CTE, into it. A caller that merges
        every CTE of the tree by name itself passes `merge_parents=False`:
        merging the parents here as well repeats that work at every depth."""
        if isinstance(other, UnionCTE):
            # ValueError asserted by tests/test_execute_models.py.
            raise ValueError("cannot merge CTE and union CTE")  # noqa: TRY004
        logger.info('Merging two copies of CTE "%s"', self.name)
        if self.grain != other.grain:
            error = (
                "Attempting to merge two ctes of different grains"
                f" {self.name} {other.name} grains {self.grain} {other.grain}| {self.group_to_grain} {other.group_to_grain}| {self.output_lcl} {other.output_lcl}"
            )
            raise ValueError(error)
        if not _same_conjunction(self.condition, other.condition):
            error = (
                "Attempting to merge two ctes with different conditions"
                f" {self.name} {other.name} conditions {self.condition} {other.condition}"
            )
            raise ValueError(error)
        mutually_hidden = set()
        for concept in self.hidden_concepts:
            if concept in other.hidden_concepts:
                mutually_hidden.add(concept)
        self.partial_concepts = unique(
            self.partial_concepts + other.partial_concepts, "address"
        )
        parents = self.parent_ctes + other.parent_ctes
        self.parent_ctes = (
            merge_ctes(parents) if merge_parents else unique(parents, "name")
        )
        self.inlined_parents = unique(
            self.inlined_parents + other.inlined_parents, "name"
        )

        self.source_map = {**self.source_map, **other.source_map}

        self.output_columns = unique(
            self.output_columns + other.output_columns, "address"
        )
        self.joins = _fold_rejoined_base(
            coalesce_duplicate_joins(unique(self.joins + other.joins, "unique_id")),
            self.base_name,
        )
        self.rollup_concepts = unique(
            self.rollup_concepts + other.rollup_concepts, "address"
        )
        self.join_derived_concepts = unique(
            self.join_derived_concepts + other.join_derived_concepts, "address"
        )

        self.source.source_map = {**self.source.source_map, **other.source.source_map}
        self.source.output_concepts = unique(
            self.source.output_concepts + other.source.output_concepts, "address"
        )
        self.source.rollup_concepts = unique(
            self.source.rollup_concepts + other.source.rollup_concepts, "address"
        )
        self.nullable_concepts = unique(
            self.nullable_concepts + other.nullable_concepts, "address"
        )
        self.region_zero_filled = self.region_zero_filled | other.region_zero_filled
        self.zero_filled = self.zero_filled | other.zero_filled
        self.collapsed_filters = self.collapsed | other.collapsed
        self.distinct_counts = self.distinct_counts | other.distinct_counts
        self.at_grain_aggregates = self.at_grain_aggregates | other.at_grain_aggregates
        self.partial_sources = {**self.partial_sources, **other.partial_sources}
        self.hidden_concepts = mutually_hidden
        self.existence_source_map = {
            **self.existence_source_map,
            **other.existence_source_map,
        }
        self.semi_join_filters = unique(
            self.semi_join_filters + other.semi_join_filters, "identity"
        )
        # copies of one logical CTE carry the same limit; keep it
        if self.limit is None:
            self.limit = other.limit

        return self

    @property
    def aggregates_all_rows(self) -> bool:
        """A total: it aggregates whatever rows it reads to one, shows no
        column of theirs, and so is one row over none of them."""
        return (
            not self.grain.components
            and self.grouping_sets is None
            and (self.render_from_clause or self.condition is not None)
            and all(
                c.granularity == Granularity.SINGLE_ROW
                for c in self.output_columns
                if c.address not in self.hidden_concepts
            )
            and any(
                self.computes_total(c)
                for c in self.output_columns
                if self.group_to_grain or c.address not in self.hidden_concepts
            )
        )

    def computes_total(self, c: BuildConcept) -> bool:
        if any(c.address == r.address for r in self.rollup_concepts):
            return True
        if self.source_map.get(c.address) or c.lineage is None:
            return False
        return isinstance(c.lineage, BuildAggregateWrapper) or any(
            self.computes_total(a) for a in c.lineage.concept_arguments
        )

    @property
    def render_from_clause(self) -> bool:
        if (
            all(c.derivation == Derivation.CONSTANT for c in self.output_columns)
            and not self.parent_ctes
            and not self.group_to_grain
        ):
            return False
        # if we don't need to source any concepts from anywhere
        # render without from
        # most likely to happen from inlining constants
        if not any(v for v in self.source_map.values()) and not self._reads_kept_rows:
            return False
        base = self.source.base_datasource
        return not (isinstance(base, BuildDatasource) and base.name == CONSTANT_DATASET)

    @property
    def _reads_kept_rows(self) -> bool:
        """A sole parent that filters or limits decides how many rows this CTE
        has, even when every column renders inline (a constant rowset under a
        HAVING that keeps nothing). So does one that holds a row at most: it
        may hold none, once pushdown moved its WHERE below it or a gate it
        joins keeps nothing. A join decides it whatever its columns are."""
        if any(isinstance(j, Join) for j in self.joins):
            return True
        if len(self.parent_ctes) != 1:
            return False
        parent = self.parent_ctes[0]
        if not isinstance(parent, CTE):
            return False
        if parent.condition is not None or parent.limit is not None:
            return True
        return parent.render_from_clause and (
            parent.at_most_one_row
            or any(isinstance(p, CTE) and p.condition for p in parent.parent_ctes)
        )

    @property
    def at_most_one_row(self) -> bool:
        """Whether this CTE holds one row at most: no FROM, a group with no
        key, or a join of such CTEs (one may hold none)."""
        if self.group_to_grain and not self.group_concepts:
            return True
        if (
            self.parent_ctes
            and not self.inlined_parents
            and not any(isinstance(d, BuildDatasource) for d in self.source.datasources)
            and all(isinstance(p, CTE) and p.at_most_one_row for p in self.parent_ctes)
        ):
            return True
        return not self.render_from_clause

    def source_bindings(self, include_inlined: bool = True) -> list[SourceBinding]:
        bindings = [
            SourceBinding(
                key=parent.name,
                node=parent,
                datasource=(
                    parent.datasource
                    if isinstance(parent, DatasourceCTE)
                    else parent.source
                ),
                emitted=True,
            )
            for parent in self.parent_ctes
        ]
        if include_inlined:
            bindings.extend(
                SourceBinding(
                    key=self.source_key_for(parent),
                    node=parent,
                    datasource=parent.datasource,
                    emitted=False,
                    inlined=True,
                )
                for parent in self.inlined_parents
            )
        return bindings

    def source_key_for(self, source: str | CTE | UnionCTE) -> str:
        if isinstance(source, str):
            return self.resolve_render_alias(source)
        if isinstance(source, DatasourceCTE) and self.renders_inline(source):
            return self.resolve_render_alias(source.name)
        return source.name

    def replace_dependency(self, old: CTE, new: CTE | UnionCTE) -> None:
        # `new` may already be a parent
        self.parent_ctes = unique(
            [
                new if x.safe_identifier == old.safe_identifier else x
                for x in self.parent_ctes
            ],
            "name",
        )
        if isinstance(new, DatasourceCTE):
            self.inlined_parents = [
                new if x.safe_identifier == old.safe_identifier else x
                for x in self.inlined_parents
            ]
        else:
            self.inlined_parents = [
                x
                for x in self.inlined_parents
                if x.safe_identifier != old.safe_identifier
            ]
        old_keys = {old.safe_identifier, old.name}
        if isinstance(old, DatasourceCTE):
            old_keys.add(old.datasource.safe_identifier)
        new_key = self.source_key_for(new)
        for k, v in self.source_map.items():
            if isinstance(v, list):
                self.source_map[k] = [new_key if x in old_keys else x for x in v]
        for k, v in self.existence_source_map.items():
            if isinstance(v, list):
                self.existence_source_map[k] = [
                    new_key if x in old_keys else x for x in v
                ]
        self.semi_join_filters = unique(
            [
                replace(semi, feeder=new.name) if semi.feeder in old_keys else semi
                for semi in self.semi_join_filters
            ],
            "identity",
        )
        if self.base_alias_override == old.safe_identifier:
            self.base_alias_override = new.safe_identifier
        if self.base_name_override == old.safe_identifier:
            self.base_name_override = new.safe_identifier
        for join in self.joins:
            if not isinstance(join, Join):
                continue
            join.repoint(
                lambda node: (
                    new if node.safe_identifier == old.safe_identifier else node
                )
            )

    def column_for(
        self, node: CTE | UnionCTE, concept: BuildConcept
    ) -> str | RawColumnExpr | BuildFunction | BuildAggregateWrapper:
        """Column this consumer should read from ``node``."""
        if isinstance(node, DatasourceCTE) and self.renders_inline(node):
            return node.consumer_column(concept)
        return concept.safe_address

    def parent_instance(self, node: CTE | UnionCTE) -> CTE | UnionCTE:
        """This CTE's own parent instance for ``node``.

        Joins keep their own node references, which are *not* the same
        objects inline moved into ``inlined_parents``. Resolve back to this
        CTE's own instance so inlined state is read from a single source of
        truth."""
        for binding in self.source_bindings(include_inlined=True):
            if binding.node is not None and binding.node.name == node.name:
                return binding.node
        return node

    def alias_of(self, node: CTE | UnionCTE) -> str:
        """Alias token this CTE references ``node``'s columns by."""
        if isinstance(node, DatasourceCTE) and self.renders_inline(node):
            return self.source_key_for(node)
        return self.source_key_for(node.name)

    def reference_of(self, node: CTE | UnionCTE, quote_character: str) -> str:
        """FROM/JOIN source text for ``node`` as seen from this CTE.

        A normal CTE is referenced by name; an inlined ``DatasourceCTE``
        renders its raw table directly under the resolved alias."""
        node = self.parent_instance(node)
        q = quote_character
        alias = f"{q}{self.alias_of(node)}{q}"
        if isinstance(node, DatasourceCTE) and self.renders_inline(node):
            return f"{safe_quote(node.datasource.safe_location, q)} as {alias}"
        return alias


@dataclass
class DatasourceCTE(CTE):
    """A CTE whose source is a single raw ``BuildDatasource``.

    As a normal parent / WITH entry it behaves like a plain ``CTE``. When the
    inline-datasource optimization folds it into a consumer, the consumer parks
    this leaf on ``inlined_parents`` and renders its raw table directly.
    """

    datasource: BuildDatasource = field(kw_only=True)

    def consumer_column(
        self, concept: BuildConcept
    ) -> str | RawColumnExpr | BuildFunction | BuildAggregateWrapper:
        alias = _datasource_column_for_concept(self.datasource, concept)
        if alias is not None:
            return alias
        # Not a raw column. A cross-namespace `merge` collapses both sides into
        # one concept whose lineage points at the *other* namespace's column
        # (e.g. `passenger.last_name <- split(passenger.name)`), which this
        # datasource can't compute. The side-appropriate derivation survives as a
        # pseudonym output of this datasource (`rich_info.last_name <-
        # split(rich_info.full_name)`); return its lineage so the caller renders
        # the local derivation instead of failing on the absent raw column.
        for output in self.output_columns:
            if (
                output.address in concept.pseudonyms
                and isinstance(output.lineage, (BuildFunction, BuildAggregateWrapper))
                and _datasource_column_for_concept(self.datasource, output) is None
            ):
                return output.lineage
        assert alias is not None, (
            f"Inlined datasource {self.datasource.name} cannot render "
            f"{concept.address}: it is not one of its columns "
            f"({[c.alias for c in self.datasource.columns]})"
        )
        return alias


@dataclass
class UnionCTE(NamedSource):
    name: str
    source: QueryDatasource
    parent_ctes: UniqueList[CTE | UnionCTE]
    internal_ctes: list[CTE | UnionCTE]
    output_columns: UniqueList[BuildConcept]
    grain: BuildGrain
    operator: str = "UNION ALL"
    order_by: BuildOrderBy | None = None
    limit: int | None = None
    hidden_concepts: set[str] = field(default_factory=set)
    partial_concepts: list[BuildConcept] = field(default_factory=list)
    rollup_concepts: list[BuildConcept] = field(default_factory=list)
    existence_source_map: dict[str, list[str]] = field(default_factory=dict)

    @property
    def output_lcl(self) -> LooseBuildConceptList:
        return LooseBuildConceptList(concepts=self.output_columns)

    def get_alias(self, concept: BuildConcept, source: str | None = None) -> str:
        for cte in self.parent_ctes:
            if concept.address in cte.output_columns:
                if source and source != cte.name:
                    continue
                return concept.safe_address
        return INVALID_ALIAS_PREFIX

    def get_concept(self, address: str) -> BuildConcept | None:
        for cte in self.internal_ctes:
            if address in cte.output_columns:
                match = [x for x in cte.output_columns if x.address == address].pop()
                return match

        match_list = [x for x in self.output_columns if x.address == address]
        if match_list:
            return match_list.pop()
        return None

    @property
    def source_map(self):
        return {x.address: [] for x in self.output_columns}

    @property
    def condition(self):
        return None

    @condition.setter
    def condition(self, value):
        raise NotImplementedError

    @property
    def condition_placement(self) -> ConditionPlacement:
        return ConditionPlacement()

    def source_bindings(self, include_branches: bool = True) -> list[SourceBinding]:
        bindings = [
            SourceBinding(
                key=parent.name,
                node=parent,
                datasource=(
                    parent.datasource
                    if isinstance(parent, DatasourceCTE)
                    else parent.source
                ),
                emitted=True,
            )
            for parent in self.parent_ctes
        ]
        if include_branches:
            bindings.extend(
                SourceBinding(
                    key=branch.name,
                    node=branch,
                    datasource=branch.source,
                    emitted=False,
                    branch=True,
                )
                for branch in self.internal_ctes
            )
        return bindings

    def dependency_nodes(
        self,
        include_branches: bool = False,
    ) -> list[CTE | UnionCTE]:
        nodes: list[CTE | UnionCTE] = list(self.parent_ctes)
        if include_branches:
            nodes.extend(self.internal_ctes)
        return nodes

    def source_key_for(self, source: str | CTE | UnionCTE) -> str:
        if isinstance(source, str):
            return source
        return source.name

    def add_dependency(self, parent: CTE | UnionCTE) -> None:
        self.parent_ctes = unique(self.parent_ctes + [parent], "name")

    def replace_dependency(self, old: CTE, new: CTE | UnionCTE) -> None:
        # `new` may already be a parent
        self.parent_ctes = unique(
            [
                new if x.safe_identifier == old.safe_identifier else x
                for x in self.parent_ctes
            ],
            "name",
        )
        new_internal: list[CTE | UnionCTE] = []
        for branch in self.internal_ctes:
            if branch.safe_identifier == old.safe_identifier:
                new_internal.append(new)
                continue
            # An arm renders inline against its own base (``FROM <arm-source>``);
            # if that source is the CTE being replaced, repoint the arm too, or
            # it dangles at a CTE that was merged away. The arm object lives
            # only here (not in the optimizer's working set), so the
            # consumer-level repoint never reaches it.
            if any(
                p.safe_identifier == old.safe_identifier for p in branch.parent_ctes
            ):
                branch.replace_dependency(old, new)
            new_internal.append(branch)
        self.internal_ctes = new_internal

    @property
    def identifier(self) -> str:
        return self.name

    @property
    def safe_identifier(self):
        return self.name

    @property
    def group_to_grain(self) -> bool:
        """A union never dedupes itself; only its consumer can decide.

        A UNION ALL whose projection drops its arms' grain keys holds duplicate
        rows against its own declared grain. Those duplicates are noise to a
        consumer joining the union as a key set, but data to a consumer
        aggregating it: `select species, sum(dbh)` over two row-grain
        partitions must keep every identically-valued row, and deduping here
        would under-count the sum.

        The union cannot tell those apart, so whoever reads it at a coarser
        grain must group. See `_grain_claim_needs_group` in
        v4_node_generators/basic.py for the projection-shaped case.
        """
        return False

    @property
    def group_concepts(self) -> list[BuildConcept]:
        # Nothing to group by: see group_to_grain, deduping is the consumer's
        # obligation, never the union's.
        return []

    def parent_instance(self, node: CTE | UnionCTE) -> CTE | UnionCTE:
        return node

    def alias_of(self, node: CTE | UnionCTE) -> str:
        return node.name

    def reference_of(self, node: CTE | UnionCTE, quote_character: str) -> str:
        return f"{quote_character}{node.name}{quote_character}"

    def __add__(self, other):
        if not isinstance(other, UnionCTE) or not other.name == self.name:
            raise SyntaxError("Cannot merge union CTEs")
        extra = [c for c in other.output_columns if c not in self.output_lcl]
        if not extra:
            return self
        self.output_columns = unique(
            self.output_columns + other.output_columns, "address"
        )
        # Merge each arm of the union so every branch projects the combined columns.
        self_by_name = {cte.name: i for i, cte in enumerate(self.internal_ctes)}
        for other_cte in other.internal_ctes:
            if other_cte.name in self_by_name:
                self.internal_ctes[self_by_name[other_cte.name]] = (
                    self.internal_ctes[self_by_name[other_cte.name]] + other_cte
                )
        return self


@dataclass
class CompiledCTE:
    name: str
    statement: str
    materialized: bool = False


CTEJoin = Join[CTE | UnionCTE]
