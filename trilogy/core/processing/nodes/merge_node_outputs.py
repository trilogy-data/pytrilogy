"""A merge's resolved datasource: its source maps, coalesced keys, grain,
rollups and declined partials (`MergeNodeOutputs`)."""

from trilogy.constants import logger
from trilogy.core.enums import JoinType
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_null_proofs import condition_proves_non_null
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.aggregate_rollup import pending_rollups
from trilogy.core.processing.grain_utility import rows_unique_at_outputs
from trilogy.core.processing.join_facts import OUTER_JOIN_TYPES
from trilogy.core.processing.join_rows import merge_partial_addresses, preserved_sources
from trilogy.core.processing.nodes.base_node import (
    resolve_concept_map,
    resolve_existence_map,
)
from trilogy.core.processing.nodes.merge_node_joins import joined_scope
from trilogy.core.processing.nodes.merge_node_records import (
    LOGGER_PREFIX,
    _JoinedRows,
    _MergeSides,
    _SourceMaps,
)
from trilogy.core.processing.nodes.merge_node_rows import MergeNodeRows
from trilogy.core.processing.utility import find_nullable_concepts, padded_sources
from trilogy.core.union_find import find
from trilogy.utility import unique


def _join_padded_addresses(
    source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]],
    joins: list[SourceJoin | UnnestJoin],
) -> frozenset[str]:
    """Addresses an outer join here leaves NULL on some row: every source of
    the address is padded, and no FULL join coalesces it as its key."""
    padded_ids = padded_sources(joins)
    if not padded_ids:
        return frozenset()
    full_keys = {
        address
        for join in joins
        if isinstance(join, Join) and join.join_type == JoinType.FULL
        for pair in join.pairs or []
        for address in (pair.left.address, pair.right.address)
    }
    return frozenset(
        address
        for address, sources in source_map.items()
        if sources
        and address not in full_keys
        and all(
            isinstance(source, (BuildDatasource, QueryDatasource))
            and source.identifier in padded_ids
            for source in sources
        )
    )


def _key_equivalence_classes(pairs: list[tuple[str, str]]) -> list[set[str]]:
    """Union-find the join-key address pairs into connected equivalence classes,
    so a chain (`a=b`, `c=b`) yields the single class {a, b, c}."""
    parent: dict[str, str] = {}

    for a, b in pairs:
        parent[find(parent, a)] = find(parent, b)

    classes: dict[str, set[str]] = {}
    for addr in parent:
        classes.setdefault(find(parent, addr), set()).add(addr)
    return list(classes.values())


class MergeNodeOutputs(MergeNodeRows):
    """A merge's resolved datasource: its source maps, coalesced keys, grain,
    rollups and declined partials."""

    def _source_maps(self, sides: _MergeSides, rows: _JoinedRows) -> _SourceMaps:
        """Where each output reads from, and which outputs the joins pad."""
        final_datasets, joins = sides.final_datasets, rows.joins
        # Preserved sides first: first-wins inside ``resolve_concept_map`` then
        # picks the non-NULL source for a shared concept. Existence-only sources
        # sort LAST: their columns are reachable only through a subselect, so a
        # row source_map entry pointing at one renders an unresolvable FROM
        # alias whenever a joined parent also supplies the concept; last keeps
        # them as the fallback provider only.
        ordered_datasets = sorted(
            final_datasets,
            key=lambda ds: (
                ds in sides.existence_final,
                rows.null_status.get(ds.identifier, 0),
                ds.identifier,
            ),
        )
        source_map = resolve_concept_map(
            ordered_datasets,
            targets=self.output_concepts,
            inherited_inputs=self.input_concepts + self.existence_concepts,
            full_joins=rows.full_join_concepts,
        )
        existence_map = resolve_existence_map(final_datasets, self.existence_concepts)
        self._coalesce_key_classes(source_map, joins)
        nullable_concepts = find_nullable_concepts(
            source_map=source_map, joins=joins, datasources=final_datasets
        )
        # this merge's own WHERE filters its output rows, rendered through the
        # same source map as the outputs, as `StrategyNode._resolve` refines
        if self.conditions:
            proven = condition_proves_non_null(self.conditions)
            nullable_concepts = [a for a in nullable_concepts if a not in proven]
        return _SourceMaps(source_map, existence_map, nullable_concepts)

    def _final_grain(
        self, sides: _MergeSides, rows: _JoinedRows, maps: _SourceMaps
    ) -> tuple[bool | None, BuildGrain, list[BuildConcept]]:
        """Whether the joined rows regroup, the grain they are claimed at and
        the rollups they carry."""
        force_group, grain, grain_basis = rows.force_group, rows.grain, rows.grain_basis
        # A grain the contributors pinned is the domains' spans alone on a
        # plain row merge (the fact's `id` is nobody's projection grain), and
        # the pregrain folds `user.id` under the `id` a FULL pads; the rows
        # themselves decide whether a group would collapse anything.
        if (
            rows.grain_forced
            and force_group
            and rows_unique_at_outputs(
                rows.joined,
                self.output_concepts,
                [
                    self.environment.concepts[address]
                    for address in maps.nullable_concepts
                ],
                self.environment,
            )
        ):
            logger.info(
                f"{self.logging_prefix}{LOGGER_PREFIX} joined rows {rows.joined} are unique at the outputs, no group required"
            )
            force_group = None
            grain = BuildGrain.from_concepts(
                self.output_concepts, environment=self.environment
            )
            grain_basis = self.output_concepts
        rollup_concepts = self._rollups(sides.final_datasets)
        if force_group:
            grain = BuildGrain.from_concepts(
                self.output_concepts, environment=self.environment
            )
            grain_basis = self.output_concepts
            logger.info(
                f"{self.logging_prefix}{LOGGER_PREFIX} forcing group by to achieve grain {grain}"
            )
        # a key this merge NULL-pads determines nothing: after `lines FULL
        # returns`, `return_id` names a line only where a return is present
        padded = _join_padded_addresses(maps.source_map, rows.joins)
        if grain_basis is not None and grain.components & padded:
            grain = BuildGrain.from_concepts(
                grain_basis, environment=self.environment, padded=padded
            )
        return force_group, grain, rollup_concepts

    def _merged_datasource(
        self,
        sides: _MergeSides,
        rows: _JoinedRows,
        maps: _SourceMaps,
        force_group: bool | None,
        grain: BuildGrain,
        rollup_concepts: list[BuildConcept],
    ) -> QueryDatasource:
        final_datasets, joins = sides.final_datasets, rows.joins
        final_output_concepts = self.output_concepts
        joined_partials = merge_partial_addresses(
            final_datasets,
            joins,
            final_output_concepts,
            self.environment.domain_graph.subset_sources(),
        )
        if self.unfiltered_partials is not None:
            joined_partials &= self.unfiltered_partials
        return QueryDatasource(
            input_concepts=self.input_concepts,
            output_concepts=final_output_concepts,
            datasources=[*final_datasets],
            source_type=self.source_type,
            source_map=maps.source_map,
            existence_source_map=maps.existence_map,
            joins=joins,
            grain=grain,
            # node-level nullables carry inferred nullability for concepts
            # COMPUTED at this node (e.g. a derived join key over a nullable
            # column) that join analysis cannot see
            nullable_concepts=[
                x
                for x in final_output_concepts
                if x.address in maps.nullable_concepts
                or any(x.address == n.address for n in self.nullable_concepts)
            ],
            partial_concepts=unique(
                self.partial_concepts
                + [c for c in final_output_concepts if c.address in joined_partials]
                + self._declined_partials(final_datasets, final_output_concepts, joins),
                "address",
            ),
            rollup_concepts=rollup_concepts,
            force_group=force_group,
            condition=self.conditions,
            hidden_concepts=self.hidden_concepts,
            ordering=self.ordering,
            region_zero_filled=rows.zero_filled,
        )

    def _coalesce_key_classes(
        self,
        source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]],
        joins: list[SourceJoin | UnnestJoin],
    ) -> None:
        # Scoped OUTER joins can bind different physical key addresses for one
        # merged key. A chain of joins (`a.k=b.k`, `c.k=b.k`) makes those
        # addresses one equivalence class; the merged key on any row is the
        # coalesce of every present member, so each member must render from the
        # union of all class sources (a pairwise merge leaves a 3-way class only
        # partly coalesced). Same-address keys are handled by normal
        # shared-column resolution.
        outer_pairs: list[tuple[str, str]] = [
            (pair.left.address, pair.right.address)
            for join in joins
            if isinstance(join, Join) and join.join_type in OUTER_JOIN_TYPES
            for pair in join.pairs or []
            if pair.left.address != pair.right.address
        ]
        # A chained authored group (a=b=c) can reach this node with one pairing
        # already fused a level down, so this node's joins name only (b,c) and
        # (a) never learns c's source. Seed the classes with the authored
        # groups' co-present members.
        if outer_pairs:
            present = set(source_map.keys())
            for (
                member,
                group_mates,
            ) in self.environment.distinct_scoped_join_group_mates().items():
                if member not in present:
                    continue
                outer_pairs.extend(
                    (member, mate) for mate in group_mates if mate in present
                )
        for key_class in _key_equivalence_classes(outer_pairs):
            combined: set[BuildDatasource | QueryDatasource | UnnestJoin] = set()
            for addr in key_class:
                combined |= source_map.get(addr, set())
            if len(combined) <= 1:
                continue
            for addr in key_class:
                source_map[addr] = set(combined)

    def _rollups(self, final_datasets: list[QueryDatasource]) -> list[BuildConcept]:
        outputs = {out.address for out in self.output_concepts}
        return unique(
            self.rollup_concepts
            + [
                c
                for source in final_datasets
                for c in pending_rollups(source.rollup_concepts, source.grain)
                if c.address in outputs
            ],
            "address",
        )

    def _declined_partials(
        self,
        sources: list[QueryDatasource],
        outputs: list[BuildConcept],
        joins: list[SourceJoin | UnnestJoin],
    ) -> list[BuildConcept]:
        """Span keys this merge covers only PARTIALLY.

        Declining to extend a span (docs/extent_ownership.md) means the key
        column holds just the members the facts below bound; the unmatched
        members belong to the elected owner, or to no row of the statement.
        Marking them partial makes the assembly above preserve the owner's
        rows instead of INNER-joining them away. A side the joins preserve that
        binds the span complete (the customers beside a `~` notes table) holds
        every member here."""
        scope = joined_scope(self.span_scope, self.parents)
        declined = scope.declined
        if not declined:
            return []
        preserved = preserved_sources(sources, joins)
        partial = {
            source.identifier: {c.address for c in source.partial_concepts}
            for source in sources
        }
        bound_partially = {
            span
            for span in declined
            if any(span in partial[source.identifier] for source in sources)
            and not any(
                source.identifier in preserved
                and span in {c.address for c in source.output_concepts}
                and span not in partial[source.identifier]
                for source in sources
            )
        }
        # what the span's region domain carries is held here for those same
        # members only (the names of customers WITH an order)
        return [
            concept
            for concept in outputs
            if scope.carries(concept.address, bound_partially)
        ]
