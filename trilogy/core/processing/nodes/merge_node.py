"""A merge of several parents into one datasource: `MergeNode`.

Its steps are the layers below it: `merge_node_joins` (its fields and joins),
`merge_node_sides`, `merge_node_rows` and `merge_node_outputs`. `_resolve`
runs them in that order.
"""

from trilogy.core.models.execute_datasource import QueryDatasource
from trilogy.core.processing.nodes.base_node import StrategyNode
from trilogy.core.processing.nodes.merge_node_outputs import MergeNodeOutputs


class MergeNode(MergeNodeOutputs):

    def _resolve(self) -> QueryDatasource:
        sides = self._merge_sides()
        if isinstance(sides, QueryDatasource):
            return sides
        rows = self._joined_rows(sides)
        maps = self._source_maps(sides, rows)
        force_group, grain, rollups = self._final_grain(sides, rows, maps)
        return self._merged_datasource(sides, rows, maps, force_group, grain, rollups)

    def replace_parents(self, parents: list[StrategyNode]) -> None:
        """Swap in `parents` for the current ones, position by position; the
        authored joins and the join plan name parents, so they follow."""
        original, self.parents = self.parents, parents
        swap = {id(old): new for old, new in zip(original, parents)}
        if self.node_joins:
            self.node_joins = [
                join.bind(lambda n: swap.get(id(n), n)) for join in self.node_joins
            ]
        if self.planned_pairs is not None:
            self.planned_pairs = self.planned_pairs.rebound(
                {key: id(new) for key, new in swap.items()}
            )
        self.lookups = frozenset(
            id(swap[key]) if key in swap else key for key in self.lookups
        )
        self.gates = frozenset(
            id(swap[key]) if key in swap else key for key in self.gates
        )

    def copy(self) -> "MergeNode":
        node = type(self)(
            input_concepts=list(self.input_concepts),
            output_concepts=list(self.output_concepts),
            environment=self.environment,
            whole_grain=self.whole_grain,
            parents=self.parents,
            depth=self.depth,
            partial_concepts=list(self.partial_concepts),
            rollup_concepts=list(self.rollup_concepts),
            force_group=self.force_group,
            grain=self.grain,
            conditions=self.conditions,
            preexisting_conditions=self.preexisting_conditions,
            nullable_concepts=list(self.nullable_concepts),
            hidden_concepts=set(self.hidden_concepts),
            node_joins=list(self.node_joins) if self.node_joins else None,
            force_join_type=self.force_join_type,
            existence_concepts=list(self.existence_concepts),
            ordering=self.ordering,
            preserve_parents=self.preserve_parents,
            host_stitch=self.host_stitch,
            span_scope=self.span_scope,
            planned_pairs=self.planned_pairs,
            lookups=self.lookups,
            gates=self.gates,
        )
        return self.with_marks(node)
