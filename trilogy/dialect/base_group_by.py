"""Rendering a CTE's GROUP BY, its grouping sets included."""

from trilogy.core.enums import AggregateGroupingMode, GroupMode
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.dialect.base_expressions import _constant_column
from trilogy.dialect.base_membership import MembershipRenderer


class GroupByRenderer(MembershipRenderer):
    """Rendering a CTE's GROUP BY, its grouping sets included."""

    def _render_grouping_concept(
        self,
        concept: BuildConcept,
        cte: CTE | UnionCTE,
        select_index: dict[str, int],
        rendered_to_index: dict[str, int],
    ) -> str:
        if self.GROUP_MODE == GroupMode.AUTO:
            return self.render_concept_sql(concept, cte, alias=False)
        if concept.address in select_index:
            return str(select_index[concept.address])
        sql = self.render_concept_sql(concept, cte, alias=False)
        existing_idx = rendered_to_index.get(sql)
        if existing_idx is not None:
            return str(existing_idx)
        return sql

    def _rendered_select_index(
        self, cte: CTE | UnionCTE, select_index: dict[str, int]
    ) -> dict[str, int]:
        rendered_to_index: dict[str, int] = {}
        output_by_address = {c.address: c for c in cte.output_columns}
        for addr, idx in select_index.items():
            concept = output_by_address.get(addr)
            if concept is None:
                continue
            sql = self.render_concept_sql(concept, cte, alias=False)
            rendered_to_index[sql] = idx
        return rendered_to_index

    def _render_grouping_mode(
        self,
        cte: CTE | UnionCTE,
        select_index: dict[str, int],
    ) -> list[str] | None:
        spec = cte.grouping_sets if isinstance(cte, CTE) else None
        if spec is None:
            return None
        mode, by, grouping_sets = spec.mode, spec.by, spec.sets
        if not by and not grouping_sets:
            # `ROLLUP ()`/`CUBE ()`/`GROUPING SETS ()` are syntax errors; a
            # keyless grouping mode is one grand-total set, so defer to the
            # standard keyless rendering below.
            return None
        if not self.SUPPORTS_AGGREGATE_GROUPING_MODES:
            raise NotImplementedError(
                f"{self.__class__.__name__} does not support aggregate grouping mode {mode.value}"
            )

        rendered_to_index = self._rendered_select_index(cte, select_index)

        def render_concepts(concepts: list[BuildConcept]) -> str:
            return ", ".join(
                self._render_grouping_concept(c, cte, select_index, rendered_to_index)
                for c in concepts
            )

        if mode == AggregateGroupingMode.ROLLUP:
            return [f"ROLLUP ({render_concepts(by)})"]
        if mode == AggregateGroupingMode.CUBE:
            return [f"CUBE ({render_concepts(by)})"]
        if mode == AggregateGroupingMode.GROUPING_SETS:
            rendered_sets = []
            for grouping_set in grouping_sets:
                rendered_sets.append(f"({render_concepts(grouping_set)})")
            return [f"GROUPING SETS ({', '.join(rendered_sets)})"]
        raise ValueError(f"Unsupported aggregate grouping mode {mode}")

    @staticmethod
    def _constant_output_group_by_fallback(cte: CTE | UnionCTE) -> list[str]:
        # Dedupe to one row when group_to_grain is set but every output is a
        # plain constant and there is a real source below, e.g.
        # `where cond select 1 as test` over a multi-row table.
        if not isinstance(cte, CTE) or not cte.render_from_clause:
            return []
        if not cte.output_columns:
            return []
        if all(_constant_column(c, cte) for c in cte.output_columns):
            return ["1"]
        return []

    def render_cte_group_by(
        self, cte: CTE | UnionCTE, select_index: dict[str, int]
    ) -> list[str] | None:

        if not cte.group_to_grain:
            return None

        grouping_mode = self._render_grouping_mode(cte, select_index)
        if grouping_mode is not None:
            return grouping_mode

        constant_output_fallback = self._constant_output_group_by_fallback(cte)

        if self.GROUP_MODE == GroupMode.AUTO:
            result = sorted(
                (
                    self.render_concept_sql(c, cte, alias=False)
                    for c in cte.group_concepts
                ),
                key=self.stable_key,
            )
            if not result:
                return constant_output_fallback
            return result

        # Build reverse map from rendered SQL to index for resolving
        # hidden concepts that render identically to visible ones
        rendered_to_index = self._rendered_select_index(cte, select_index)
        seen: set[int] = set()
        indices: list[int] = []
        fallbacks: list[str] = []
        for c in cte.group_concepts:
            sql = self.render_concept_sql(c, cte, alias=False)
            if c.address in select_index:
                idx = select_index[c.address]
                if idx not in seen:
                    seen.add(idx)
                    indices.append(idx)
            else:
                existing_idx = rendered_to_index.get(sql)
                if existing_idx is not None:
                    if existing_idx not in seen:
                        seen.add(existing_idx)
                        indices.append(existing_idx)
                else:
                    fallbacks.append(sql)
        rendered = [str(i) for i in sorted(indices)] + sorted(
            fallbacks, key=self.stable_key
        )
        if not rendered:
            return constant_output_fallback
        return rendered
