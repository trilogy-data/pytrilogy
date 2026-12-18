"""A recursive CTE and its step (`RecursiveCTE`, `RecursiveStepCTE`)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from trilogy.constants import (
    DEFAULT_NAMESPACE,
    RECURSIVE_GATING_CONCEPT,
    MagicConstants,
)
from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    FunctionType,
    JoinType,
    Purpose,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildComparison
from trilogy.core.models.build.functions import (
    BuildCaseElse,
    BuildCaseWhen,
    BuildExpr,
    BuildFunction,
)
from trilogy.core.models.core import DataType
from trilogy.core.models.execute.cte import CTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import ConceptPair
from trilogy.utility import unique

if TYPE_CHECKING:
    from trilogy.core.models.execute.cte import UnionCTE


class RecursiveStepCTE(CTE):
    """The recursive member of a ``RecursiveCTE``. Its join walks the cursor to
    the next row: an edge, not a shared key, so the sides never coalesce."""

    def outer_join_key_class(self, address: str) -> list[BuildConcept]:
        return []


def _null_case(
    right_recurse_concept: BuildConcept, when_null: BuildExpr, otherwise: BuildExpr
) -> list[BuildCaseWhen | BuildCaseElse]:
    return [
        BuildCaseWhen(
            comparison=BuildComparison(
                left=right_recurse_concept,
                right=MagicConstants.NULL,
                operator=ComparisonOperator.IS,
            ),
            expr=when_null,
        ),
        BuildCaseElse(expr=otherwise),
    ]


def _join_gate(
    name: str, recursive_derived: BuildConcept, right_recurse_concept: BuildConcept
) -> BuildConcept:
    return BuildConcept(
        name=name,
        canonical_name=name,
        namespace=DEFAULT_NAMESPACE,
        grain=recursive_derived.grain,
        build_is_aggregate=False,
        datatype=DataType.BOOL,
        purpose=Purpose.KEY,
        derivation=Derivation.BASIC,
        lineage=BuildFunction(
            operator=FunctionType.CASE,
            arguments=_null_case(right_recurse_concept, True, False),
            output_data_type=DataType.BOOL,
            output_purpose=Purpose.KEY,
        ),
    )


def _bottom_derivation(
    recursive_derived: BuildConcept, right_recurse_concept: BuildConcept
) -> BuildConcept:
    return BuildConcept(
        name=recursive_derived.name + "_bottom",
        canonical_name=recursive_derived.canonical_name + "_bottom",
        namespace=recursive_derived.namespace,
        grain=recursive_derived.grain,
        build_is_aggregate=False,
        datatype=recursive_derived.datatype,
        purpose=recursive_derived.purpose,
        derivation=Derivation.RECURSIVE,
        lineage=BuildFunction(
            operator=FunctionType.CASE,
            arguments=_null_case(
                right_recurse_concept, recursive_derived, right_recurse_concept
            ),
            output_data_type=recursive_derived.datatype,
            output_purpose=recursive_derived.purpose,
        ),
    )


def _recursive_function(
    output_columns: list[BuildConcept],
) -> tuple[BuildConcept, BuildFunction]:
    recursive_derived = next(
        x for x in output_columns if x.derivation == Derivation.RECURSIVE
    )
    if not isinstance(recursive_derived.lineage, BuildFunction):
        raise SyntaxError(  # noqa: TRY004
            "Recursive CTEs must have a function lineage, found"
            f" {recursive_derived.lineage}"
        )
    return recursive_derived, recursive_derived.lineage


class RecursiveCTE(CTE):

    def generate_loop_functions(
        self,
        recursive_derived: BuildConcept,
        left_recurse_concept: BuildConcept,
        right_recurse_concept: BuildConcept,
    ) -> tuple[BuildConcept, BuildConcept, BuildConcept]:
        join_gate = _join_gate(
            RECURSIVE_GATING_CONCEPT, recursive_derived, right_recurse_concept
        )
        bottom_join_gate = _join_gate(
            f"{RECURSIVE_GATING_CONCEPT}_two", recursive_derived, right_recurse_concept
        )
        bottom_derivation = _bottom_derivation(recursive_derived, right_recurse_concept)
        return bottom_derivation, join_gate, bottom_join_gate

    def _top_cte(self, output_columns: list[BuildConcept]) -> CTE:
        return CTE(
            name=self.name,
            source=self.source,
            output_columns=unique(output_columns, "address"),
            source_map=self.source_map,
            grain=self.grain,
            existence_source_map=self.existence_source_map,
            parent_ctes=self.parent_ctes,
            joins=self.joins,
            condition=self.condition,
            partial_concepts=self.partial_concepts,
            rollup_concepts=self.rollup_concepts,
            hidden_concepts=self.hidden_concepts,
            nullable_concepts=self.nullable_concepts,
            join_derived_concepts=self.join_derived_concepts,
            group_to_grain=self.group_to_grain,
            order_by=self.order_by,
            limit=self.limit,
        )

    def _bottom_cte(
        self,
        top: CTE,
        base: CTE | UnionCTE,
        output_columns: list[BuildConcept],
        source_map: dict[str, list[str]],
        step_join: ConceptPair,
        join_gate: BuildConcept,
    ) -> RecursiveStepCTE:
        top_cte_array: list[CTE | UnionCTE] = [top]
        parent_ctes: list[CTE | UnionCTE] = [base]
        return RecursiveStepCTE(
            name=self.name,
            source=self.source,
            output_columns=unique(output_columns, "address"),
            source_map=source_map,
            grain=self.grain,
            existence_source_map=self.existence_source_map,
            parent_ctes=unique(top_cte_array + parent_ctes, "name"),
            # LEFT: a next node with no row of its own ends the walk there, as a
            # null edge does, so an orphan's walk stops at its missing parent.
            joins=[Join(right=base, join_type=JoinType.LEFT_OUTER, pairs=[step_join])],
            condition=BuildComparison(
                left=join_gate, right=True, operator=ComparisonOperator.IS_NOT
            ),
            partial_concepts=self.partial_concepts,
            rollup_concepts=self.rollup_concepts,
            hidden_concepts=self.hidden_concepts,
            nullable_concepts=self.nullable_concepts,
            join_derived_concepts=self.join_derived_concepts,
            group_to_grain=self.group_to_grain,
            order_by=self.order_by,
            limit=self.limit,
        )

    @property
    def internal_ctes(self) -> list[CTE]:
        filtered_output = [
            x for x in self.output_columns if x.name != RECURSIVE_GATING_CONCEPT
        ]
        recursive_derived, lineage = _recursive_function(self.output_columns)
        left_recurse_concept = lineage.concept_arguments[0]
        right_recurse_concept = lineage.concept_arguments[1]
        if not self.parent_ctes:
            raise SyntaxError("Recursive CTEs must have a parent CTE currently")
        base = self.parent_ctes[0]
        bottom_derivation, join_gate, bottom_join_gate = self.generate_loop_functions(
            recursive_derived, left_recurse_concept, right_recurse_concept
        )
        bottom_output = [
            bottom_derivation if x.address == recursive_derived.address else x
            for x in filtered_output
        ]
        top = self._top_cte([*filtered_output, join_gate])
        bottom_source_map = {
            left_recurse_concept.address: [top.identifier],
            right_recurse_concept.address: [base.identifier],
            join_gate.address: [top.identifier],
            recursive_derived.address: [top.identifier],
        }
        step_join = ConceptPair(
            left=recursive_derived, right=left_recurse_concept, modifiers=[], node=top
        )
        bottom = self._bottom_cte(
            top,
            base,
            [*bottom_output, bottom_join_gate],
            bottom_source_map,
            step_join,
            join_gate,
        )
        return [top, bottom]
