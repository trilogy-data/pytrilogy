from trilogy.core.enums import SourceType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.nodes.base_node import StrategyNode
from trilogy.utility import unique


class UnnestNode(StrategyNode):
    """Unnest nodes represent an expansion of an array or other
    column into rows.
    """

    source_type = SourceType.UNNEST

    def __init__(
        self,
        unnest_concepts: list[BuildConcept],
        input_concepts: list[BuildConcept],
        output_concepts: list[BuildConcept],
        environment,
        parents: list["StrategyNode"] | None = None,
        depth: int = 0,
    ):
        super().__init__(
            input_concepts=input_concepts,
            output_concepts=output_concepts,
            environment=environment,
            parents=parents,
            depth=depth,
        )
        self.unnest_concepts = unnest_concepts

    def _resolve(self) -> QueryDatasource:
        """Attach the UNNEST join and route the unnested concepts through it."""
        base = super()._resolve()
        lineage = self.unnest_concepts[0].lineage
        assert isinstance(lineage, BuildFunction)
        final = "_".join({c.address for c in self.unnest_concepts})
        unnest = UnnestJoin(
            concepts=self.unnest_concepts,
            parent=lineage,
            alias=f'unnest_{final.replace(".", "_")}',
        )
        base.joins.append(unnest)
        for unnest_concept in self.unnest_concepts:
            base.source_map[unnest_concept.address] = {unnest}
            base.join_derived_concepts = [unnest_concept]
        # A parent row whose array is empty or NULL yields no unnested row, so
        # the carried-through parent columns bind a subset of the parent's rows.
        unnested = {c.address for c in self.unnest_concepts}
        base.partial_concepts = unique(
            base.partial_concepts
            + [c for c in base.output_concepts if c.address not in unnested],
            "address",
        )
        return base

    def copy(self) -> "UnnestNode":
        node = UnnestNode(
            unnest_concepts=self.unnest_concepts,
            input_concepts=list(self.input_concepts),
            output_concepts=list(self.output_concepts),
            environment=self.environment,
            parents=self.parents,
            depth=self.depth,
        )
        return self.with_marks(node)
