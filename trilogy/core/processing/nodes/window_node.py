from trilogy.core.enums import SourceType, WindowType
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.functions import BuildNavigationWindowItem
from trilogy.core.models.build.lineage import BuildOrderBy
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.processing.nodes.base_node import StrategyNode
from trilogy.core.processing.nodes.group_node import null_on_null_group

ZERO_ON_EMPTY_WINDOWS = frozenset({WindowType.COUNT, WindowType.COUNT_DISTINCT})


def window_can_be_null(concept: BuildConcept, nullable: set[str]) -> bool:
    """`lag`/`lead` are NULL past a partition's edge; an aggregate window but a
    count is NULL over a frame whose values are all NULL, as a running `max`
    is on its first row when that row's value is."""
    lineage = concept.lineage
    if not isinstance(lineage, BuildNavigationWindowItem):
        return False
    if lineage.type in (WindowType.LAG, WindowType.LEAD):
        return True
    return lineage.type not in ZERO_ON_EMPTY_WINDOWS and null_on_null_group(
        lineage.content, nullable, {}
    )


class WindowNode(StrategyNode):
    source_type = SourceType.WINDOW
    inherits_parent_grain = True

    def __init__(
        self,
        input_concepts: list[BuildConcept],
        output_concepts: list[BuildConcept],
        environment,
        parents: list["StrategyNode"] | None = None,
        depth: int = 0,
        ordering: BuildOrderBy | None = None,
        preexisting_conditions: BoolExpr | None = None,
        nullable_concepts: list[BuildConcept] | None = None,
    ):
        super().__init__(
            input_concepts=input_concepts,
            output_concepts=output_concepts,
            environment=environment,
            parents=parents,
            depth=depth,
            ordering=ordering,
            preexisting_conditions=preexisting_conditions,
            nullable_concepts=nullable_concepts,
        )
        nullable = {
            a
            for p in self.parents
            for c in p.nullable_concepts
            for a in c.equivalent_addresses
        }
        held = {c.address for c in self.nullable_concepts}
        self.nullable_concepts = self.nullable_concepts + [
            c
            for c in self.output_concepts
            if c.address not in held and window_can_be_null(c, nullable)
        ]

    def _default_grain(self, parent_sources: list[QueryDatasource]) -> BuildGrain:
        """The parents' grain, spelled as the projection's where that names
        the same rows: a joined key read under either side's name."""
        inherited = super()._default_grain(parent_sources)
        own = BuildGrain.from_concepts(self.output_concepts)
        held = {
            a
            for c in self.output_concepts
            if c.address in own.components
            for a in c.equivalent_addresses
        }
        renamed = len(own.components) == len(inherited.components)
        return own if renamed and inherited.components <= held else inherited

    def copy(self) -> "WindowNode":
        node = WindowNode(
            input_concepts=list(self.input_concepts),
            output_concepts=list(self.output_concepts),
            environment=self.environment,
            parents=self.parents,
            depth=self.depth,
            ordering=self.ordering,
            preexisting_conditions=self.preexisting_conditions,
            nullable_concepts=list(self.nullable_concepts),
        )
        # added after construction: a copy reading a set's feeder as a row
        # parent would take the set's grain as its own
        node.existence_concepts = list(self.existence_concepts)
        return self.with_marks(node)
