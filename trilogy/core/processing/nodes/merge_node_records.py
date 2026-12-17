"""The records a merge's resolve passes between its steps."""

from collections.abc import Iterable
from dataclasses import dataclass, field

from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.nodes.base_node import NodeJoin

LOGGER_PREFIX = "[CONCEPT DETAIL - MERGE NODE]"


@dataclass
class _SourceKeys:
    """Merged source identifiers by the role their parents play."""

    lookups: set[str] = field(default_factory=set)
    rows: set[str] = field(default_factory=set)
    gates: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class _MergeSides:
    """The merge's deduplicated sources: the existence-only ones, and what
    the plan says the joined ones pair on and in which order."""

    final_joins: list[NodeJoin] | None
    keys: _SourceKeys
    final_datasets: list[QueryDatasource]
    existence_final: list[QueryDatasource]
    planned_pairs: dict[frozenset[str], frozenset[str]] | None
    side_ranks: dict[str, int]


@dataclass(frozen=True)
class _JoinedRows:
    """The settled joins and the grain, before outputs are mapped to sources."""

    joins: list[SourceJoin | UnnestJoin]
    zero_filled: frozenset[str]
    null_status: dict[str, int]
    full_join_concepts: list[BuildConcept]
    joined: BuildGrain
    grain: BuildGrain
    grain_basis: Iterable[BuildConcept | str] | None
    force_group: bool | None
    grain_forced: bool


@dataclass(frozen=True)
class _SourceMaps:
    source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]]
    existence_map: dict[str, set[BuildDatasource | QueryDatasource]]
    nullable_concepts: list[str]
