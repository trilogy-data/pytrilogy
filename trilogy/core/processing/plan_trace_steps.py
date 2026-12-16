"""The plan trace's steps: each phase's ``StepData``, naming its phase."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, ClassVar

from trilogy.core.processing.plan_trace_records import (
    ConceptTrace,
    CteTombstone,
    CteTrace,
    EnvironmentTrace,
    GraphTrace,
    Json,
    KeyspaceTrace,
    NodeTrace,
    QdsTrace,
    SpanScopeTrace,
)


@dataclass(frozen=True)
class StepData:
    PHASE: ClassVar[str]
    # False for a step that only snapshots inputs or a result: the time before
    # it is not its work
    TIMED: ClassVar[bool] = True


@dataclass(frozen=True)
class RequestStep(StepData):
    PHASE: ClassVar[str] = "request"
    TIMED: ClassVar[bool] = False
    concepts: list[ConceptTrace]
    conditions: list[str | None]
    staged_conditions: list[str | None]
    materialized_roots: list[str]
    complete_partials: bool
    span_scope: SpanScopeTrace
    environment: EnvironmentTrace


@dataclass(frozen=True)
class HistoryHitStep(StepData):
    PHASE: ClassVar[str] = "request"
    concepts: list[str]
    conditions: list[str | None]
    exists: bool


@dataclass(frozen=True)
class FallbackStep(StepData):
    """A plan over summary roots built nothing: planning again over fewer."""

    PHASE: ClassVar[str] = "request"
    TIMED: ClassVar[bool] = False
    dropped_roots: list[str]
    retry_roots: list[str]
    unbuilt_reason: str | None


@dataclass(frozen=True)
class ConceptGraphStep(StepData):
    PHASE: ClassVar[str] = "concept_graph"
    graph: GraphTrace
    # every concept in the graph, planner-minted ones (`_virt_*`) included
    concepts: list[ConceptTrace]


@dataclass(frozen=True)
class KeyspaceStep(StepData):
    PHASE: ClassVar[str] = "keyspace"
    keyspace: KeyspaceTrace


@dataclass(frozen=True)
class PlacementTrace:
    atom: str | None
    groups: list[str]
    reason: str


@dataclass(frozen=True)
class PlacementStep(StepData):
    PHASE: ClassVar[str] = "grouping"
    placements: list[PlacementTrace]


@dataclass(frozen=True)
class RegionDomainTrace:
    spans: list[str]
    kind: str
    label: str
    carried: list[str]
    bucket: str | None
    note: str


@dataclass(frozen=True)
class BucketsStep(StepData):
    PHASE: ClassVar[str] = "grouping"
    buckets: dict[str, Json]
    primary_group: dict[str, str]
    # where each demanded region's rows come from, on the step that decides it
    domains: list[RegionDomainTrace] = field(default_factory=list)


@dataclass(frozen=True)
class GroupGraphStep(StepData):
    PHASE: ClassVar[str] = "group_graph"
    graph: GraphTrace
    # what the pass decided beyond the graph (folds, providers, the FINAL cover)
    elections: dict[str, Json] = field(default_factory=dict)


@dataclass(frozen=True)
class SourceRequestTrace:
    outputs: list[str]
    conditions: str | None
    deferred_conditions: str | None
    require_full: bool
    complete_partials: bool
    depth: int


@dataclass(frozen=True)
class SourceStep(StepData):
    PHASE: ClassVar[str] = "source"
    request: SourceRequestTrace
    span_scope: SpanScopeTrace
    node: NodeTrace | None


@dataclass(frozen=True)
class BindingTrace:
    strength: str
    stored: bool
    injected: bool


@dataclass(frozen=True)
class CandidateTrace:
    datasource: str | None
    condition: str
    is_union: bool
    grain: list[str]
    bindings: dict[str, BindingTrace]


@dataclass(frozen=True)
class SolutionTrace:
    sources: list[str]
    assignments: dict[str, list[str]]
    # "left ~ right" -> join keys
    join_keys: dict[str, list[str]]
    partial_terminals: list[str]
    completions: list[str]
    connectors: list[str]
    cost: Json


@dataclass(frozen=True)
class SearchStep(StepData):
    PHASE: ClassVar[str] = "source"
    terminals: list[str]
    candidates: dict[str, CandidateTrace]
    solution: SolutionTrace | None
    unreachable: list[str]
    split: list[str]
    limit: str | None


@dataclass(frozen=True)
class NodeBuiltStep(StepData):
    PHASE: ClassVar[str] = "node"
    group: str
    derivation: str
    attrs: Json
    outputs: list[str]
    needed: list[str]
    atoms: list[str | None]
    preexisting: str | None
    parent_groups: list[str]
    join_keys: list[str]
    span_scope: SpanScopeTrace
    node: NodeTrace | None
    # a rebuild of a filter whose set another group also reads as a value
    value_form: bool = False


@dataclass(frozen=True)
class JoinTypeStep(StepData):
    """One `get_join_type` decision: the pair, the rule that decided it, and
    what the merge knew about each side."""

    PHASE: ClassVar[str] = "join"
    TIMED: ClassVar[bool] = False
    left: str
    right: str
    keys: list[str]
    # every side already joined when `right` is added
    joined: list[str]
    type: str
    rule: str
    left_facts: Json
    right_facts: Json
    # the merge-wide `JoinFacts`, sides left out
    merge_facts: Json


@dataclass(frozen=True)
class FinalStep(StepData):
    PHASE: ClassVar[str] = "final"
    contract: Json
    extent_ownership: Json
    built: dict[str, str]
    node: NodeTrace | None


@dataclass(frozen=True)
class ArmsStep(StepData):
    """Arms planned apart, stitched: a union stacked, a rollup's grouping
    sets, a multiselect aligned."""

    PHASE: ClassVar[str] = "final"
    kind: str
    concept: str
    node: NodeTrace | None


@dataclass(frozen=True)
class StrategyStep(StepData):
    PHASE: ClassVar[str] = "strategy"
    TIMED: ClassVar[bool] = False
    node: NodeTrace | None
    unbuilt_reason: str | None = None


@dataclass(frozen=True)
class ResolveStep(StepData):
    PHASE: ClassVar[str] = "resolve"
    node: NodeTrace | None
    datasource: QdsTrace


@dataclass(frozen=True)
class CtesStep(StepData):
    PHASE: ClassVar[str] = "ctes"
    root: str
    ctes: list[CteTrace]
    # CTEs the optimizer removed, in removal order (after optimization only)
    removed: list[CteTombstone] = field(default_factory=list)


@dataclass(frozen=True)
class DomainGraphStep(StepData):
    """The domain graph the optimizer's join narrowing reads."""

    PHASE: ClassVar[str] = "domain"
    edges: list[Json]
    fds: list[Json]
    canonical_map: dict[str, str]
    # the canonical map with the statement's labels, as the optimizer reads it
    merge_map: dict[str, str]


@dataclass(frozen=True)
class OptimizerStep(StepData):
    """One optimization phase's effect on the CTE list."""

    PHASE: ClassVar[str] = "optimizer"
    phase: str
    rule: str
    loops: int
    added: list[CteTrace]
    removed: list[CteTombstone]
    # CTE name -> field -> [before, after], for CTEs on both sides
    changed: dict[str, dict[str, list[Json]]]


@dataclass(frozen=True)
class SqlStep(StepData):
    PHASE: ClassVar[str] = "sql"
    dialect: str
    statement_index: int
    outputs: list[str]
    ctes: dict[str, str]
    sql: str
    columns: list[str] | None
    rows: list[list[Any]] | None
