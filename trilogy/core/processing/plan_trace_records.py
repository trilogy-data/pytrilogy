"""The plan trace's snapshots: copies of a concept, datasource, keyspace,
strategy node, query datasource or CTE taken at record time."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# A planner object snapshotted by `jsonable`.
Json = Any


@dataclass(frozen=True)
class ConceptTrace:
    address: str
    purpose: str
    derivation: str
    granularity: str
    datatype: str
    keys: list[str]
    grain: list[str]
    lineage: str | None
    pseudonyms: list[str]
    modifiers: list[str]


@dataclass(frozen=True)
class ColumnTrace:
    alias: str
    concept: str
    partial: bool
    nullable: bool
    origin: str | None


@dataclass(frozen=True)
class DatasourceTrace:
    name: str
    identifier: str
    address: str
    grain: list[str]
    where: str | None
    non_partial_for: str | None
    columns: list[ColumnTrace]
    column_level_partial: list[str]


@dataclass(frozen=True)
class EnvironmentTrace:
    datasources: list[DatasourceTrace]
    statement_outputs: list[str] | None
    statement_hidden: list[str] | None
    # aggregate address -> the partial it re-aggregates from
    partial_sources: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class SpanScopeTrace:
    unextended: list[str]
    totalled: list[str]
    held: list[str]
    reads: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RegionTrace:
    index: int
    present: list[str]
    spans: list[str]
    has_own_rows: bool
    emptied_by: list[str]
    witnesses: list[str]
    completions: list[Json]
    reach: list[str]
    own_reach: list[str]
    filtered: bool
    describe: str
    witness_spans: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class PaddingNullTrace:
    address: str
    region: str
    null: bool


@dataclass(frozen=True)
class KeyspaceTrace:
    describe: str
    regions: list[RegionTrace]
    outputs: list[str]
    keys_by_address: dict[str, list[str]]
    span_reach: dict[str, list[str]]
    witnessed: dict[str, str]
    unread_spans: list[str]
    value_null_spans: list[str]
    axis_arms: list[list[str]]
    padding_nulls: list[PaddingNullTrace]
    output_demanded_spans: list[str]
    in_play_spans: list[str]
    families: list[list[str]]
    # output address -> "defined" | "carried" | "absent", one per region
    matrix: dict[str, list[str]]


@dataclass(frozen=True)
class EdgeTrace:
    u: str
    v: str
    kind: str | None = None
    phase: str | None = None
    alt_group: str | None = None


@dataclass(frozen=True)
class GraphTrace:
    nodes: dict[str, Json]
    edges: list[EdgeTrace]


@dataclass(frozen=True)
class JoinTrace:
    """One join at any stage: a node's sides are "Type<group>", a query
    datasource's identifiers, a CTE's names (`left` None: the FROM base)."""

    left: str | None
    right: str
    type: str
    pairs: list[str]
    modifiers: list[str]
    concepts: list[str] = field(default_factory=list)
    condition: str | None = None


@dataclass(frozen=True)
class NodeRef:
    """A node already expanded elsewhere in the same tree."""

    ref: str
    type: str


@dataclass(frozen=True)
class NodeTrace:
    id: str
    type: str
    outputs: list[str]
    inputs: list[str]
    hidden: list[str]
    grain: list[str] | None
    conditions: str | None
    preexisting_conditions: str | None
    partial: list[str]
    nullable: list[str]
    rollup: list[str]
    existence: list[str]
    force_group: bool | None
    limit: int | None
    region_spans: list[str]
    region_boundary: bool
    parents: list[NodeTrace | NodeRef]
    # the group whose build produced this node, when it carries one
    group: str | None = None
    # the build context (group id or "FINAL") whose `plan_source` made it
    sourced_in: str | None = None
    ordering: str | None = None
    # SelectNode
    datasource: str | None = None
    # MergeNode
    host_stitch: bool | None = None
    preserve_parents: bool | None = None
    whole_grain: bool | None = None
    force_join_type: str | None = None
    span_scope: SpanScopeTrace | None = None
    joins: list[JoinTrace] | None = None
    planned_pairs: PlannedPairsTrace | None = None
    # parents (as "Type<group>") that only supply values, or only a WHERE
    # aggregate's groups
    lookups: list[str] | None = None
    gates: list[str] | None = None


@dataclass(frozen=True)
class PlannedPairsTrace:
    # parent ("Type<group>") -> the planned groups whose rows it holds
    sides: dict[str, list[str]]
    # "group + group" -> what they may pair on
    keys: dict[str, list[str]]
    grain_paired: list[str]
    order: list[str]


@dataclass(frozen=True)
class UnnestTrace:
    unnest: list[str] | str
    alias: str


@dataclass(frozen=True)
class TableRef:
    name: str
    kind: str = "table"


@dataclass(frozen=True)
class QdsRef:
    """A query datasource already expanded elsewhere in the same tree."""

    ref: str
    identifier: str


@dataclass(frozen=True)
class QdsTrace:
    id: str
    identifier: str
    source_type: str
    grain: list[str]
    outputs: list[str]
    hidden: list[str]
    condition: str | None
    group_required: bool
    force_group: bool | None
    limit: int | None
    partial: list[str]
    nullable: list[str]
    region_spans: list[str]
    zero_filled: list[str]
    joins: list[JoinTrace | UnnestTrace]
    datasources: list[QdsTrace | QdsRef | TableRef]
    inputs: list[str] = field(default_factory=list)
    set_operator: str | None = None
    rollup: list[str] = field(default_factory=list)
    join_derived: list[str] = field(default_factory=list)
    # concept -> the identifiers it is an existence check against
    existence_sources: dict[str, list[str]] = field(default_factory=dict)
    ordering: str | None = None
    base_datasource: str | None = None
    region_zero_filled: list[str] = field(default_factory=list)
    distinct_counts: list[str] = field(default_factory=list)
    at_grain_aggregates: list[str] = field(default_factory=list)
    partial_sources: dict[str, str] = field(default_factory=dict)
    presence_marker: str | None = None
    grouping_sets: Json = None
    group: str | None = None
    kind: str = "query"


@dataclass(frozen=True)
class CteTrace:
    name: str
    kind: str
    outputs: list[str]
    hidden: list[str]
    grain: list[str]
    parents: list[str]
    partial: list[str]
    rollup: list[str]
    limit: int | None
    order_by: str | None
    # the group whose node this CTE renders, when it carries one
    group: str | None = None
    # concept -> the CTEs it is an existence check against
    existence_sources: dict[str, list[str]] = field(default_factory=dict)
    # CTE
    base: str | None = None
    group_to_grain: bool | None = None
    condition: str | None = None
    # "feeder: probe = member, ..."
    semi_join_filters: list[str] | None = None
    nullable: list[str] | None = None
    join_derived: list[str] | None = None
    region_zero_filled: list[str] | None = None
    zero_filled: list[str] | None = None
    distinct_counts: list[str] | None = None
    at_grain_aggregates: list[str] | None = None
    # the padding and empty-total flags `trilogy.core.padding` set
    padding: list[str] | None = None
    partial_sources: dict[str, str] | None = None
    grouping_sets: Json = None
    collapsed_filters: list[str] | None = None
    inlined: list[str] | None = None
    base_name: str | None = None
    base_alias: str | None = None
    input_provider: str | None = None
    joins: list[JoinTrace | UnnestTrace] | None = None
    # UnionCTE
    operator: str | None = None
    internal: list[str] | None = None


@dataclass(frozen=True)
class CteTombstone:
    name: str
    # the optimization phase and its rule; the phase removed it by merging it
    # into `merged_into`, or it went unreferenced (e.g. inlined) and was swept
    phase: str
    rule: str
    merged_into: str | None
