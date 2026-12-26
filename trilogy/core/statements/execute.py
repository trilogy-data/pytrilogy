from dataclasses import dataclass, field
from typing import Any, Union

from trilogy.core.enums import (
    CreateMode,
    IOType,
    PersistMode,
    PublishAction,
    QueryComparison,
    ScaleType,
    ValidationScope,
)
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.author.conditions import HavingClause, WhereClause
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.lineage import BuildOrderBy
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.concepts import EnvironmentConceptDict
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.scope_diagnostics.scopes import DerivedValueScope


@dataclass
class CopyQueryMixin:
    target: str
    target_type: IOType


@dataclass
class MaterializedDataset:
    address: Address


@dataclass
class PersistQueryMixin:
    output_to: MaterializedDataset
    datasource: Datasource
    persist_mode: PersistMode
    partition_by: list[str]
    partition_types: list[DataType]
    # DDL an OVERWRITE emits ahead of its insert; `create ... with data` lowers
    # to a persist and keeps its own (stricter) create mode.
    create_mode: CreateMode


@dataclass
class SelectTypeMixin:
    where_clause: Union["WhereClause", None] = field(default=None)
    having_clause: Union["HavingClause", None] = field(default=None)

    @property
    def output_components(self) -> list[ConceptRef]:
        raise NotImplementedError


@dataclass
class ProcessedQuery:
    output_columns: list[ConceptRef]
    ctes: list[CTE | UnionCTE]
    base: CTE | UnionCTE
    hidden_columns: set[str] = field(default_factory=set)
    limit: int | None = None
    order_by: BuildOrderBy | None = None
    local_concepts: EnvironmentConceptDict = field(
        default_factory=EnvironmentConceptDict
    )
    locally_derived: set[str] = field(default_factory=set)
    parameters: dict[str, Any] = field(default_factory=dict)
    # in-query JOIN source address -> canonical target address, so the output
    # projection can render a collapsed source under the name the user wrote.
    scoped_merge_map: dict[str, str] = field(default_factory=dict)
    # observational scope diagnostics (docs/SPEC_query_derived_value_scopes.md);
    # empty when the query has no aggregate/window values or extraction failed.
    derived_value_scopes: list[DerivedValueScope] = field(default_factory=list)
    # plan-shape warnings (a scoped join side the plan never read from);
    # observational, surfaced beside the scope warnings in the result event.
    plan_warnings: list[dict] = field(default_factory=list)


@dataclass
class ProcessedQueryPersist(ProcessedQuery, PersistQueryMixin):
    # The grain keys of the select alone, which pad nothing: no rows here means
    # an all-NULL key written is padding.
    key_rows: "SelectStatement | None" = None


@dataclass
class ProcessedCopyStatement(ProcessedQuery, CopyQueryMixin):
    column_aliases: dict[str, str] = field(default_factory=dict)
    options: dict[str, Any] = field(default_factory=dict)
    # Set when this copy carries an APPEND persist: a file is rewritten whole,
    # so the rows already at the target are part of what has to be written.
    # Holds the target's address for its type; the location is re-pointed at
    # the resolved copy target before it is read.
    append_to: Address | None = None
    # The datasource being built, for its `order by` and `storage` options.
    datasource: Datasource | None = None


@dataclass
class ProcessedRawSQLStatement:
    text: str


@dataclass
class ProcessedCallStatement:
    target: str
    query: ProcessedQuery | None = None


@dataclass
class ProcessedValidateStatement:
    scope: ValidationScope
    targets: list[str] | None


@dataclass
class ProcessedNaturalSelectStatement:
    question: str


@dataclass
class ProcessedValidateNaturalStatement:
    question: str
    expected: ProcessedQuery
    name: str | None
    repetitions: int
    target: float
    comparison: QueryComparison
    tags: list[str]
    timeout: int | None


@dataclass
class ProcessedMockStatement:
    scope: ValidationScope
    targets: list[str]
    scale_factor: int | None = None


@dataclass
class ColumnInfo:
    name: str
    type: DataType
    nullable: bool = True
    primary_key: bool = False
    description: str | None = None


@dataclass
class CreateTableInfo:
    name: str
    columns: list[ColumnInfo]
    partition_keys: list[str] = field(default_factory=list)


@dataclass
class ProcessedCreateStatement:
    scope: ValidationScope
    create_mode: CreateMode
    targets: list[CreateTableInfo]


@dataclass
class ProcessedPublishStatement:
    scope: ValidationScope
    targets: list[str]
    action: PublishAction


@dataclass
class ProcessedStaticValueOutput:
    values: list[dict]


@dataclass
class ProcessedShowStatement:
    output_columns: list[ConceptRef]
    output_values: list[
        BuildConcept
        | BuildDatasource
        | ProcessedQuery
        | ProcessedQueryPersist
        | ProcessedCopyStatement
        | ProcessedValidateStatement
        | ProcessedStaticValueOutput
    ]


@dataclass
class ProcessedChartLayer:
    layer_type: "ChartType"
    query: ProcessedQuery | None = None
    # display names for fields whose binding carried an `as` alias, keyed by
    # the field's safe address; renderers fall back to the address itself
    field_labels: dict[str, str] = field(default_factory=dict)
    # explicit `title '...'` per field, shown verbatim (no humanizing)
    field_titles: dict[str, str] = field(default_factory=dict)
    x_fields: list[str] = field(default_factory=list)
    y_fields: list[str] = field(default_factory=list)
    color_field: str | None = None
    size_field: str | None = None
    group_field: str | None = None
    x_trellis_field: str | None = None
    y_trellis_field: str | None = None
    geo_field: str | None = None
    annotation_field: str | None = None


@dataclass
class ProcessedChartStatement:
    layers: list[ProcessedChartLayer]
    placements: list["ChartPlacement"] = field(default_factory=list)
    hide_legend: bool = False
    show_title: bool = False
    scale_x: ScaleType | None = None
    scale_y: ScaleType | None = None


@dataclass
class ProcessedChartCopyStatement(CopyQueryMixin):
    chart: ProcessedChartStatement = field(
        default_factory=lambda: ProcessedChartStatement(layers=[])
    )
    options: dict[str, Any] = field(default_factory=dict)


# Import here to avoid circular import
from trilogy.core.enums import ChartType
from trilogy.core.statements.author import ChartPlacement, SelectStatement

PROCESSED_STATEMENT_TYPES = (
    ProcessedCopyStatement
    | ProcessedCallStatement
    | ProcessedQuery
    | ProcessedRawSQLStatement
    | ProcessedQueryPersist
    | ProcessedShowStatement
    | ProcessedValidateStatement
    | ProcessedValidateNaturalStatement
    | ProcessedNaturalSelectStatement
    | ProcessedCreateStatement
    | ProcessedPublishStatement
    | ProcessedMockStatement
    | ProcessedChartStatement
    | ProcessedChartCopyStatement
)
