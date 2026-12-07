"""Span model for operational telemetry. Stdlib only, and independent of any
wire format: exporters translate these (see ``trilogy.telemetry.otlp``)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import Enum

AttributeValue = str | bool | int | float | Sequence[str]

# Attribute keys. ``db.*`` follow the OpenTelemetry database conventions.
OPERATION = "trilogy.operation"
LOCATION = "trilogy.location"
RUN_ID = "trilogy.run_id"
STATEMENT_TYPE = "trilogy.statement.type"
ROWS_IN = "trilogy.rows.in"
ROWS_OUT = "trilogy.rows.out"
ROWS_FETCHED = "trilogy.rows.fetched"
ROWS_AFFECTED = "trilogy.rows.affected"
OPERATOR_TYPE = "trilogy.operator.type"
OPERATOR_SOURCE = "trilogy.operator.source"
OPERATOR_CPU_NS = "trilogy.operator.cpu_time_ns"
SQL_BYTES = "trilogy.sql.bytes"
ASSET_REASON = "trilogy.asset.reason"
ASSET_KIND = "trilogy.asset.kind"
FILE_PATH = "trilogy.file"
STATEMENT_INDEX = "trilogy.statement.index"
DB_SYSTEM = "db.system.name"


class Operation(str, Enum):
    RUN = "run"
    FILE = "file"
    ASSET = "asset"
    STATEMENT = "statement"
    PARSE = "parse"
    PLAN = "plan"
    COMPILE = "compile"
    QUERY = "query"
    FETCH = "fetch"
    # One physical operator of an engine's query plan. Its rows and CPU time
    # are measured; its start/end are the enclosing query's, not its own.
    OPERATOR = "operator"


class Location(str, Enum):
    """Where a span's time was spent: in this process, or waiting on the engine."""

    LOCAL = "local"
    REMOTE = "remote"


class Detail(str, Enum):
    SPANS = "spans"
    # Also ask the engine for its per-operator profile, where it has one.
    OPERATORS = "operators"


class Status(str, Enum):
    UNSET = "unset"
    OK = "ok"
    ERROR = "error"


@dataclass
class Span:
    name: str
    trace_id: str
    span_id: str
    parent_span_id: str | None
    start_ns: int
    end_ns: int = 0
    attributes: dict[str, AttributeValue] = field(default_factory=dict)
    status: Status = Status.UNSET
    status_message: str | None = None

    @property
    def duration_ns(self) -> int:
        return max(self.end_ns - self.start_ns, 0)

    @property
    def operation(self) -> str | None:
        value = self.attributes.get(OPERATION)
        return value if isinstance(value, str) else None

    @property
    def location(self) -> str | None:
        value = self.attributes.get(LOCATION)
        return value if isinstance(value, str) else None

    def set(self, key: str, value: AttributeValue | None) -> None:
        if value is not None:
            self.attributes[key] = value


@dataclass(frozen=True)
class Resource:
    """What produced the spans; constant for a run."""

    attributes: dict[str, AttributeValue]


@dataclass
class OperatorStats:
    """One node of an engine's executed plan."""

    name: str
    operator_type: str
    rows_out: int | None = None
    rows_in: int | None = None
    cpu_ns: int | None = None
    attributes: dict[str, AttributeValue] = field(default_factory=dict)
    children: list[OperatorStats] = field(default_factory=list)


@dataclass
class QueryProfile:
    """An engine's account of the statement it just ran."""

    operators: list[OperatorStats]
    # rows read from sources, rows the statement produced, rows it wrote
    rows_in: int | None = None
    rows_out: int | None = None
    rows_written: int | None = None
    attributes: dict[str, AttributeValue] = field(default_factory=dict)
