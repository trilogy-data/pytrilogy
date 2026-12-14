"""Span model for operational telemetry. Stdlib only, and independent of any
wire format: exporters translate these (see ``trilogy.telemetry.otlp``)."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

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
# The engine's executed plan for a query, as JSON (``encode_operators``).
# Operators are not spans: an engine reports what each one cost and moved,
# not when it ran, and a vectorized engine interleaves them anyway.
QUERY_OPERATORS = "trilogy.query.operators"
SQL_BYTES = "trilogy.sql.bytes"
ASSET_REASON = "trilogy.asset.reason"
ASSET_KIND = "trilogy.asset.kind"
FILE_PATH = "trilogy.file"
STATEMENT_INDEX = "trilogy.statement.index"
# time a planned statement sat before it ran, while others were planned
STATEMENT_WAIT_NS = "trilogy.statement.wait_ns"
DB_SYSTEM = "db.system.name"
# A script datasource's own report of one run (``trilogy.telemetry.sources``).
SOURCE_SCRIPT = "trilogy.source.script"
SOURCE_NAME = "trilogy.source.name"
SOURCE_PID = "trilogy.source.pid"
# from launch to the script's own start: uv, the interpreter and its imports
SOURCE_STARTUP_NS = "trilogy.source.startup_ns"
SOURCE_EXIT_CODE = "trilogy.source.exit_code"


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
    SOURCE = "source"


class Location(str, Enum):
    """Where a span's time was spent: in this process, or waiting on the engine."""

    LOCAL = "local"
    REMOTE = "remote"


class Detail(str, Enum):
    SPANS = "spans"
    # Also ask the engine for its per-operator profile, where it has one.
    OPERATORS = "operators"


class ErrorDetail(str, Enum):
    """How much of an exception an errored span keeps. Its text can carry
    query values or signed URLs, so ``type`` keeps the exception's name only."""

    MESSAGE = "message"
    TYPE = "type"


def describe_error(error: BaseException, detail: ErrorDetail, limit: int) -> str:
    name = type(error).__name__
    if detail == ErrorDetail.TYPE:
        return name
    return f"{name}: {error}"[:limit]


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
    # summed across threads: a cost, not a duration
    cpu_ns: int | None = None
    # the table or file a scan read
    source: str | None = None
    attributes: dict[str, str] = field(default_factory=dict)
    children: list[OperatorStats] = field(default_factory=list)

    def as_record(self) -> dict[str, Any]:
        record: dict[str, Any] = {"name": self.name, "type": self.operator_type}
        optional = {
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "cpu_time_ns": self.cpu_ns,
            "source": self.source,
            "attributes": self.attributes or None,
            "children": [c.as_record() for c in self.children] or None,
        }
        record.update({k: v for k, v in optional.items() if v is not None})
        return record

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> OperatorStats:
        return cls(
            name=record["name"],
            operator_type=record.get("type", record["name"]),
            rows_out=record.get("rows_out"),
            rows_in=record.get("rows_in"),
            cpu_ns=record.get("cpu_time_ns"),
            source=record.get("source"),
            attributes=dict(record.get("attributes", {})),
            children=[cls.from_record(c) for c in record.get("children", [])],
        )


def encode_operators(operators: Sequence[OperatorStats]) -> str:
    return json.dumps([o.as_record() for o in operators], separators=(",", ":"))


def decode_operators(encoded: str) -> list[OperatorStats]:
    return [OperatorStats.from_record(r) for r in json.loads(encoded)]


@dataclass
class QueryProfile:
    """An engine's account of the statement it just ran."""

    operators: list[OperatorStats]
    # rows read from sources, rows the statement produced, rows it wrote
    rows_in: int | None = None
    rows_out: int | None = None
    rows_written: int | None = None
    attributes: dict[str, AttributeValue] = field(default_factory=dict)
