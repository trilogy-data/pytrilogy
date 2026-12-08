"""Per-operator execution statistics, for engines that report them.

A ``QueryProfiler`` turns an engine's own account of the statement it just
ran into ``OperatorStats``; telemetry hangs those under the query span.
DuckDB's is here; BigQuery's, from its job statistics, is in
``bigquery_profile``."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from trilogy.dialect.cancel import _dbapi_connection
from trilogy.dialect.enums import Dialects
from trilogy.engine import EngineConnection
from trilogy.telemetry.model import (
    OperatorStats,
    QueryProfile,
)

NS_PER_S = 1_000_000_000

# DuckDB 2 renamed the operator metrics; read whichever the engine wrote.
_ROWS_KEYS = ("intermediate_rows", "operator_cardinality")
_TIMING_KEYS = ("timing", "operator_timing")
_SCANNED_KEYS = ("rows_scanned", "operator_rows_scanned")
_DUCKDB_COLLECTORS = frozenset({"RESULT_COLLECTOR", "EXPLAIN_ANALYZE"})
_DUCKDB_WRITERS = frozenset(
    {
        "INSERT",
        "BATCH_INSERT",
        "CREATE_TABLE_AS",
        "BATCH_CREATE_TABLE_AS",
        "COPY_TO_FILE",
        "BATCH_COPY_TO_FILE",
        "DELETE",
        "UPDATE",
        "MERGE_INTO",
    }
)
# Operators DuckDB counts nothing for, because they only arrange their
# children's pipelines. A UNION emits what all of them did; a materialized
# CTE holds its definition first and emits what the query reading it did.
_DUCKDB_UNION = "UNION"
_DUCKDB_CTE = "CTE"
_EXTRA_INFO = ("Type", "Join Type", "Function")


class QueryProfiler(Protocol):
    def enable(self, connection: EngineConnection) -> bool:
        """Ask the engine to keep profiles; False when it cannot."""
        ...

    def disable(self, connection: EngineConnection) -> None: ...

    def last_profile(self, connection: EngineConnection) -> QueryProfile | None: ...


def _first(node: Mapping[str, Any], keys: tuple[str, ...]) -> Any | None:
    for key in keys:
        if key in node:
            return node[key]
    return None


def _duckdb_extra(node: Mapping[str, Any]) -> dict[str, Any]:
    extra = node.get("extra_info")
    return extra if isinstance(extra, dict) else {}


def _duckdb_attributes(extra: Mapping[str, Any]) -> dict[str, str]:
    return {
        key.lower().replace(" ", "_"): str(extra[key])
        for key in _EXTRA_INFO
        if key in extra
    }


def duckdb_operator(node: Mapping[str, Any]) -> OperatorStats:
    children = [duckdb_operator(c) for c in node.get("children", [])]
    rows_out = _first(node, _ROWS_KEYS)
    scanned = _first(node, _SCANNED_KEYS)
    timing = _first(node, _TIMING_KEYS)
    name = str(node.get("name") or node.get("operator_name") or "UNKNOWN")
    extra = _duckdb_extra(node)
    # a table function reports a scan count of zero beside the rows it made
    if scanned and not children:
        rows_in: int | None = int(scanned)
    elif children:
        rows_in = sum(c.rows_out or 0 for c in children)
    else:
        rows_in = None
    operator_type = str(node.get("type") or node.get("operator_type") or name)
    if operator_type == _DUCKDB_UNION and children:
        rows_out = rows_in
    elif operator_type == _DUCKDB_CTE and children:
        rows_out = rows_in = children[-1].rows_out
    return OperatorStats(
        name=name.strip(),
        operator_type=operator_type,
        rows_out=None if rows_out is None else int(rows_out),
        rows_in=rows_in,
        cpu_ns=None if timing is None else int(float(timing) * NS_PER_S),
        source=None if "Table" not in extra else str(extra["Table"]),
        attributes=_duckdb_attributes(extra),
        children=children,
    )


def scanned_rows(operators: Sequence[OperatorStats]) -> int | None:
    """Rows the plan's leaves read: what the statement ingested."""
    total: int | None = None
    for operator in operators:
        if operator.children:
            rows = scanned_rows(operator.children)
        elif operator.rows_in is not None:
            rows = operator.rows_in
        else:
            # a leaf that counts no scan (a table function) ingests its output
            rows = operator.rows_out
        if rows is not None:
            total = (total or 0) + rows
    return total


def without_collectors(operators: Sequence[OperatorStats]) -> list[OperatorStats]:
    """The plan beneath the collectors DuckDB wraps it in, which count nothing."""
    output: list[OperatorStats] = []
    for operator in operators:
        if operator.operator_type in _DUCKDB_COLLECTORS:
            output.extend(without_collectors(operator.children))
        else:
            output.append(operator)
    return output


def _duckdb_seconds(section: Any, key: str) -> int | None:
    if not isinstance(section, dict) or key not in section:
        return None
    return int(float(section[key]) * NS_PER_S)


def duckdb_profile(payload: Mapping[str, Any]) -> QueryProfile:
    """A ``get_profiling_information`` document as a profile. DuckDB 2 nests
    the plan under ``operator`` and the query totals under ``query``; DuckDB 1
    puts both at the top level."""
    roots = payload.get("operator", payload.get("children", []))
    operators = [duckdb_operator(node) for node in roots]
    query = payload.get("query", payload)
    timings = {
        "duckdb.total_time_ns": _duckdb_seconds(query, "total_time"),
        "duckdb.latency_ns": _duckdb_seconds(query, "latency"),
        "duckdb.cpu_time_ns": _duckdb_seconds(query, "cpu_time"),
        "duckdb.planner_time_ns": _duckdb_seconds(payload.get("planner"), "total_time"),
        "duckdb.optimizer_time_ns": _duckdb_seconds(
            payload.get("optimizer"), "total_time"
        ),
    }
    operators = without_collectors(operators)
    top = operators[0] if operators else None
    # A write reports one row, its count: what it wrote is what it was fed.
    writes = top is not None and top.operator_type in _DUCKDB_WRITERS
    return QueryProfile(
        operators=operators,
        rows_in=scanned_rows(operators),
        rows_out=None if top is None or writes else top.rows_out,
        rows_written=top.rows_in if top is not None and writes else None,
        attributes={k: v for k, v in timings.items() if v is not None},
    )


def _duckdb_connection(connection: EngineConnection) -> Any | None:
    try:
        from duckdb_engine import ConnectionWrapper
    except ImportError:
        return None
    raw = _dbapi_connection(connection)
    if not isinstance(raw, ConnectionWrapper):
        return None
    # no public accessor; see dialect/cancel.py
    return raw._ConnectionWrapper__c


class DuckDBProfiler:
    def enable(self, connection: EngineConnection) -> bool:
        raw = _duckdb_connection(connection)
        if raw is None or not hasattr(raw, "get_profiling_information"):
            return False
        raw.execute("PRAGMA enable_profiling='no_output'")
        return True

    def disable(self, connection: EngineConnection) -> None:
        raw = _duckdb_connection(connection)
        if raw is not None:
            raw.execute("PRAGMA disable_profiling")

    def last_profile(self, connection: EngineConnection) -> QueryProfile | None:
        raw = _duckdb_connection(connection)
        if raw is None:
            return None
        document = raw.get_profiling_information()
        if not document:
            return None
        return duckdb_profile(json.loads(document))


def profiler_for(dialect: Dialects) -> QueryProfiler | None:
    if dialect == Dialects.DUCK_DB:
        return DuckDBProfiler()
    if dialect == Dialects.BIGQUERY:
        from trilogy.dialect.bigquery_profile import BigQueryProfiler

        return BigQueryProfiler()
    return None
