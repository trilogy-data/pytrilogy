"""BigQuery's job statistics as a ``QueryProfile``.

Read from the finished job's REST resource (``QueryJob._properties``): the
query plan's stages become the operators, and the job's bytes, slots and
timings go on the query span. BigQuery keeps these for every job, so there is
nothing to switch on; a cached result has no plan."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from trilogy.engine import EngineConnection
from trilogy.telemetry.model import AttributeValue, OperatorStats, QueryProfile

NS_PER_MS = 1_000_000
# a CTAS reports no affected rows; its output stage's rows are what it wrote
_WRITES_OUTPUT = {"CREATE_TABLE_AS_SELECT"}
_INTERNAL_SOURCE = "__"


def _int(value: Any) -> int | None:
    """BigQuery spells int64 as a JSON string."""
    try:
        return None if value is None else int(value)
    except (TypeError, ValueError):
        return None


def _stage_source(stage: Mapping[str, Any]) -> str | None:
    """The table a stage read, from its ``FROM <table> [AS alias]`` step."""
    for step in stage.get("steps", []):
        if step.get("kind") != "READ":
            continue
        for substep in step.get("substeps", []):
            if not isinstance(substep, str) or not substep.startswith("FROM "):
                continue
            table = substep[5:].split(" AS ")[0].strip()
            if table and not table.startswith(_INTERNAL_SOURCE):
                return table
    return None


def _stage_attributes(stage: Mapping[str, Any]) -> dict[str, str]:
    attributes = {
        "steps": ",".join(str(s.get("kind")) for s in stage.get("steps", [])),
        "status": stage.get("status"),
    }
    start, end = _int(stage.get("startMs")), _int(stage.get("endMs"))
    if start is not None and end is not None:
        attributes["duration_ms"] = str(end - start)
    return {k: str(v) for k, v in attributes.items() if v}


def _stage_operator(
    stage: Mapping[str, Any], children: list[OperatorStats]
) -> OperatorStats:
    name = str(stage.get("name") or stage.get("id") or "stage")
    slot_ms = _int(stage.get("slotMs"))
    return OperatorStats(
        name=name,
        # "S03: Join+" -> "Join+"
        operator_type=name.partition(": ")[2] or name,
        rows_in=_int(stage.get("recordsRead")),
        rows_out=_int(stage.get("recordsWritten")),
        cpu_ns=None if slot_ms is None else slot_ms * NS_PER_MS,
        source=_stage_source(stage),
        attributes=_stage_attributes(stage),
        children=children,
    )


def _build(
    stage_id: str, by_id: Mapping[str, Mapping[str, Any]], owner: Mapping[str, str]
) -> OperatorStats:
    children = [_build(c, by_id, owner) for c, p in owner.items() if p == stage_id]
    return _stage_operator(by_id[stage_id], children)


def stage_tree(plan: Sequence[Mapping[str, Any]]) -> list[OperatorStats]:
    """The plan's stages as a tree from its output. A stage that feeds more
    than one is placed under the first, so no rows are counted twice."""
    by_id = {str(s.get("id")): s for s in plan}
    owner: dict[str, str] = {}
    for stage in plan:
        for source in stage.get("inputStages", []):
            owner.setdefault(str(source), str(stage.get("id")))
    # stages that reference an id not in the plan are left where they are
    owner = {c: p for c, p in owner.items() if c in by_id}
    roots = [sid for sid in by_id if sid not in owner]
    return [_build(sid, by_id, owner) for sid in reversed(roots)]


def _span_ns(statistics: Mapping[str, Any], start: str, end: str) -> int | None:
    started, ended = _int(statistics.get(start)), _int(statistics.get(end))
    if started is None or ended is None:
        return None
    return (ended - started) * NS_PER_MS


def _leaf_rows(operators: Sequence[OperatorStats]) -> int | None:
    rows = [o.rows_in if not o.children else _leaf_rows(o.children) for o in operators]
    found = [r for r in rows if r is not None]
    return sum(found) if found else None


def bigquery_profile(resource: Mapping[str, Any]) -> QueryProfile:
    statistics = resource.get("statistics", {})
    query = statistics.get("query", {})
    reference = resource.get("jobReference", {})
    operators = stage_tree(query.get("queryPlan", []))
    affected = _int(query.get("numDmlAffectedRows"))
    attributes: dict[str, AttributeValue | None] = {
        "bigquery.job_id": reference.get("jobId"),
        "bigquery.location": reference.get("location"),
        "bigquery.statement_type": query.get("statementType"),
        "bigquery.cache_hit": query.get("cacheHit"),
        "bigquery.bytes_processed": _int(query.get("totalBytesProcessed")),
        "bigquery.bytes_billed": _int(query.get("totalBytesBilled")),
        "bigquery.slot_ms": _int(query.get("totalSlotMs")),
        "bigquery.total_time_ns": _span_ns(statistics, "startTime", "endTime"),
        "bigquery.queued_time_ns": _span_ns(statistics, "creationTime", "startTime"),
    }
    top = operators[0] if operators else None
    top_rows = None if top is None else top.rows_out
    writes = affected is not None or query.get("statementType") in _WRITES_OUTPUT
    return QueryProfile(
        operators=operators,
        rows_in=_leaf_rows(operators),
        rows_out=None if writes else top_rows,
        rows_written=(
            affected if affected is not None else (top_rows if writes else None)
        ),
        attributes={k: v for k, v in attributes.items() if v is not None},
    )


class BigQueryProfiler:
    """Profiles the native engine's jobs (``BigQueryConnection``); the
    sqlalchemy-bigquery path exposes no job and reports nothing."""

    def enable(self, connection: EngineConnection) -> bool:
        from trilogy.dialect.bigquery_engine import BigQueryConnection

        return isinstance(connection, BigQueryConnection)

    def disable(self, connection: EngineConnection) -> None:
        return None

    def last_profile(self, connection: EngineConnection) -> QueryProfile | None:
        from trilogy.dialect.bigquery_engine import BigQueryConnection

        if not isinstance(connection, BigQueryConnection):
            return None
        job, connection.last_job = connection.last_job, None
        if job is None:
            return None
        # ``to_api_repr`` is the job's request and carries no statistics;
        # ``execute`` waited on ``result()``, which loaded them here
        return bigquery_profile(job._properties)
