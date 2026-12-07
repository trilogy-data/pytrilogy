import os
from pathlib import Path

import pytest
from click.testing import CliRunner
from sqlalchemy.exc import DataError

from trilogy import Dialects
from trilogy.io import run
from trilogy.io.telemetry import reporting
from trilogy.scripts.trilogy import cli
from trilogy.telemetry import (
    ErrorDetail,
    InMemoryExporter,
    OTLPFileExporter,
    Status,
    read_spans,
    tracing,
)
from trilogy.telemetry.config import ENV_TELEMETRY_ERRORS, resolve_errors
from trilogy.telemetry.sources import ERRORS_ENV, SPOOL_ENV, source_span
from trilogy.telemetry.tracer import open_spool

SECRET = "sk-live-0123456789"
FAILING_SQL = f"select cast('{SECRET}' as integer)"


def boom():
    raise ValueError(f"upstream refused https://bucket/x?sig={SECRET}")


def test_query_errors_keep_their_message_by_default():
    exporter = InMemoryExporter()
    engine = Dialects.DUCK_DB.default_executor()
    with pytest.raises(DataError), tracing(exporter):
        engine.execute_raw_sql(FAILING_SQL)
    (query,) = [s for s in exporter.spans if s.name == "query"]
    assert query.status == Status.ERROR and SECRET in (query.status_message or "")


def test_type_detail_keeps_no_error_text(tmp_path: Path):
    trace = tmp_path / "trace.jsonl"
    engine = Dialects.DUCK_DB.default_executor()
    with (
        pytest.raises(DataError),
        tracing(OTLPFileExporter(trace), errors=ErrorDetail.TYPE),
    ):
        engine.execute_raw_sql(FAILING_SQL)
    assert SECRET not in trace.read_text()
    failed = [s for s in read_spans(trace) if s.status == Status.ERROR]
    assert failed and all(" " not in (s.status_message or "") for s in failed)


def test_a_script_writes_no_error_text_when_told_not_to(tmp_path: Path):
    spool = open_spool(ErrorDetail.TYPE)
    assert spool is not None
    try:
        assert run(boom, argv=["--output", str(tmp_path / "out.arrow")]) == 65
        (path,) = spool.directory.glob("*.json")
        assert SECRET not in path.read_text()
        (record,) = spool.records()
        assert record["error"] == "ValueError" == record["error_type"]
    finally:
        spool.close()
    assert ERRORS_ENV not in os.environ


def test_an_older_scripts_message_is_dropped_on_adoption():
    record = {"script": "s.py", "start_ns": 1, "error": f"ValueError: {SECRET}"}
    span = source_span(record, "t" * 32, None, ErrorDetail.TYPE)
    assert span.status == Status.ERROR and span.status_message == "ValueError"
    kept = source_span(record, "t" * 32, None)
    assert SECRET in (kept.status_message or "")


def test_a_script_keeps_its_message_by_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv(SPOOL_ENV, str(tmp_path))
    monkeypatch.delenv(ERRORS_ENV, raising=False)
    with pytest.raises(ValueError), reporting():
        boom()
    (path,) = tmp_path.glob("*.json")
    assert SECRET in path.read_text()


def test_resolve_errors(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv(ENV_TELEMETRY_ERRORS, raising=False)
    assert resolve_errors(None) == ErrorDetail.MESSAGE
    monkeypatch.setenv(ENV_TELEMETRY_ERRORS, "TYPE")
    assert resolve_errors(None) == ErrorDetail.TYPE
    assert resolve_errors("message") == ErrorDetail.MESSAGE


def test_cli_flag(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("TRACEPARENT", raising=False)
    trace = tmp_path / "trace.jsonl"
    query = f"select cast('{SECRET}' as int) -> x;"
    args = ["run", query, "duckdb", "--telemetry-file", str(trace)]
    result = CliRunner().invoke(cli, [*args, "--telemetry-errors", "type"])
    assert result.exit_code != 0
    assert trace.exists() and SECRET not in trace.read_text()
