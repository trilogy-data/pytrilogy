from pathlib import Path

import pytest
from click.testing import CliRunner

from tests.scripts.test_execution_report import (
    RUN_A,
    _refresh_workspace,
    _run_workspace,
    read_report,
)
from trilogy.scripts.trilogy import cli
from trilogy.telemetry import Span, get_tracer, query_operators, read_spans
from trilogy.telemetry.config import ENV_TELEMETRY_FILE, ENV_TRACEPARENT
from trilogy.telemetry.model import ROWS_FETCHED, ROWS_OUT


@pytest.fixture
def runner(monkeypatch: pytest.MonkeyPatch) -> CliRunner:
    monkeypatch.delenv(ENV_TRACEPARENT, raising=False)
    return CliRunner()


def of(spans: list[Span], operation: str) -> list[Span]:
    return [s for s in spans if s.operation == operation]


def ancestors(span: Span, spans: list[Span]) -> list[str]:
    by_id = {s.span_id: s for s in spans}
    chain: list[str] = []
    while span.parent_span_id in by_id:
        span = by_id[span.parent_span_id]
        chain.append(span.operation or "")
    return chain


def test_run_file_writes_a_trace(runner: CliRunner, tmp_path: Path):
    script = tmp_path / "a.preql"
    script.write_text(RUN_A, encoding="utf-8")
    trace, report = tmp_path / "trace.jsonl", tmp_path / "report.jsonl"
    result = runner.invoke(
        cli,
        [
            "run",
            str(script),
            "duckdb",
            "--telemetry-file",
            str(trace),
            "--telemetry-detail",
            "operators",
            "--report-file",
            str(report),
        ],
    )
    assert result.exit_code == 0, result.output
    assert get_tracer() is None
    spans = read_spans(trace)
    (root,) = of(spans, "run")
    assert root.name == "trilogy run" and root.parent_span_id is None
    assert root.trace_id == read_report(report)[0]["run_id"]
    (file_span,) = of(spans, "file")
    assert Path(file_span.name).name == "a.preql"
    (statement,) = of(spans, "statement")
    (query,) = [q for q in of(spans, "query") if ROWS_OUT in q.attributes][-1:]
    assert ancestors(query, spans) == ["statement", "file", "run"]
    assert query.attributes[ROWS_OUT] == 2
    (fetch,) = of(spans, "fetch")
    assert fetch.parent_span_id == statement.span_id
    assert fetch.attributes[ROWS_FETCHED] == 2
    assert query_operators(query)


def test_run_directory_traces_every_file(
    runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _run_workspace(tmp_path)
    trace = tmp_path / "out" / "trace.jsonl"
    monkeypatch.setenv(ENV_TELEMETRY_FILE, str(trace))
    result = runner.invoke(cli, ["run", str(tmp_path), "duckdb"])
    assert result.exit_code == 0, result.output
    spans = read_spans(trace)
    (root,) = of(spans, "run")
    files = of(spans, "file")
    assert sorted(Path(f.name).name for f in files) == ["a.preql", "b.preql"]
    assert all(f.parent_span_id == root.span_id for f in files)
    assert len(of(spans, "statement")) == 2
    assert not any(query_operators(q) for q in of(spans, "query"))


def test_refresh_traces_each_asset(runner: CliRunner, tmp_path: Path):
    _refresh_workspace(tmp_path)
    trace = tmp_path / "trace.jsonl"
    result = runner.invoke(
        cli, ["refresh", str(tmp_path), "duckdb", "--telemetry-file", str(trace)]
    )
    assert result.exit_code == 0, result.output
    spans = read_spans(trace)
    assert [s.name for s in of(spans, "run")] == ["trilogy refresh"]
    (asset,) = of(spans, "asset")
    assert "target_events" in asset.name
    under_asset = [s for s in spans if "asset" in ancestors(s, spans)]
    assert of(under_asset, "query")


def test_failed_run_still_exports(runner: CliRunner, tmp_path: Path):
    trace = tmp_path / "trace.jsonl"
    result = runner.invoke(
        cli,
        ["run", "select missing_concept;", "duckdb", "--telemetry-file", str(trace)],
    )
    assert result.exit_code != 0
    (root,) = of(read_spans(trace), "run")
    assert root.status.value == "error"


def test_no_trace_without_a_destination(
    runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.delenv(ENV_TELEMETRY_FILE, raising=False)
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli, ["run", "select 1 -> num;", "duckdb"])
    assert result.exit_code == 0, result.output
    assert list(tmp_path.iterdir()) == []
