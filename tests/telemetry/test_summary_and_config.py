from pathlib import Path

import pytest

from trilogy.telemetry import (
    BackgroundExporter,
    Detail,
    MultiExporter,
    Operation,
    OperatorStats,
    OTLPFileExporter,
    OTLPHttpExporter,
    Span,
    get_tracer,
    render_markdown,
    summarize,
)
from trilogy.telemetry.config import (
    ENV_TELEMETRY_DETAIL,
    ENV_TELEMETRY_ENDPOINT,
    ENV_TELEMETRY_FILE,
    ENV_TELEMETRY_HEADERS,
    ENV_TRACEPARENT,
    parse_headers,
    resolve_detail,
    resolve_exporter,
    telemetry_run,
)
from trilogy.telemetry.model import (
    LOCATION,
    OPERATION,
    QUERY_OPERATORS,
    ROWS_AFFECTED,
    ROWS_FETCHED,
    ROWS_IN,
    ROWS_OUT,
    Status,
    encode_operators,
)
from trilogy.telemetry.summary import read_spans

MS = 1_000_000


def make(
    span_id: str,
    parent: str | None,
    operation: str,
    start: int,
    end: int,
    location: str = "local",
    **attributes: int,
) -> Span:
    return Span(
        name=span_id,
        trace_id="t",
        span_id=span_id,
        parent_span_id=parent,
        start_ns=start * MS,
        end_ns=end * MS,
        attributes={OPERATION: operation, LOCATION: location, **attributes},
        status=Status.OK,
    )


def profiled(query: Span) -> Span:
    scan = OperatorStats("scan", "TABLE_SCAN", rows_out=7, rows_in=7, source="t")
    top = OperatorStats("op", "FILTER", rows_out=3, rows_in=7, children=[scan])
    query.attributes.update(
        {ROWS_IN: 7, ROWS_OUT: 3, QUERY_OPERATORS: encode_operators([top])}
    )
    return query


def tree() -> list[Span]:
    return [
        make("run", None, "run", 0, 100),
        make("file", "run", "file", 0, 90),
        make("stmt", "file", "statement", 10, 70),
        make("plan", "stmt", "plan", 10, 20),
        make("q1", "stmt", "query", 20, 30, "remote", **{ROWS_IN: 5, ROWS_AFFECTED: 5}),
        profiled(make("q2", "stmt", "query", 30, 50, "remote")),
        make("fetch", "stmt", "fetch", 50, 60, "remote", **{ROWS_FETCHED: 3}),
    ]


def test_remote_and_local_time_split():
    summaries = {s.span.name: s for s in summarize(tree())}
    assert list(summaries) == ["run", "file", "stmt"]
    statement = summaries["stmt"]
    assert (statement.total_ns, statement.remote_ns, statement.local_ns) == (
        60 * MS,
        40 * MS,
        20 * MS,
    )
    assert (statement.rows_in, statement.rows_out) == (12, 3)
    assert (statement.rows_written, statement.rows_fetched) == (5, 3)
    assert [(d, o.name) for d, o in statement.operators] == [(0, "op"), (1, "scan")]
    assert summaries["run"].remote_ns == 40 * MS
    assert [s.depth for s in summaries.values()] == [0, 1, 2]


def test_summarize_selected_operations():
    assert [s.span.name for s in summarize(tree(), [Operation.FILE])] == ["file"]


def test_orphaned_spans_are_roots():
    spans = [make("stmt", "exported-elsewhere", "statement", 0, 10)]
    assert [s.depth for s in summarize(spans)] == [0]


def test_markdown():
    report = render_markdown(tree())
    assert "| run | run | 100.0 | 40.0 | 60.0 | 40% | 12 | 3 | 5 | 3 | ok |" in report
    assert "## stmt operators" in report
    assert "| op |  | 7 | 3 |  |" in report
    assert "| &nbsp;&nbsp;scan | t | 7 | 7 |  |" in report
    by_name = render_markdown(tree(), operators_for=["file"])
    assert "## file operators" in by_name and "## stmt operators" not in by_name


def test_parse_headers():
    assert parse_headers("a=1, b = x=y ,bad,") == {"a": "1", "b": "x=y"}
    assert parse_headers(None) == {}


def test_resolve_exporter(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    for name in (ENV_TELEMETRY_FILE, ENV_TELEMETRY_ENDPOINT, ENV_TELEMETRY_HEADERS):
        monkeypatch.delenv(name, raising=False)
    assert resolve_exporter(None) is None
    monkeypatch.setenv(ENV_TELEMETRY_FILE, str(tmp_path / "env.jsonl"))
    from_env = resolve_exporter(None)
    assert isinstance(from_env, OTLPFileExporter) and from_env.path.name == "env.jsonl"
    from_flag = resolve_exporter(str(tmp_path / "flag.jsonl"))
    assert isinstance(from_flag, OTLPFileExporter)
    assert from_flag.path.name == "flag.jsonl"
    monkeypatch.setenv(ENV_TELEMETRY_ENDPOINT, "http://collector:4318")
    monkeypatch.setenv(ENV_TELEMETRY_HEADERS, "x-key=abc")
    both = resolve_exporter(None)
    assert isinstance(both, MultiExporter)
    background = both.exporters[1]
    assert isinstance(background, BackgroundExporter)
    http = background.exporter
    assert isinstance(http, OTLPHttpExporter)
    both.shutdown()
    assert http.url == "http://collector:4318/v1/traces"
    assert http.headers["x-key"] == "abc"


def test_resolve_detail(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv(ENV_TELEMETRY_DETAIL, raising=False)
    assert resolve_detail(None) == Detail.SPANS
    monkeypatch.setenv(ENV_TELEMETRY_DETAIL, "OPERATORS")
    assert resolve_detail(None) == Detail.OPERATORS
    assert resolve_detail("spans") == Detail.SPANS


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name in (
        ENV_TELEMETRY_FILE,
        ENV_TELEMETRY_ENDPOINT,
        ENV_TELEMETRY_DETAIL,
        ENV_TRACEPARENT,
    ):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def test_telemetry_run_is_off_without_a_destination(clean_env):
    with telemetry_run("run", None, None) as tracer:
        assert tracer is None and get_tracer() is None


def test_telemetry_run_correlates_with_the_run_id(tmp_path: Path, clean_env):
    path = tmp_path / "t.jsonl"
    run_id = "0af7651916cd43dd8448eb211c80319c"
    with telemetry_run("run", str(path), run_id, detail="operators") as tracer:
        assert tracer is not None and tracer.detail == Detail.OPERATORS
        assert tracer.resource.attributes["trilogy.run_id"] == run_id
    (root,) = read_spans(path)
    assert (root.name, root.trace_id) == ("trilogy run", run_id)


def test_telemetry_run_joins_a_traceparent(tmp_path: Path, clean_env):
    trace, parent = "1" * 32, "2" * 16
    clean_env.setenv(ENV_TRACEPARENT, f"00-{trace}-{parent}-01")
    path = tmp_path / "t.jsonl"
    with telemetry_run("refresh", str(path), "nightly"):
        pass
    (root,) = read_spans(path)
    assert (root.trace_id, root.parent_span_id) == (trace, parent)


def test_bad_configuration_disables_telemetry(clean_env):
    clean_env.setenv(ENV_TELEMETRY_ENDPOINT, "ftp://nope")
    with telemetry_run("run", None, None) as tracer:
        assert tracer is None
    clean_env.delenv(ENV_TELEMETRY_ENDPOINT)
    clean_env.setenv(ENV_TELEMETRY_DETAIL, "everything")
    with telemetry_run("run", "unused.jsonl", None) as tracer:
        assert tracer is None
