import json
import os
from pathlib import Path

import pytest

from trilogy import Dialects, Environment
from trilogy.execution import DuckDBConfig
from trilogy.io import telemetry as source_side
from trilogy.telemetry import InMemoryExporter, Span, launch, summarize, tracing
from trilogy.telemetry.model import (
    ROWS_OUT,
    SOURCE_EXIT_CODE,
    SOURCE_NAME,
    SOURCE_PID,
    SOURCE_SCRIPT,
    SOURCE_STARTUP_NS,
    ErrorDetail,
    Operation,
    Status,
)
from trilogy.telemetry.sources import SPOOL_ENV, SourceSpool, source_span
from trilogy.telemetry.tracer import Tracer, open_spool

SCRIPTS = Path(__file__).parent.parent / "engine" / "scripts"

MODEL = """
key id int;
property id.state string;
property id.score float;
datasource src(id:id, state:state, score:score) grain (id)
file `./pushdown_source.py`;
select state, sum(score) as total where id > 30;
"""


def record(script: str = "/x/fib.py", start: int = 100, **fields) -> dict:
    base = {
        "version": 1,
        "script": script,
        "source": None,
        "pid": 7,
        "start_ns": start,
        "end_ns": start + 50,
        "rows": 3,
        "error": None,
    }
    return {**base, **fields}


def report(spool: SourceSpool, name: str, **fields) -> None:
    (spool.directory / f"{name}.json").write_text(json.dumps(record(**fields)))


def launched(spool: SourceSpool, name: str, run: str, start: int, code: int = 0):
    record = launch.launch_record(run, "/x/fib.py", start, start + 500, code)
    (spool.directory / f"{name}.json").write_text(json.dumps(record))


def query(start: int, end: int = 0) -> Span:
    return Span("query", "t" * 32, f"{start:016x}", None, start, end)


def of(spans: list[Span], operation: str) -> list[Span]:
    return [s for s in spans if s.operation == operation]


def test_both_sides_name_the_same_variable():
    assert SPOOL_ENV == source_side.SPOOL_ENV == launch.SPOOL_ENV
    assert source_side.RUN_ENV == launch.RUN_ENV


def test_a_record_becomes_a_span():
    span = source_span(record(source="a"), "t" * 32, "p" * 16)
    assert span.name == "fib.py:a" and span.operation == "source"
    assert span.location == "remote" and span.parent_span_id == "p" * 16
    assert (span.start_ns, span.end_ns, span.status) == (100, 150, Status.OK)
    assert span.attributes[SOURCE_SCRIPT] == "/x/fib.py"
    assert span.attributes[SOURCE_NAME] == "a"
    assert span.attributes[SOURCE_PID] == 7 and span.attributes[ROWS_OUT] == 3


def test_a_failed_or_malformed_record_is_still_a_span():
    failed = source_span(record(error="ValueError: x", rows=None), "t" * 32, None)
    assert failed.status == Status.ERROR and failed.status_message == "ValueError: x"
    assert ROWS_OUT not in failed.attributes
    bare = source_span({"end_ns": "soon", "rows": True}, "t" * 32, None)
    assert bare.name == "source" and bare.duration_ns == 0
    assert ROWS_OUT not in bare.attributes


def test_the_spool_owns_the_variable_while_open(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv(SPOOL_ENV, "/outer")
    spool = SourceSpool()
    assert os.environ[SPOOL_ENV] == str(spool.directory)
    spool.close()
    assert os.environ[SPOOL_ENV] == "/outer" and not spool.directory.exists()
    monkeypatch.delenv(SPOOL_ENV)
    spool = SourceSpool()
    spool.close()
    assert SPOOL_ENV not in os.environ


def test_records_are_read_once_and_bad_ones_skipped():
    spool = SourceSpool()
    try:
        report(spool, "b", start=200)
        report(spool, "a", start=100)
        (spool.directory / "c.json").write_text("{not json")
        (spool.directory / "d.json").write_text("[1]")
        (spool.directory / "e.part").write_text("{}")
        assert [r["start_ns"] for r in spool.records()] == [100, 200]
        assert spool.records() == []
    finally:
        spool.close()


def test_a_run_belongs_to_the_query_that_names_its_script():
    spool = SourceSpool()
    try:
        other, done, running = query(10), query(20, 90), query(95)
        spool.watch(other, "select * from uv_run('/x/other.py')")
        spool.watch(done, "select * from uv_run('/x/fib.py')")
        assert spool.query_of(record(start=100)) is done
        spool.watch(running, "select * from uv_run('/x/fib.py')")
        assert spool.query_of(record(start=100)) is running
        assert spool.query_of(record(start=50)) is done
        assert spool.query_of(record(script="/x/none.py")) is None
        assert spool.query_of({}) is None
    finally:
        spool.close()


def test_reported_runs_are_exported_under_their_query():
    exporter = InMemoryExporter()
    with tracing(exporter) as tracer:
        assert tracer.sources is not None
        with tracer.span("query", Operation.QUERY) as opened:
            tracer.watch_query(opened, "select * from uv_run('/x/fib.py')")
        report(tracer.sources, "a", start=opened.start_ns)
        report(tracer.sources, "b", script="/x/unknown.py")
        tracer.flush()
        named, unknown = sorted(of(exporter.spans, "source"), key=lambda s: s.name)
        assert named.parent_span_id == opened.span_id
        assert tracer.root is not None
        assert unknown.parent_span_id == tracer.root.span_id
        assert named.trace_id == tracer.trace_id
    assert SPOOL_ENV not in os.environ or os.environ[SPOOL_ENV] != str(
        tracer.sources.directory
    )


def refuse_spool(errors: ErrorDetail) -> None:
    raise OSError("no temp dir")


def test_a_tracer_without_a_spool_ignores_sources(monkeypatch: pytest.MonkeyPatch):
    exporter = InMemoryExporter()
    tracer = Tracer(exporter)
    tracer.watch_query(query(1), "select 1")
    tracer.flush()
    tracer.shutdown()
    assert exporter.spans == []

    monkeypatch.setattr("trilogy.telemetry.tracer.SourceSpool", refuse_spool)
    assert open_spool() is None


def test_a_script_datasource_reports_into_the_trace():
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=SCRIPTS),
        conf=DuckDBConfig(enable_python_datasources=True),
    )
    exporter = InMemoryExporter()
    with tracing(exporter):
        assert len(executor.execute_text(MODEL)[-1].fetchall()) == 4
    (source,) = of(exporter.spans, "source")
    (ran,) = of(exporter.spans, "query")
    assert source.name == "pushdown_source.py"
    assert source.parent_span_id == ran.span_id
    assert source.attributes[ROWS_OUT] == 9 and source.status == Status.OK
    by_kind = {s.span.operation: s for s in summarize(exporter.spans)}
    assert by_kind["source"].rows_out == 9
    assert by_kind["source"].remote_ns == source.duration_ns
    assert by_kind["statement"].remote_ns == ran.duration_ns
    assert source.attributes[SOURCE_STARTUP_NS] > 0
    assert source.attributes[SOURCE_EXIT_CODE] == 0


def test_a_launch_and_the_scripts_own_record_are_one_run():
    spool = SourceSpool()
    try:
        report(spool, "own", start=300, run="r1", rows=5)
        assert spool.records() == []
        launched(spool, "launch", "r1", start=100)
        (merged,) = spool.records()
        span = source_span(merged, "t" * 32, None)
        assert (span.start_ns, span.end_ns, span.status) == (100, 600, Status.OK)
        assert span.attributes[SOURCE_STARTUP_NS] == 200
        assert span.attributes[ROWS_OUT] == 5 and span.attributes[SOURCE_PID] == 7
        assert span.attributes[SOURCE_EXIT_CODE] == 0
    finally:
        spool.close()


def test_a_launch_alone_is_a_run_and_its_exit_code_its_error():
    spool = SourceSpool()
    try:
        launched(spool, "ok", "r1", start=100)
        launched(spool, "failed", "r2", start=200, code=3)
        ok, failed = (source_span(r, "t" * 32, None) for r in spool.records())
        assert ok.status == Status.OK and ROWS_OUT not in ok.attributes
        assert failed.status == Status.ERROR
        assert failed.status_message == "exit code 3"
    finally:
        spool.close()


def test_a_drained_spool_reports_a_run_whose_launch_never_landed():
    spool = SourceSpool()
    try:
        report(spool, "own", start=300, run="r1")
        assert spool.records() == []
        spool.drain()
        assert [r["start_ns"] for r in spool.records()] == [300]
    finally:
        spool.close()


def test_the_launcher_reports_only_while_a_consumer_listens(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.delenv(SPOOL_ENV, raising=False)
    assert launch.main(["s", "false"]) == 1
    assert launch.main([]) == 2
    monkeypatch.setenv(SPOOL_ENV, str(tmp_path))
    assert launch.main(["s", "sh", "-c", f'test -n "${launch.RUN_ENV}"']) == 0
    assert launch.main(["s", "/no/such/binary"]) == 127
    records = [json.loads(p.read_text()) for p in tmp_path.glob("*.json")]
    assert sorted(r["exit_code"] for r in records) == [0, 127]
    assert all(r["launcher"] and r["script"] == "s" for r in records)


def test_a_plain_script_reports_into_the_trace_from_launch():
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=SCRIPTS),
        conf=DuckDBConfig(enable_python_datasources=True),
    )
    exporter = InMemoryExporter()
    with tracing(exporter):
        executor.execute_text(
            "key fib_index int; property fib_index.fib_value int;"
            "datasource f(index:fib_index, fibonacci:fib_value) grain (fib_index)"
            " file `./fib.py`; select count(fib_index) as n;"
        )
    (source,) = of(exporter.spans, "source")
    (ran,) = of(exporter.spans, "query")
    assert source.name == "fib.py" and source.parent_span_id == ran.span_id
    assert source.status == Status.OK and source.attributes[SOURCE_EXIT_CODE] == 0


def test_the_windows_wrapper_reports_its_whole_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from trilogy.dialect import duckdb_uv

    monkeypatch.setenv(SPOOL_ENV, str(tmp_path))
    out, err = tmp_path / "o.arrow", tmp_path / "o.err"
    assert duckdb_uv.main([str(out), str(err), "true"]) == 0
    (written,) = tmp_path.glob("*.json")
    assert json.loads(written.read_text())["script"] == "true"
