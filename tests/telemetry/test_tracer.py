import threading

import pytest

from trilogy.telemetry import (
    InMemoryExporter,
    Location,
    Operation,
    Resource,
    Span,
    SpanExporter,
    Status,
    Tracer,
    current_span,
    get_tracer,
    span,
    statement_span,
    traced_fetch,
    tracing,
)
from trilogy.telemetry.model import ROWS_FETCHED, STATEMENT_TYPE
from trilogy.telemetry.tracer import (
    FLUSH_THRESHOLD,
    parse_traceparent,
    trace_id_for,
)


def by_name(exporter: InMemoryExporter) -> dict[str, Span]:
    return {s.name: s for s in exporter.spans}


def test_off_by_default():
    assert get_tracer() is None
    with span("x", Operation.PLAN) as opened:
        assert opened is None
    assert current_span() is None
    assert traced_fetch(lambda: [1, 2]) == [1, 2]


def test_spans_nest_under_the_run():
    exporter = InMemoryExporter()
    with (
        tracing(exporter, name="root", resource=Resource({"k": "v"})) as tracer,
        span("outer", Operation.STATEMENT),
        span("inner", Operation.QUERY, Location.REMOTE),
    ):
        pass
    spans = by_name(exporter)
    assert spans["root"].parent_span_id is None
    assert spans["outer"].parent_span_id == spans["root"].span_id
    assert spans["inner"].parent_span_id == spans["outer"].span_id
    assert {s.trace_id for s in exporter.spans} == {tracer.trace_id}
    assert spans["inner"].location == "remote"
    assert spans["inner"].status == Status.OK
    assert spans["inner"].end_ns >= spans["inner"].start_ns
    assert exporter.resource == Resource({"k": "v"})
    assert get_tracer() is None


def test_error_marks_the_span_and_propagates():
    exporter = InMemoryExporter()
    with pytest.raises(ValueError), tracing(exporter), span("boom", Operation.QUERY):
        raise ValueError("bad")
    failed = by_name(exporter)["boom"]
    assert failed.status == Status.ERROR
    assert failed.status_message == "ValueError: bad"
    assert by_name(exporter)["run"].status == Status.ERROR


def test_worker_thread_spans_parent_to_the_run():
    exporter = InMemoryExporter()

    def work() -> None:
        with span("file", Operation.FILE):
            pass

    with tracing(exporter):
        worker = threading.Thread(target=work)
        worker.start()
        worker.join()
    spans = by_name(exporter)
    assert spans["file"].parent_span_id == spans["run"].span_id


def test_statement_span_joins_an_enclosing_statement():
    exporter = InMemoryExporter()
    with (
        tracing(exporter),
        statement_span("ProcessedQuery") as outer,
        statement_span("SelectStatement") as inner,
    ):
        assert inner is outer
    statements = [s for s in exporter.spans if s.operation == "statement"]
    assert len(statements) == 1
    assert statements[0].attributes[STATEMENT_TYPE] == "ProcessedQuery"


def test_traced_fetch_counts_rows():
    exporter = InMemoryExporter()
    with tracing(exporter):
        assert traced_fetch(lambda: [(1,), (2,), (3,)]) == [(1,), (2,), (3,)]
    fetch = by_name(exporter)["fetch"]
    assert fetch.attributes[ROWS_FETCHED] == 3
    assert fetch.location == "remote"


def test_deferred_span_is_exported_only_once_finished():
    exporter = InMemoryExporter()
    tracer = Tracer(exporter)
    with tracer.span("q", Operation.QUERY, Location.REMOTE, True) as deferred:
        pass
    tracer.flush()
    assert exporter.spans == []
    tracer.finish(deferred)
    tracer.flush()
    assert exporter.spans == [deferred]


def test_finalizers_run_before_the_last_flush():
    exporter = InMemoryExporter()
    tracer = Tracer(exporter)
    late = tracer.start("late", Operation.QUERY)
    tracer.before_shutdown(lambda: tracer.finish(late))
    tracer.shutdown()
    assert exporter.spans == [late]


def test_a_failing_finalizer_does_not_stop_shutdown():
    exporter = InMemoryExporter()
    tracer = Tracer(exporter)
    tracer.before_shutdown(lambda: 1 // 0)
    tracer.finish(tracer.start("kept", Operation.PLAN))
    tracer.shutdown()
    assert [s.name for s in exporter.spans] == ["kept"]


class FailingExporter(SpanExporter):
    def export(self, spans, resource) -> None:
        raise RuntimeError("down")

    def shutdown(self) -> None:
        raise RuntimeError("still down")


def test_exporter_failure_never_fails_the_run():
    with tracing(FailingExporter()), span("x", Operation.PLAN):
        pass


def test_buffer_flushes_at_the_threshold():
    exporter = InMemoryExporter()
    tracer = Tracer(exporter)
    for i in range(FLUSH_THRESHOLD):
        tracer.finish(tracer.start(str(i), Operation.PLAN))
    assert len(exporter.spans) == FLUSH_THRESHOLD


def test_trace_id_for():
    hex_id = "0af7651916cd43dd8448eb211c80319c"
    assert trace_id_for(hex_id) == hex_id
    assert trace_id_for(hex_id.upper()) == hex_id
    derived = trace_id_for("nightly-42")
    assert len(derived) == 32 and derived == trace_id_for("nightly-42")
    assert trace_id_for("0" * 32) != "0" * 32
    assert len(trace_id_for(None)) == 32


def test_parse_traceparent():
    trace, parent = "0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331"
    assert parse_traceparent(f"00-{trace}-{parent}-01") == (trace, parent)
    assert parse_traceparent(None) is None
    assert parse_traceparent("garbage") is None
    assert parse_traceparent(f"00-{'0' * 32}-{parent}-01") is None


def test_inherited_parent_is_the_run_spans_parent():
    exporter = InMemoryExporter()
    with tracing(exporter, trace_id="a" * 32, parent_span_id="b" * 16):
        pass
    root = by_name(exporter)["run"]
    assert (root.trace_id, root.parent_span_id) == ("a" * 32, "b" * 16)


def test_finished_statements_reach_the_exporter_during_the_run():
    exporter = InMemoryExporter()
    with tracing(exporter, flush_interval_ns=0):
        with statement_span("SelectStatement"), span("plan", Operation.PLAN):
            pass
        assert [s.name for s in exporter.spans] == ["plan", "SelectStatement"]
        with span("a.preql", Operation.FILE):
            with span("parse", Operation.PARSE):
                pass
            assert len(exporter.spans) == 2
        assert [s.name for s in exporter.spans[2:]] == ["parse", "a.preql"]
    assert exporter.spans[-1].name == "run"


def test_flushes_are_no_more_frequent_than_the_interval():
    exporter = InMemoryExporter()
    with tracing(exporter, flush_interval_ns=3_600 * 10**9):
        with statement_span("SelectStatement"):
            pass
        assert exporter.spans == []
    assert len(exporter.spans) == 2
