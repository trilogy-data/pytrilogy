import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import ClassVar

import pytest

from trilogy.telemetry import (
    BackgroundExporter,
    InMemoryExporter,
    Location,
    MultiExporter,
    Operation,
    OTLPFileExporter,
    OTLPHttpExporter,
    Resource,
    Span,
    SpanExporter,
    Status,
    read_spans,
    span,
    tracing,
)
from trilogy.telemetry.exporters import traces_url
from trilogy.telemetry.otlp import (
    decode_resource,
    decode_traces,
    encode_span,
    encode_traces,
    encode_value,
)

RESOURCE = Resource({"service.name": "trilogy", "process.pid": 7})


def sample_spans() -> list[Span]:
    exporter = InMemoryExporter()
    with tracing(exporter):
        with span("q", Operation.QUERY, Location.REMOTE, rows=3, ratio=0.5):
            pass
        try:
            with span("bad", Operation.PLAN, ok=False, tags=["a", "b"]):
                raise ValueError("nope")
        except ValueError:
            pass
    return exporter.spans


def test_values_follow_the_protobuf_json_mapping():
    assert encode_value(True) == {"boolValue": True}
    assert encode_value(2**40) == {"intValue": str(2**40)}
    assert encode_value(1.5) == {"doubleValue": 1.5}
    assert encode_value("s") == {"stringValue": "s"}
    assert encode_value(["a"]) == {"arrayValue": {"values": [{"stringValue": "a"}]}}


def test_span_encoding():
    spans = {s.name: s for s in sample_spans()}
    remote = encode_span(spans["q"])
    assert remote["kind"] == 3
    assert remote["startTimeUnixNano"] == str(spans["q"].start_ns)
    assert remote["parentSpanId"] == spans["run"].span_id
    assert remote["status"] == {"code": 1}
    failed = encode_span(spans["bad"])
    assert failed["kind"] == 1
    assert failed["status"] == {"code": 2, "message": "ValueError: nope"}
    assert "parentSpanId" not in encode_span(spans["run"])


def test_round_trip():
    spans = sample_spans()
    payload = json.loads(json.dumps(encode_traces(spans, RESOURCE)))
    assert decode_traces(payload) == spans
    assert decode_resource(payload) == RESOURCE
    scope = payload["resourceSpans"][0]["scopeSpans"][0]["scope"]
    assert scope == {"name": "trilogy"}
    assert decode_resource({}) == Resource({})


def test_file_exporter_appends_one_request_per_line(tmp_path: Path):
    path = tmp_path / "nested" / "trace.jsonl"
    exporter = OTLPFileExporter(path)
    spans = sample_spans()
    exporter.export(spans[:1], RESOURCE)
    exporter.export(spans[1:], RESOURCE)
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert all("resourceSpans" in json.loads(line) for line in lines)
    assert read_spans(path) == spans


class Collector(BaseHTTPRequestHandler):
    received: ClassVar[list[tuple[str, dict[str, str], dict]]] = []

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.received.append((self.path, dict(self.headers), json.loads(body)))
        self.send_response(200)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        return


@pytest.fixture
def collector():
    Collector.received = []
    server = HTTPServer(("127.0.0.1", 0), Collector)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


def test_http_exporter_posts_otlp_json(collector: str):
    spans = sample_spans()
    exporter = OTLPHttpExporter(collector, {"Authorization": "Bearer t"})
    exporter.export(spans, RESOURCE)
    path, headers, payload = Collector.received[0]
    assert path == "/v1/traces"
    assert headers["Content-Type"] == "application/json"
    assert headers["Authorization"] == "Bearer t"
    assert decode_traces(payload) == spans


def test_traces_url():
    assert traces_url("http://h:4318") == "http://h:4318/v1/traces"
    assert traces_url("http://h:4318/") == "http://h:4318/v1/traces"
    assert traces_url("http://h/custom/v1/traces") == "http://h/custom/v1/traces"
    with pytest.raises(ValueError):
        OTLPHttpExporter("file:///etc/passwd")


def test_multi_exporter_reaches_every_exporter_despite_a_failure(tmp_path: Path):
    memory = InMemoryExporter()
    unreachable = OTLPHttpExporter("http://127.0.0.1:1", timeout=0.2)
    multi = MultiExporter([unreachable, memory])
    spans = sample_spans()
    with pytest.raises(OSError):
        multi.export(spans, RESOURCE)
    assert memory.spans == spans
    multi.shutdown()
    assert all(s.status in (Status.OK, Status.ERROR) for s in memory.spans)


class GatedExporter(SpanExporter):
    """Holds every export until released, and fails those named ``bad``."""

    def __init__(self) -> None:
        self.release = threading.Event()
        self.started = threading.Event()
        self.names: list[str] = []
        self.closed = False

    def export(self, spans, resource) -> None:
        self.started.set()
        self.release.wait(5)
        if spans[0].name == "bad":
            raise RuntimeError("collector down")
        self.names.extend(s.name for s in spans)

    def shutdown(self) -> None:
        self.closed = True


def named(name: str) -> Span:
    return Span(name, "a" * 32, "b" * 16, None, 1, 2)


def test_background_exporter_does_not_block_and_drains_on_shutdown():
    inner = GatedExporter()
    background = BackgroundExporter(inner)
    for name in ("first", "bad", "last"):
        background.export([named(name)], Resource({}))
    assert inner.names == []
    inner.release.set()
    background.shutdown()
    assert inner.names == ["first", "last"] and inner.closed


def test_background_exporter_drops_what_it_cannot_queue():
    inner = GatedExporter()
    background = BackgroundExporter(inner, drain_seconds=0.05, capacity=1)
    background.export([named("held")], Resource({}))
    assert inner.started.wait(5)
    for name in ("queued", "dropped"):
        background.export([named(name)], Resource({}))
    background.shutdown()
    assert not inner.closed
    inner.release.set()
    background.shutdown()
    assert inner.closed and inner.names == ["held", "queued"]


def test_background_exporter_leaves_a_stuck_export_behind():
    inner = GatedExporter()
    background = BackgroundExporter(inner, drain_seconds=0.05)
    background.export([named("held")], Resource({}))
    assert inner.started.wait(5)
    background.shutdown()
    assert not inner.closed
    inner.release.set()
    background._thread.join(5)
    assert inner.names == ["held"]
