import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import ClassVar

import pytest

from trilogy.telemetry import (
    InMemoryExporter,
    Location,
    MultiExporter,
    Operation,
    OTLPFileExporter,
    OTLPHttpExporter,
    Resource,
    Span,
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
