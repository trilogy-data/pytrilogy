"""Where finished spans go. ``SpanExporter`` is the seam: the tracer knows
nothing about wire formats, so a non-OTel backend is one more subclass."""

from __future__ import annotations

import json
import threading
import urllib.request
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from pathlib import Path

from trilogy.telemetry.model import Resource, Span
from trilogy.telemetry.otlp import encode_traces

TRACES_PATH = "/v1/traces"


class SpanExporter(ABC):
    """Receives batches of finished spans. ``export`` may raise: the tracer
    catches it, since a telemetry failure must never fail a run."""

    @abstractmethod
    def export(self, spans: Sequence[Span], resource: Resource) -> None: ...

    def shutdown(self) -> None:
        return


class InMemoryExporter(SpanExporter):
    def __init__(self) -> None:
        self.spans: list[Span] = []
        self.resource: Resource | None = None
        self._lock = threading.Lock()

    def export(self, spans: Sequence[Span], resource: Resource) -> None:
        with self._lock:
            self.spans.extend(spans)
            self.resource = resource


class OTLPFileExporter(SpanExporter):
    """OTLP/JSON, one ``ExportTraceServiceRequest`` per line: the OpenTelemetry
    file-exporter format, readable by a collector's ``otlpjsonfile`` receiver."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._lock = threading.Lock()
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def export(self, spans: Sequence[Span], resource: Resource) -> None:
        line = json.dumps(encode_traces(spans, resource), separators=(",", ":"))
        with self._lock, self.path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")


def traces_url(endpoint: str) -> str:
    """An OTLP base endpoint gets the traces path; a full one is kept."""
    trimmed = endpoint.rstrip("/")
    return trimmed if trimmed.endswith(TRACES_PATH) else trimmed + TRACES_PATH


class OTLPHttpExporter(SpanExporter):
    """OTLP/HTTP with the JSON encoding, over urllib."""

    def __init__(
        self,
        endpoint: str,
        headers: Mapping[str, str] | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.url = traces_url(endpoint)
        if not self.url.startswith(("http://", "https://")):
            raise ValueError(f"Telemetry endpoint must be http(s): {endpoint}")
        self.headers = {"Content-Type": "application/json", **(headers or {})}
        self.timeout = timeout

    def export(self, spans: Sequence[Span], resource: Resource) -> None:
        body = json.dumps(encode_traces(spans, resource)).encode("utf-8")
        request = urllib.request.Request(
            self.url, data=body, headers=self.headers, method="POST"
        )
        with urllib.request.urlopen(request, timeout=self.timeout):
            pass


class MultiExporter(SpanExporter):
    def __init__(self, exporters: Sequence[SpanExporter]) -> None:
        self.exporters = list(exporters)

    def export(self, spans: Sequence[Span], resource: Resource) -> None:
        errors: list[Exception] = []
        for exporter in self.exporters:
            try:
                exporter.export(spans, resource)
            except Exception as e:
                errors.append(e)
        if errors:
            raise errors[0]

    def shutdown(self) -> None:
        for exporter in self.exporters:
            exporter.shutdown()
