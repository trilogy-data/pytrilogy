"""Operational telemetry: spans for what a run did, how long each step took,
where the time went (this process or the engine) and how many rows moved.

Off unless a tracer is active (``tracing(...)``, or the CLI's
``--telemetry-file`` / ``TRILOGY_TELEMETRY_ENDPOINT``). OTLP/JSON is the
shipped wire format; ``SpanExporter`` is the seam for any other. See
``docs/telemetry.md``.
"""

from trilogy.telemetry.exporters import (
    BackgroundExporter,
    InMemoryExporter,
    MultiExporter,
    OTLPFileExporter,
    OTLPHttpExporter,
    SpanExporter,
)
from trilogy.telemetry.model import (
    Detail,
    ErrorDetail,
    Location,
    Operation,
    OperatorStats,
    QueryProfile,
    Resource,
    Span,
    Status,
)
from trilogy.telemetry.summary import (
    query_operators,
    read_spans,
    render_markdown,
    summarize,
)
from trilogy.telemetry.tracer import (
    Tracer,
    current_span,
    get_tracer,
    set_tracer,
    span,
    statement_span,
    traced_fetch,
    tracing,
)

__all__ = [
    "BackgroundExporter",
    "Detail",
    "ErrorDetail",
    "InMemoryExporter",
    "Location",
    "MultiExporter",
    "OTLPFileExporter",
    "OTLPHttpExporter",
    "Operation",
    "OperatorStats",
    "QueryProfile",
    "Resource",
    "Span",
    "SpanExporter",
    "Status",
    "Tracer",
    "current_span",
    "get_tracer",
    "query_operators",
    "read_spans",
    "render_markdown",
    "set_tracer",
    "span",
    "statement_span",
    "summarize",
    "traced_fetch",
    "tracing",
]
