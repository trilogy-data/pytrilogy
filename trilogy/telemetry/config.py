"""Turning telemetry on for a CLI invocation, from flags and environment."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from trilogy.constants import logger
from trilogy.telemetry.exporters import (
    BackgroundExporter,
    MultiExporter,
    OTLPFileExporter,
    OTLPHttpExporter,
    SpanExporter,
)
from trilogy.telemetry.model import (
    RUN_ID,
    AttributeValue,
    Detail,
    ErrorDetail,
    Resource,
)
from trilogy.telemetry.tracer import Tracer, parse_traceparent, trace_id_for, tracing

ENV_TELEMETRY_FILE = "TRILOGY_TELEMETRY_FILE"
ENV_TELEMETRY_ENDPOINT = "TRILOGY_TELEMETRY_ENDPOINT"
ENV_TELEMETRY_HEADERS = "TRILOGY_TELEMETRY_HEADERS"
ENV_TELEMETRY_DETAIL = "TRILOGY_TELEMETRY_DETAIL"
ENV_TELEMETRY_ERRORS = "TRILOGY_TELEMETRY_ERRORS"
ENV_TRACEPARENT = "TRACEPARENT"

SERVICE_NAME = "trilogy"


def _env(name: str) -> str | None:
    return os.environ.get(name, "").strip() or None


def parse_headers(value: str | None) -> dict[str, str]:
    """``key=value,key=value``, the OTEL_EXPORTER_OTLP_HEADERS spelling."""
    headers: dict[str, str] = {}
    for pair in (value or "").split(","):
        key, sep, val = pair.partition("=")
        if sep and key.strip():
            headers[key.strip()] = val.strip()
    return headers


def resolve_detail(detail: str | None) -> Detail:
    value = detail or _env(ENV_TELEMETRY_DETAIL)
    return Detail(value.lower()) if value else Detail.SPANS


def resolve_errors(errors: str | None) -> ErrorDetail:
    value = errors or _env(ENV_TELEMETRY_ERRORS)
    return ErrorDetail(value.lower()) if value else ErrorDetail.MESSAGE


def resolve_exporter(
    telemetry_file: str | None, telemetry_endpoint: str | None = None
) -> SpanExporter | None:
    """Flag > environment, per destination; None when neither names one."""
    exporters: list[SpanExporter] = []
    path = telemetry_file or _env(ENV_TELEMETRY_FILE)
    if path:
        exporters.append(OTLPFileExporter(Path(path)))
    endpoint = telemetry_endpoint or _env(ENV_TELEMETRY_ENDPOINT)
    if endpoint:
        headers = parse_headers(_env(ENV_TELEMETRY_HEADERS))
        exporters.append(BackgroundExporter(OTLPHttpExporter(endpoint, headers)))
    if not exporters:
        return None
    return exporters[0] if len(exporters) == 1 else MultiExporter(exporters)


def run_resource(run_id: str, command: str) -> Resource:
    from trilogy import __version__

    attributes: dict[str, AttributeValue] = {
        "service.name": SERVICE_NAME,
        "service.version": __version__,
        "host.name": platform.node(),
        "process.pid": os.getpid(),
        RUN_ID: run_id,
        "trilogy.command": command,
    }
    return Resource(attributes)


@contextmanager
def telemetry_run(
    command: str,
    telemetry_file: str | None,
    run_id: str | None,
    telemetry_endpoint: str | None = None,
    detail: str | None = None,
    errors: str | None = None,
) -> Iterator[Tracer | None]:
    """Trace a CLI command when a destination is configured. The run id is
    the report's (``--run-id`` / ``TRILOGY_RUN_ID``), so the two correlate; a
    ``TRACEPARENT`` in the environment makes the run a child of that span."""
    from trilogy.execution.report import resolve_run_id

    try:
        exporter = resolve_exporter(telemetry_file, telemetry_endpoint)
        level = resolve_detail(detail)
        error_detail = resolve_errors(errors)
    except (OSError, ValueError) as e:
        logger.warning(f"telemetry disabled: {e}")
        exporter = None
    if exporter is None:
        yield None
        return
    resolved = resolve_run_id(run_id)
    inherited = parse_traceparent(_env(ENV_TRACEPARENT))
    with tracing(
        exporter,
        name=f"trilogy {command}",
        resource=run_resource(resolved, command),
        trace_id=inherited[0] if inherited else trace_id_for(resolved),
        parent_span_id=inherited[1] if inherited else None,
        detail=level,
        errors=error_detail,
    ) as tracer:
        yield tracer
