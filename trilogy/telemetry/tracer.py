"""The tracer: opens spans, tracks the current one, hands finished spans to
an exporter. Off by default; every instrumentation point is a no-op then."""

from __future__ import annotations

import hashlib
import re
import secrets
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from trilogy.constants import logger
from trilogy.telemetry.exporters import SpanExporter
from trilogy.telemetry.model import (
    LOCATION,
    OPERATION,
    OPERATOR_CPU_NS,
    OPERATOR_TYPE,
    ROWS_FETCHED,
    ROWS_IN,
    ROWS_OUT,
    STATEMENT_TYPE,
    AttributeValue,
    Detail,
    Location,
    Operation,
    OperatorStats,
    Resource,
    Span,
    Status,
)

FLUSH_THRESHOLD = 512
MAX_STATUS_MESSAGE = 2000

_TRACE_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_TRACEPARENT_RE = re.compile(r"^[0-9a-f]{2}-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$")

_CURRENT: ContextVar[Span | None] = ContextVar("trilogy_current_span", default=None)


def trace_id_for(run_id: str | None) -> str:
    """A run id that is already 32 hex chars is the trace id, so the two
    correlate by eye; any other is hashed down to one."""
    if not run_id:
        return secrets.token_hex(16)
    lowered = run_id.lower()
    if _TRACE_ID_RE.match(lowered) and int(lowered, 16):
        return lowered
    return hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:32]


def parse_traceparent(value: str | None) -> tuple[str, str] | None:
    """(trace id, parent span id) of a W3C ``traceparent``, if it is one."""
    match = _TRACEPARENT_RE.match((value or "").strip().lower())
    if not match or not int(match.group(1), 16) or not int(match.group(2), 16):
        return None
    return match.group(1), match.group(2)


class Tracer:
    def __init__(
        self,
        exporter: SpanExporter,
        resource: Resource | None = None,
        trace_id: str | None = None,
        parent_span_id: str | None = None,
        detail: Detail = Detail.SPANS,
    ) -> None:
        self.exporter = exporter
        self.resource = resource or Resource({})
        self.trace_id = trace_id or secrets.token_hex(16)
        self.parent_span_id = parent_span_id
        self.detail = detail
        # Parent for spans opened where no span is current: worker threads
        # do not inherit the context of the thread that opened the run span.
        self.root: Span | None = None
        self._finished: list[Span] = []
        self._finalizers: set[Callable[[], None]] = set()
        self._lock = threading.Lock()

    def _parent_id(self, parent: Span | None) -> str | None:
        parent = parent or _CURRENT.get() or self.root
        return parent.span_id if parent else self.parent_span_id

    def start(
        self,
        name: str,
        operation: Operation,
        location: Location = Location.LOCAL,
        parent: Span | None = None,
    ) -> Span:
        return Span(
            name=name,
            trace_id=self.trace_id,
            span_id=secrets.token_hex(8),
            parent_span_id=self._parent_id(parent),
            start_ns=time.time_ns(),
            attributes={OPERATION: operation.value, LOCATION: location.value},
        )

    def finish(self, span: Span) -> None:
        with self._lock:
            self._finished.append(span)
            ready = len(self._finished) >= FLUSH_THRESHOLD
        if ready:
            self.flush()

    @contextmanager
    def span(
        self,
        name: str,
        operation: Operation,
        location: Location = Location.LOCAL,
        defer_finish: bool = False,
        **attributes: AttributeValue | None,
    ) -> Iterator[Span]:
        """``defer_finish`` leaves a span that ended cleanly with the caller,
        who still has attributes to add and must hand it to ``finish``."""
        span = self.start(name, operation, location)
        for key, value in attributes.items():
            span.set(key, value)
        token = _CURRENT.set(span)
        started = time.perf_counter_ns()
        try:
            yield span
        except BaseException as e:
            span.status = Status.ERROR
            span.status_message = f"{type(e).__name__}: {e}"[:MAX_STATUS_MESSAGE]
            raise
        else:
            span.status = Status.OK
        finally:
            _CURRENT.reset(token)
            span.end_ns = span.start_ns + time.perf_counter_ns() - started
            if not defer_finish or span.status == Status.ERROR:
                self.finish(span)

    def record_operators(self, parent: Span, operators: list[OperatorStats]) -> None:
        """Hang an engine's operator tree under the query span that ran it."""
        for stats in operators:
            span = self.start(stats.name, Operation.OPERATOR, Location.REMOTE, parent)
            span.start_ns, span.end_ns = parent.start_ns, parent.end_ns
            span.status = Status.OK
            span.attributes.update(stats.attributes)
            span.set(OPERATOR_TYPE, stats.operator_type)
            span.set(ROWS_IN, stats.rows_in)
            span.set(ROWS_OUT, stats.rows_out)
            span.set(OPERATOR_CPU_NS, stats.cpu_ns)
            self.finish(span)
            self.record_operators(span, stats.children)

    def before_shutdown(self, finalizer: Callable[[], None]) -> None:
        """Register work that still has spans to finish when the run ends."""
        with self._lock:
            self._finalizers.add(finalizer)

    def _finalize(self) -> None:
        with self._lock:
            finalizers, self._finalizers = self._finalizers, set()
        for finalizer in finalizers:
            try:
                finalizer()
            except Exception as e:
                logger.debug("telemetry finalizer failed: %s", e)

    def flush(self) -> None:
        with self._lock:
            batch, self._finished = self._finished, []
        if not batch:
            return
        try:
            self.exporter.export(batch, self.resource)
        except Exception as e:
            logger.debug("telemetry export failed: %s", e)

    def shutdown(self) -> None:
        self._finalize()
        self.flush()
        try:
            self.exporter.shutdown()
        except Exception as e:
            logger.debug("telemetry exporter shutdown failed: %s", e)


# A plain global, as the report sink is: parallel execution opens spans from
# worker threads, which a ContextVar set in the CLI entrypoint would not reach.
_ACTIVE: Tracer | None = None


def set_tracer(tracer: Tracer | None) -> None:
    global _ACTIVE
    _ACTIVE = tracer


def get_tracer() -> Tracer | None:
    return _ACTIVE


def current_span() -> Span | None:
    return _CURRENT.get() if _ACTIVE is not None else None


@contextmanager
def span(
    name: str,
    operation: Operation,
    location: Location = Location.LOCAL,
    **attributes: AttributeValue | None,
) -> Iterator[Span | None]:
    """A span on the active tracer; yields None when telemetry is off."""
    tracer = _ACTIVE
    if tracer is None:
        yield None
        return
    with tracer.span(name, operation, location, False, **attributes) as opened:
        yield opened


@contextmanager
def statement_span(statement_type: str) -> Iterator[Span | None]:
    """The span of one statement. A statement reached through another one's
    execution (an author statement generating its processed form, a driver
    that already opened the span) joins the enclosing span instead."""
    enclosing = current_span()
    if enclosing is not None and enclosing.operation == Operation.STATEMENT.value:
        yield enclosing
        return
    with span(statement_type, Operation.STATEMENT) as opened:
        if opened is not None:
            opened.set(STATEMENT_TYPE, statement_type)
        yield opened


def traced_fetch(fetch: Callable[[], Sequence[Any]]) -> Sequence[Any]:
    """Read rows off a result, timed as the engine's and counted."""
    with span("fetch", Operation.FETCH, Location.REMOTE) as opened:
        rows = fetch()
        if opened is not None:
            opened.set(ROWS_FETCHED, len(rows))
    return rows


@contextmanager
def tracing(
    exporter: SpanExporter,
    name: str = "run",
    resource: Resource | None = None,
    trace_id: str | None = None,
    parent_span_id: str | None = None,
    detail: Detail = Detail.SPANS,
) -> Iterator[Tracer]:
    """Trace everything executed inside the block under one root span."""
    tracer = Tracer(exporter, resource, trace_id, parent_span_id, detail)
    previous = get_tracer()
    set_tracer(tracer)
    try:
        with tracer.span(name, Operation.RUN) as root:
            tracer.root = root
            yield tracer
    finally:
        set_tracer(previous)
        tracer.shutdown()
