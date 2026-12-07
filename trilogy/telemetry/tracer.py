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
    ROWS_FETCHED,
    STATEMENT_TYPE,
    STATEMENT_WAIT_NS,
    AttributeValue,
    Detail,
    Location,
    Operation,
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
        # id(statement) -> (statement, its span); the statement is held so
        # its id cannot be reused while it is parked
        self._parked: dict[int, tuple[object, Span]] = {}
        self._lock = threading.Lock()
        # One clock for every timestamp: the wall clock can be far coarser
        # than the monotonic one (Windows), which would let a child span end
        # after its parent.
        self._epoch_ns = time.time_ns() - time.perf_counter_ns()

    def now_ns(self) -> int:
        return self._epoch_ns + time.perf_counter_ns()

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
            start_ns=self.now_ns(),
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
        with self.run(span, defer_finish):
            yield span

    @contextmanager
    def run(self, span: Span, defer_finish: bool = False) -> Iterator[Span]:
        """Make a started span current for the block, then end it."""
        token = _CURRENT.set(span)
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
            span.end_ns = self.now_ns()
            if not defer_finish or span.status == Status.ERROR:
                self.finish(span)

    def park(self, statement: object, span: Span) -> None:
        """Hold a planned statement's span open until the statement runs."""
        with self._lock:
            self._parked[id(statement)] = (statement, span)

    def resume(self, statement: object) -> Span | None:
        """The span a statement was planned under, with the time it sat
        between being planned and being run recorded as its wait."""
        with self._lock:
            parked = self._parked.pop(id(statement), None)
        if parked is None or parked[0] is not statement:
            return None
        span = parked[1]
        span.set(STATEMENT_WAIT_NS, self.now_ns() - span.end_ns)
        return span

    def _finish_parked(self) -> None:
        """Statements planned and never run: their span is their planning."""
        with self._lock:
            parked, self._parked = self._parked, {}
        for _, span in parked.values():
            self.finish(span)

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
        self._finish_parked()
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
def statement_span(
    statement_type: str, statement: object | None = None
) -> Iterator[Span | None]:
    """The span of one statement, from its planning to its last row.

    A statement reached through another one's execution (an author statement
    generating its processed form, a driver that already opened the span)
    joins the enclosing span. One that was planned earlier resumes the span
    its planning opened (see ``planning_span``)."""
    tracer = _ACTIVE
    enclosing = current_span()
    if tracer is None:
        yield None
    elif enclosing is not None and enclosing.operation == Operation.STATEMENT.value:
        yield enclosing
    else:
        planned = tracer.resume(statement) if statement is not None else None
        opened = planned or tracer.start(statement_type, Operation.STATEMENT)
        opened.name = statement_type
        opened.set(STATEMENT_TYPE, statement_type)
        with tracer.run(opened):
            yield opened


@contextmanager
def planning_span() -> Iterator[Callable[[Sequence[object]], None]]:
    """Plan one author statement under the span of the statement it becomes.

    The block plans; it calls the yielded function with what planning
    produced. The first product keeps the statement's span, parked until
    ``statement_span`` runs it, so plan and execution are one span even when
    a caller plans every statement before running any."""
    tracer = _ACTIVE
    enclosing = current_span()
    produced: list[object] = []
    nested = enclosing is not None and enclosing.operation == Operation.STATEMENT.value
    if tracer is None or nested:
        with span("plan", Operation.PLAN):
            yield produced.extend
        return
    statement = tracer.start("statement", Operation.STATEMENT)
    with tracer.run(statement, defer_finish=True), tracer.span("plan", Operation.PLAN):
        yield produced.extend
    if produced:
        tracer.park(produced[0], statement)
    else:
        tracer.finish(statement)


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
