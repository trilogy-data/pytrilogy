"""Script datasources report their own runs: a source built on ``trilogy.io``
leaves one record per run in a spool directory named in the environment, and
each record becomes a span under the query that ran the script.

The environment is the only channel that reaches a script the engine itself
spawns, and it is process-wide, so the query is matched rather than known:
by the script's name in its SQL, then by when the script started.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
import tempfile
import threading
from collections import deque
from pathlib import Path
from typing import Any

from trilogy.telemetry.model import (
    LOCATION,
    OPERATION,
    ROWS_OUT,
    SOURCE_NAME,
    SOURCE_PID,
    SOURCE_SCRIPT,
    ErrorDetail,
    Location,
    Operation,
    Span,
    Status,
)

# The same name ``trilogy.io.telemetry`` reads; not imported from there, since
# ``trilogy.io`` costs a pyarrow import. tests/telemetry holds the two equal.
SPOOL_ENV = "TRILOGY_TELEMETRY_SPOOL"
ERRORS_ENV = "TRILOGY_TELEMETRY_ERRORS"
WATCHED_QUERIES = 64


def _int(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _error(record: dict[str, Any], errors: ErrorDetail) -> str | None:
    error = _text(record.get("error"))
    if error is None or errors == ErrorDetail.MESSAGE:
        return error
    # a script on an older trilogy.io sends no error_type
    return _text(record.get("error_type")) or error.partition(":")[0]


def source_span(
    record: dict[str, Any],
    trace_id: str,
    parent_id: str | None,
    errors: ErrorDetail = ErrorDetail.MESSAGE,
) -> Span:
    """The span of one run of a script, as the script reported it."""
    script, name = _text(record.get("script")) or "source", _text(record.get("source"))
    label = Path(script).name
    start = _int(record.get("start_ns")) or 0
    span = Span(
        name=f"{label}:{name}" if name else label,
        trace_id=trace_id,
        span_id=secrets.token_hex(8),
        parent_span_id=parent_id,
        start_ns=start,
        end_ns=max(_int(record.get("end_ns")) or start, start),
        attributes={
            OPERATION: Operation.SOURCE.value,
            LOCATION: Location.REMOTE.value,
            SOURCE_SCRIPT: script,
        },
    )
    span.set(SOURCE_NAME, name)
    span.set(SOURCE_PID, _int(record.get("pid")))
    span.set(ROWS_OUT, _int(record.get("rows")))
    error = _error(record, errors)
    span.status = Status.ERROR if error else Status.OK
    span.status_message = error
    return span


def _read(path: Path) -> dict[str, Any] | None:
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
        path.unlink()
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


class SourceSpool:
    """The directory scripts report into, for as long as a run is traced."""

    def __init__(self, errors: ErrorDetail = ErrorDetail.MESSAGE) -> None:
        self.directory = Path(tempfile.mkdtemp(prefix="trilogy-telemetry-"))
        self._previous = {
            name: os.environ.get(name) for name in (SPOOL_ENV, ERRORS_ENV)
        }
        os.environ[SPOOL_ENV] = str(self.directory)
        # tells the script itself not to write the message down
        os.environ[ERRORS_ENV] = errors.value
        self._queries: deque[tuple[Span, str]] = deque(maxlen=WATCHED_QUERIES)
        self._lock = threading.Lock()

    def watch(self, query: Span, sql: str) -> None:
        """Remember a query a script's run may turn out to belong to."""
        with self._lock:
            self._queries.append((query, sql))

    def records(self) -> list[dict[str, Any]]:
        """Every run reported since the last call, oldest first."""
        found = [_read(path) for path in sorted(self.directory.glob("*.json"))]
        return sorted(
            (r for r in found if r is not None),
            key=lambda r: _int(r.get("start_ns")) or 0,
        )

    def query_of(self, record: dict[str, Any]) -> Span | None:
        """The latest query that names the script, preferring one that was
        running when the script started."""
        label = Path(_text(record.get("script")) or "").name
        start = _int(record.get("start_ns")) or 0
        with self._lock:
            named = [q for q, sql in reversed(self._queries) if label and label in sql]
        running = [q for q in named if q.start_ns <= start and not 0 < q.end_ns < start]
        return next(iter(running or named), None)

    def close(self) -> None:
        for name, previous in self._previous.items():
            if previous is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = previous
        shutil.rmtree(self.directory, ignore_errors=True)
