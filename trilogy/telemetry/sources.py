"""Script datasources report their runs: the launcher in front of every
script (``trilogy.telemetry.launch``) and, when the script is built on
``trilogy.io``, the script itself each leave a record in a spool directory
named in the environment. The two records of one run share a run id and merge;
each run becomes a span under the query that ran the script.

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
    SOURCE_EXIT_CODE,
    SOURCE_NAME,
    SOURCE_PID,
    SOURCE_SCRIPT,
    SOURCE_STARTUP_NS,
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
    span.set(SOURCE_STARTUP_NS, _int(record.get("startup_ns")))
    span.set(SOURCE_EXIT_CODE, _int(record.get("exit_code")))
    error = _error(record, errors)
    span.status = Status.ERROR if error else Status.OK
    span.status_message = error
    return span


def _launched(launch: dict[str, Any], own: dict[str, Any] | None) -> dict[str, Any]:
    """One run: launch to exit from the launcher, the rest from the script."""
    code = _int(launch.get("exit_code"))
    merged = {**(own or {}), **launch}
    if own is None:
        merged["error"] = f"exit code {code}" if code else None
        return merged
    own_start, start = _int(own.get("start_ns")), _int(launch.get("start_ns"))
    if own_start is not None and start is not None:
        merged["startup_ns"] = max(own_start - start, 0)
    merged["error"] = own.get("error") or (f"exit code {code}" if code else None)
    return merged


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
        # a script's own records, waiting on the launcher's record of their run
        self._waiting: dict[str, dict[str, Any]] = {}
        self._draining = False

    def watch(self, query: Span, sql: str) -> None:
        """Remember a query a script's run may turn out to belong to."""
        with self._lock:
            self._queries.append((query, sql))

    def records(self) -> list[dict[str, Any]]:
        """Every run reported since the last call, oldest first. A script's
        own record waits for its launcher's, which lands when the script exits,
        so a run that is still going is reported once, whole."""
        found = [_read(path) for path in sorted(self.directory.glob("*.json"))]
        launches: list[dict[str, Any]] = []
        runs: list[dict[str, Any]] = []
        for record in (r for r in found if r is not None):
            run = _text(record.get("run"))
            if record.get("launcher") is True:
                launches.append(record)
            elif run is None:
                runs.append(record)
            else:
                self._waiting[run] = record
        for launch in launches:
            own = self._waiting.pop(_text(launch.get("run")) or "", None)
            runs.append(_launched(launch, own))
        if self._draining:
            runs.extend(self._waiting.values())
            self._waiting.clear()
        return sorted(runs, key=lambda r: _int(r.get("start_ns")) or 0)

    def drain(self) -> None:
        """From now on, report a script's own record without its launcher's."""
        self._draining = True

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
