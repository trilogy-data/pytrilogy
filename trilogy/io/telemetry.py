"""Tell the consumer's telemetry what a run of this source did.

A consumer that traces its run names a directory in ``TRILOGY_TELEMETRY_SPOOL``;
each data run leaves one JSON record there. The environment, not the command
line: a source that does not know the variable is unaffected by it. Stdlib
only, and it never fails a run.
"""

from __future__ import annotations

import json
import os
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SPOOL_ENV = "TRILOGY_TELEMETRY_SPOOL"
# "type" keeps an error's exception name only: its text can carry data
ERRORS_ENV = "TRILOGY_TELEMETRY_ERRORS"
# set by the launcher (trilogy.telemetry.launch) so its record and this one merge
RUN_ENV = "TRILOGY_TELEMETRY_RUN"
RECORD_VERSION = 1
MAX_ERROR_LENGTH = 2000


@dataclass
class RunReport:
    source: str | None = None
    rows: int | None = None


def run_record(
    report: RunReport, start_ns: int, end_ns: int, error: BaseException | None
) -> dict[str, Any]:
    name = type(error).__name__ if error else None
    failure = f"{name}: {error}"[:MAX_ERROR_LENGTH] if error else None
    if os.environ.get(ERRORS_ENV) == "type":
        failure = name
    return {
        "version": RECORD_VERSION,
        "script": sys.argv[0],
        "source": report.source,
        "pid": os.getpid(),
        "run": os.environ.get(RUN_ENV),
        "start_ns": start_ns,
        "end_ns": end_ns,
        "rows": report.rows,
        "error": failure,
        "error_type": name,
    }


def write_record(directory: str, record: dict[str, Any]) -> None:
    """Written whole or not at all: the consumer may read at any moment."""
    try:
        target = Path(directory) / f"{os.urandom(16).hex()}.json"
        staged = target.with_suffix(".part")
        staged.write_text(json.dumps(record), encoding="utf-8")
        os.replace(staged, target)
    except OSError:
        return


@contextmanager
def reporting(source: str | None = None) -> Iterator[RunReport]:
    """Record the block as one run, if a consumer is listening."""
    report = RunReport(source=source)
    directory = os.environ.get(SPOOL_ENV)
    if not directory:
        yield report
        return
    started = time.time_ns()
    error: BaseException | None = None
    try:
        yield report
    except BaseException as e:
        error = e
        raise
    finally:
        write_record(directory, run_record(report, started, time.time_ns(), error))
