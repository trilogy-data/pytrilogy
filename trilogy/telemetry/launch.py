"""Run a script datasource and report the run, from launch to exit.

The engine runs this in front of a script only while a run is traced (the
DuckDB ``uv_run`` macro prefixes it when ``TRILOGY_TELEMETRY_SPOOL`` is set),
so every script gets a span, whether or not it uses ``trilogy.io``, and the
span covers ``uv`` and interpreter start-up. A ``trilogy.io`` script's own
record carries the run id it is given here, and the two become one span.

Run by path, not as a module: stdlib only, and nothing of ``trilogy`` is
imported, so it adds an interpreter start and nothing more.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

SPOOL_ENV = "TRILOGY_TELEMETRY_SPOOL"
RUN_ENV = "TRILOGY_TELEMETRY_RUN"
RECORD_VERSION = 1


def write_record(directory: str, record: dict[str, Any]) -> None:
    """Written whole or not at all, as ``trilogy.io.telemetry`` writes."""
    try:
        target = Path(directory) / f"{os.urandom(16).hex()}.json"
        staged = target.with_suffix(".part")
        staged.write_text(json.dumps(record), encoding="utf-8")
        os.replace(staged, target)
    except OSError:
        return


def launch_record(
    run: str, script: str, start_ns: int, end_ns: int, exit_code: int
) -> dict[str, Any]:
    return {
        "version": RECORD_VERSION,
        "launcher": True,
        "run": run,
        "script": script,
        "start_ns": start_ns,
        "end_ns": end_ns,
        "exit_code": exit_code,
    }


def reported(script: str, run: Callable[[], int]) -> int:
    """Call ``run``, which launches ``script``, and record it if a consumer is
    listening. The run id goes in this process's environment, which the
    script inherits."""
    directory = os.environ.get(SPOOL_ENV)
    if not directory:
        return run()
    run_id = os.urandom(8).hex()
    os.environ[RUN_ENV] = run_id
    started = time.time_ns()
    code = 127
    try:
        code = run()
    finally:
        end = time.time_ns()
        write_record(directory, launch_record(run_id, script, started, end, code))
    return code


def _call(command: list[str]) -> int:
    try:
        return subprocess.run(command, check=False).returncode
    except OSError as e:
        sys.stderr.write(f"{command[0]}: {e}\n")
        return 127


def main(argv: list[str]) -> int:
    """``launch.py <script> <command...>``; output passes straight through."""
    if len(argv) < 2:
        sys.stderr.write("Usage: launch.py <script> <command> [args...]\n")
        return 2
    return reported(argv[0], lambda: _call(argv[1:]))


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
