"""Answers many calls to one python datasource from one process.

Run by path inside the *script's* environment, so only ``trilogy.io`` (which the
script itself imports) and the stdlib are available here. Loads the script once,
then serves ``{"argv": [...], "output": path}`` lines from stdin, one at a time,
with ``{"code": n, "stderr": text}`` lines on stdout.
"""

import sys

# This file's own directory holds a duckdb.py that would shadow the real one.
if __name__ == "__main__":
    sys.path.pop(0)

import contextlib
import io
import json
import os
import runpy
from collections.abc import Callable
from typing import Any

READY = "ready"


def load_program(script: str) -> tuple[Any, dict[str, Any], Callable[..., int]] | None:
    """What the script passes to ``trilogy.io.run``, without running it."""
    import trilogy.io
    import trilogy.io.runner

    captured: list[tuple[Any, dict[str, Any]]] = []
    real = trilogy.io.runner.run

    def capture(fn: Any, **kwargs: Any) -> int:
        captured.append((fn, kwargs))
        return 0

    trilogy.io.run = trilogy.io.runner.run = capture
    sys.argv = [script]
    sys.path.insert(0, os.path.dirname(script))
    try:
        runpy.run_path(script, run_name="__main__")
    except SystemExit:
        pass
    finally:
        trilogy.io.run = trilogy.io.runner.run = real
    if len(captured) != 1:
        return None
    return (*captured[0], real)


def main() -> None:
    replies = os.fdopen(os.dup(1), "w", buffering=1, encoding="utf-8")
    # Anything the script prints must not land in the reply stream.
    os.dup2(2, 1)
    program = load_program(sys.argv[1])
    replies.write(json.dumps({READY: program is not None}) + "\n")
    if program is None:
        return
    fn, kwargs, run = program
    for line in sys.stdin:
        call = json.loads(line)
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            argv = [*call["argv"], "--output", call["output"]]
            code = run(fn, **{**kwargs, "argv": argv})
        replies.write(json.dumps({"code": code, "stderr": stderr.getvalue()}) + "\n")


if __name__ == "__main__":
    main()
