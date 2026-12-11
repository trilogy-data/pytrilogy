"""pytest plugin: record which optimizer phases change a plan, per test.

    PHASE_CENSUS=/tmp/phases.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p phase_census_plugin tests ...

Each line: test, phase (the `_PHASES` name), and how many of its passes
changed the plan. A phase no line names fired nowhere the run reached.
"""

from __future__ import annotations

import json
import os
from collections import Counter

import pytest

_current: list[str] = [""]
_fired: Counter[str] = Counter()


def pytest_configure(config) -> None:
    out = os.environ.get("PHASE_CENSUS")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    config._phase_census_path = f"{out}.{worker}.jsonl" if worker else out
    from trilogy.core import optimization

    original = optimization._run_phase

    def recorded(phase, name, state):
        changed = original(phase, name, state)
        if changed:
            _fired[phase.name] += 1
        return changed

    optimization._run_phase = recorded


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_call(item):
    _current[0] = item.nodeid
    _fired.clear()
    yield
    path = getattr(item.config, "_phase_census_path", None)
    if path and _fired:
        with open(path, "a") as fh:
            for phase, count in sorted(_fired.items()):
                fh.write(
                    json.dumps({"test": item.nodeid, "phase": phase, "n": count})
                    + "\n"
                )
