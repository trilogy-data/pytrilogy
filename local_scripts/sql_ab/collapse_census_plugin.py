"""pytest plugin: record every filter-collapse decision (`CTE.filter_collapses_to_grain`
returning True) with the site that asked and the shape that held.

    COLLAPSE_CENSUS=/tmp/c.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p collapse_census_plugin tests ...

Each CTE also records the optimizer modules that regrouped it or reassigned
its grain after planning (`reshaped`), so a decision in a CTE whose shape the
optimizer changed is attributed to the rule that changed it.
"""

from __future__ import annotations

import json
import os
import sys

import pytest

_current: list[str] = [""]


def _caller_module() -> str:
    frame = sys._getframe(2)
    while frame is not None and (
        frame.f_code.co_filename.endswith("models/execute.py")
        or "sql_ab" in frame.f_code.co_filename
    ):
        frame = frame.f_back
    if frame is None:
        return "?"
    return os.path.splitext(os.path.basename(frame.f_code.co_filename))[0]


def _track_reshapes(m) -> None:
    """Record on each CTE which module regrouped or re-grained it."""
    setattr_ = m.CTE.__setattr__

    def tracked(self, name, value):
        if name in ("grain", "group_to_grain") and name in self.__dict__:
            old = self.__dict__[name]
            changed = (
                set(old.components) != set(value.components)
                if name == "grain"
                else bool(old) != bool(value)
            )
            if changed:
                self.__dict__.setdefault("_reshaped", []).append(
                    f"{_caller_module()}:{name}"
                )
        setattr_(self, name, value)

    m.CTE.__setattr__ = tracked


def pytest_configure(config) -> None:
    out = os.environ.get("COLLAPSE_CENSUS")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    path = f"{out}.{worker}.jsonl" if worker else out
    from trilogy.core.models import execute as m
    from trilogy.core.processing.nodes.base_node import StrategyNode

    resolve = StrategyNode.resolve

    def tagged(self):
        qds = resolve(self)
        if "_origin" not in qds.__dict__:
            qds.__dict__["_origin"] = f"{type(self).__name__}:{bool(self.force_group)}"
        return qds

    StrategyNode.resolve = tagged
    _track_reshapes(m)
    original = m.CTE.filter_collapses_to_grain
    seen: set[tuple] = set()

    def wrapper(self, c):
        result = original(self, c)
        if result:
            site = sys._getframe(1).f_code.co_name
            key = (_current[0], self.name, c.address, site)
            if key not in seen:
                seen.add(key)
                with open(path, "a") as fh:
                    fh.write(
                        json.dumps(
                            {
                                "test": _current[0],
                                "cte": self.name,
                                "concept": c.address,
                                "site": site,
                                "output": c.address
                                in {o.address for o in self.output_columns},
                                "sourced": bool(self.source_map.get(c.address)),
                                "keys": sorted(c.keys or ()),
                                "grain": sorted(self.grain.components),
                                "origin": self.source.__dict__.get("_origin"),
                                "reshaped": sorted(
                                    set(self.__dict__.get("_reshaped", []))
                                ),
                                "born_group": bool(self.source.group_required),
                                "born_grain": set(self.source.grain.components)
                                == set(self.grain.components),
                                "born_output": c.address
                                in {o.address for o in self.source.output_concepts},
                                "born_sourced": bool(
                                    self.source.source_map.get(c.address)
                                ),
                            }
                        )
                        + "\n"
                    )
        return result

    m.CTE.filter_collapses_to_grain = wrapper


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    _current[0] = item.nodeid
