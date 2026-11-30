"""pytest plugin: record every filter-collapse decision (`CTE.filter_collapses_to_grain`
returning True) with the site that asked and the shape that held.

    COLLAPSE_CENSUS=/tmp/c.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p collapse_census_plugin tests ...
"""

from __future__ import annotations

import json
import os
import sys

import pytest

_current: list[str] = [""]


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
