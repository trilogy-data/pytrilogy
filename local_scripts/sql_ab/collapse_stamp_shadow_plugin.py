"""pytest plugin: shadow the planner's filter collapse stamp
(`CTE.collapsed_filters`) against a grain check on the CTE's final shape.

`CTE.filter_collapses_to_grain` reads the stamp, decided on the grain a CTE is
born with and re-decided where the optimizer regroups it. Each call whose
stamp disagrees with `collapses_at` on the CTE's current grain is recorded,
with the full answer under each (`full`, `live_full`); a disagreement where
the two differ is a plan the stamp moved (seam 49 of
`docs/query_gen_simplification_audit_2026_10.md`).

    STAMP_SHADOW=/tmp/s.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p collapse_stamp_shadow_plugin tests ...
"""

from __future__ import annotations

import json
import os

import pytest

_current: list[str] = [""]


def pytest_configure(config) -> None:
    out = os.environ.get("STAMP_SHADOW")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    path = f"{out}.{worker}.jsonl" if worker else out
    from trilogy.core.models.execute import cte as m
    from trilogy.core.models.execute.filters import collapses_at

    original = m.CTE.filter_collapses_to_grain
    seen: set[tuple] = set()

    def wrapper(self, c):
        result = original(self, c)
        stamped = c.address in self.collapsed
        live = self.group_to_grain and collapses_at(c, set(self.grain.components))
        key = (_current[0], self.name, c.address)
        if live != stamped and key not in seen:
            # the answer with the final grain in place of the stamp
            stamp, self.collapsed_filters = self.collapsed_filters, (
                frozenset({c.address}) if live else frozenset()
            )
            try:
                live_full = original(self, c)
            finally:
                self.collapsed_filters = stamp
            seen.add(key)
            with open(path, "a") as fh:
                fh.write(
                    json.dumps(
                        {
                            "test": _current[0],
                            "cte": self.name,
                            "concept": c.address,
                            "live": live,
                            "stamped": stamped,
                            "full": result,
                            "live_full": live_full,
                            "grain": sorted(self.grain.components),
                            "keys": sorted(c.keys or ()),
                        }
                    )
                    + "\n"
                )
        return result

    m.CTE.filter_collapses_to_grain = wrapper


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    _current[0] = item.nodeid
