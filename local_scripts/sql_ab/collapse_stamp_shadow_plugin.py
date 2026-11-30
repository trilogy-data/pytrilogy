"""pytest plugin: shadow a source-stamped filter collapse against the live
grain check of `CTE.filter_collapses_to_grain`.

The stamp is the grain half of the rule (keys inside the grain, predicate
outside it) decided once per CTE at birth over the filters the CTE renders,
re-decided by `CTE.regroup`, and unioned where the optimizer merges a child
into its parent. Each live call whose grain half disagrees with the stamp is
recorded.

    STAMP_SHADOW=/tmp/s.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p collapse_stamp_shadow_plugin tests ...

With `STAMP_SWAP=1` the stamp replaces the live grain half (the WHERE and
elided-CASE half stays live), so the suite shows what a source-owned collapse
would answer (seam 47 of `docs/query_gen_simplification_audit_2026_10.md`).
"""

from __future__ import annotations

import json
import os

import pytest

_current: list[str] = [""]


def _grain_half(c, grain: set[str], group: bool) -> bool:
    from trilogy.core.enums import Derivation, Granularity
    from trilogy.core.models.build import BuildFilterItem

    if not (
        group
        and c.derivation == Derivation.FILTER
        and isinstance(c.lineage, BuildFilterItem)
    ):
        return False
    keys = c.keys or set()
    if keys:
        if not keys <= grain:
            return False
    elif grain or c.granularity != Granularity.SINGLE_ROW:
        return False
    return not {a.address for a in c.lineage.where.row_arguments} <= grain


def _rendered_filters(cte) -> list:
    from trilogy.core.enums import Derivation

    out: dict[str, object] = {}
    stack = list(cte.output_columns)
    seen: set[str] = set()
    while stack:
        c = stack.pop()
        if c.address in seen:
            continue
        seen.add(c.address)
        if c.derivation == Derivation.FILTER:
            out[c.address] = c
        if cte.source_map.get(c.address) or c.lineage is None:
            continue
        stack.extend(getattr(c.lineage, "concept_arguments", []))
    return list(out.values())


def _stamp(cte) -> frozenset[str]:
    grain = set(cte.grain.components)
    return frozenset(
        c.address
        for c in _rendered_filters(cte)
        if _grain_half(c, grain, cte.group_to_grain)
    )


def pytest_configure(config) -> None:
    out = os.environ.get("STAMP_SHADOW")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    path = f"{out}.{worker}.jsonl" if worker else out
    from trilogy.core import query_processor as qp
    from trilogy.core.models import execute as m
    from trilogy.core.optimizations import utils as ou

    birth = qp._datasource_to_cte

    def born(*args, **kwargs):
        cte = birth(*args, **kwargs)
        if isinstance(cte, m.CTE):
            cte.__dict__["_stamp"] = _stamp(cte)
        return cte

    qp._datasource_to_cte = born

    regroup = m.CTE.regroup

    def regrouped(self, group):
        regroup(self, group)
        self.__dict__["_stamp"] = _stamp(self)

    m.CTE.regroup = regrouped

    carry = ou.carry_child_state

    def carried(parent, cte):
        carry(parent, cte)
        parent.__dict__["_stamp"] = parent.__dict__.get(
            "_stamp", frozenset()
        ) | cte.__dict__.get("_stamp", frozenset())

    ou.carry_child_state = carried
    import sys

    for mod in list(sys.modules.values()):
        if mod is not None and getattr(mod, "carry_child_state", None) is carry:
            mod.carry_child_state = carried

    add = m.CTE.__add__

    def added(self, other):
        stamp = self.__dict__.get("_stamp", frozenset()) | other.__dict__.get(
            "_stamp", frozenset()
        )
        result = add(self, other)
        result.__dict__["_stamp"] = stamp
        return result

    m.CTE.__add__ = added

    original = m.CTE.filter_collapses_to_grain
    seen: set[tuple] = set()

    swap = os.environ.get("STAMP_SWAP") == "1"

    def wrapper(self, c):
        result = original(self, c)
        if swap and self.__dict__.get("_stamp") is not None:
            # the stamp's grain half with the live WHERE / elision half
            grain, group = self.grain, self.group_to_grain
            if c.address in self.__dict__["_stamp"]:
                keys = set(c.keys or ())
                where = {a.address for a in c.lineage.where.row_arguments}
                self.grain = type(grain)(components=keys)
                self.group_to_grain = True
                try:
                    return original(self, c) if not where <= keys else True
                finally:
                    self.grain, self.group_to_grain = grain, group
            return False
        live = _grain_half(c, set(self.grain.components), self.group_to_grain)
        stamp = self.__dict__.get("_stamp")
        stamped = stamp is not None and c.address in stamp
        if live != stamped:
            key = (_current[0], self.name, c.address)
            if key not in seen:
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
                                "has_stamp": stamp is not None,
                                "full": result,
                                "reshaped": sorted(
                                    set(self.__dict__.get("_reshaped", []))
                                ),
                                "group": self.group_to_grain,
                                "grain": sorted(self.grain.components),
                                "keys": sorted(c.keys or ()),
                                "where": sorted(
                                    a.address for a in c.lineage.where.row_arguments
                                ),
                                "output": c.address
                                in {o.address for o in self.output_columns},
                            }
                        )
                        + "\n"
                    )
        return result

    m.CTE.filter_collapses_to_grain = wrapper


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    _current[0] = item.nodeid
