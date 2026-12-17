"""pytest plugin: record every `MergeIrrelevantGroupBy` firing with the planned
shape of the two CTEs it fuses, and whether the fused CTE later collapses a
filter (`CTE.filter_collapses_to_grain` true), i.e. is a collapse host.

    MIGB_CENSUS=/tmp/m.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p migb_census_plugin tests ...

`kind` is the branch that licensed the fusion: `identity` (the parent's
GROUP BY is an identity over a row-unique root and the child aggregates its
rows) or `regroup` (the parent aggregates and the child regroups at a grain
holding the parent's). `origin` is the StrategyNode type and `force_group`
the CTE's source was resolved from (seam 48).
"""

from __future__ import annotations

import json
import os

import pytest

_current: list[str] = [""]
_records: list[dict] = []


def _origin(cte) -> str | None:
    return cte.source.__dict__.get("_origin")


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
        stack.extend(c.lineage.concept_arguments)
    return list(out.values())


def _origins(cte) -> list[str]:
    return sorted(cte.__dict__.get("_origins") or {_origin(cte) or "?"})


def _shape(cte) -> dict:
    from trilogy.core.enums import Derivation

    return {
        "name": cte.name,
        "origin": _origin(cte),
        "origins": _origins(cte),
        "grain": sorted(cte.grain.components),
        "born_group": bool(cte.source.group_required),
        "aggregates": sorted(
            c.address
            for c in cte.output_columns
            if c.derivation == Derivation.AGGREGATE
            and cte.source_map.get(c.address) == []
        ),
        "filters": sorted(
            c.address for c in cte.output_columns if c.derivation == Derivation.FILTER
        ),
        "collapsed": sorted(
            c.address
            for c in _rendered_filters(cte)
            if cte.filter_collapses_to_grain(c)
        ),
        "datasources": len(cte.source.datasources),
        "joins": len(cte.joins),
        "condition": cte.condition is not None,
    }


def _carry_origins(m) -> None:
    """Union the planner origins of every CTE merged into another."""
    import sys

    from trilogy.core.optimizations import utils as ou

    carry = ou.carry_child_state

    def carried(parent, cte):
        carry(parent, cte)
        parent.__dict__["_origins"] = set(_origins(parent)) | set(_origins(cte))

    for mod in list(sys.modules.values()):
        if mod is not None and vars(mod).get("carry_child_state") is carry:
            mod.carry_child_state = carried
    add = m.CTE.__add__

    def added(self, other):
        origins = set(_origins(self)) | set(_origins(other))
        result = add(self, other)
        result.__dict__["_origins"] = origins
        return result

    m.CTE.__add__ = added


def pytest_configure(config) -> None:
    out = os.environ.get("MIGB_CENSUS")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    path = f"{out}.{worker}.jsonl" if worker else out
    config.__dict__["_migb_path"] = path
    import trilogy.core.optimization  # noqa: F401  every rule's carry_child_state
    from trilogy.core.models.execute import cte as m
    from trilogy.core.models.execute.recursive_cte import RecursiveCTE
    from trilogy.core.optimizations import merge_irrelevant_group_by as migb
    from trilogy.core.processing.nodes.base_node import StrategyNode

    resolve = StrategyNode.resolve

    def tagged(self):
        qds = resolve(self)
        if "_origin" not in qds.__dict__:
            qds.__dict__["_origin"] = f"{type(self).__name__}:{self.force_group}"
        return qds

    StrategyNode.resolve = tagged
    _carry_origins(m)
    optimize = migb.MergeIrrelevantGroupBy.optimize

    def watched(self, cte, inverse_map):
        before = None
        if isinstance(cte, m.CTE) and not isinstance(cte, RecursiveCTE):
            parents = migb._active_parent_ctes(cte)
            if len(parents) == 1 and isinstance(parents[0], m.CTE):
                parent = parents[0]
                before = {
                    "child": _shape(cte),
                    "parent": _shape(parent),
                    "kind": (
                        "identity"
                        if migb._identity_group_single_use_aggregate(cte, parent)
                        else "regroup"
                    ),
                }
        fired, merged = optimize(self, cte, inverse_map)
        if fired and before is not None and merged:
            target = merged[cte.name]
            record = {"test": _current[0], **before, "host": False}
            record["collapsed_before"] = sorted(
                set(before["parent"]["collapsed"]) | set(before["child"]["collapsed"])
            )
            _records.append(record)
            for parent in cte.parent_ctes:
                if parent.name == target:
                    parent.__dict__.setdefault("_migb", []).append(record)
        return fired, merged

    migb.MergeIrrelevantGroupBy.optimize = watched
    collapses = m.CTE.filter_collapses_to_grain

    def wrapper(self, c):
        result = collapses(self, c)
        if result:
            for record in self.__dict__.get("_migb", []):
                record["host"] = True
                record.setdefault("collapsed", [])
                if c.address not in record["collapsed"]:
                    record["collapsed"].append(c.address)
        return result

    m.CTE.filter_collapses_to_grain = wrapper


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    _current[0] = item.nodeid


@pytest.hookimpl(trylast=True)
def pytest_runtest_teardown(item) -> None:
    path = item.config.__dict__.get("_migb_path")
    if not path or not _records:
        _records.clear()
        return
    with open(path, "a") as fh:
        fh.writelines(json.dumps(record) + "\n" for record in _records)
    _records.clear()
