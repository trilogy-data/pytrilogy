"""pytest plugin: the join census over every statement a test suite compiles.

    CENSUS_OUT=<file.jsonl> PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p join_census_plugin tests ...

One JSON line per FINAL merge with two or more sides that resolve, left
unrestricted, would pair off its join plan (a key the plan does not state, or
none where the plan pairs): {nodeid, actual, planned, plan, sides}; one per test that exercised a counted planner path: {nodeid,
paths}. A final line counts every multi-side FINAL seen. See README.md.
"""

from __future__ import annotations

import json
import os
from typing import IO, Any

import pytest

_out: IO[str] | None = None
_state: dict[str, Any] = {"nodeid": None, "seen": 0, "mismatched": 0, "over": 0}


def pytest_configure(config) -> None:
    global _out
    path = os.environ.get("CENSUS_OUT")
    if not path:
        return
    # held for the session, closed in pytest_unconfigure
    _out = open(path, "w", encoding="utf-8", newline="\n")  # noqa: SIM115
    import join_census as jc

    from trilogy.core.models.execute_joins import Join

    jc.install()
    resolved = jc.mn.get_node_joins
    planner = jc.final_assembly.plan_final_join

    def plan_final_join(group_graph, attrs, cover, *a, **k):
        plan = planner(group_graph, attrs, cover, *a, **k)
        _state["plan"] = {
            gid: {
                "derivation": str(attrs[gid].derivation),
                "grain": sorted(attrs[gid].grain_components),
                "outputs": sorted(attrs[gid].output_concepts),
                "inputs": sorted(attrs[gid].input_concepts),
                "identity": sorted(plan.identity[gid]),
                "atoms": [str(atom) for atom in attrs[gid].condition_atoms],
            }
            for gid in plan.contributors
        }
        _state["pairings"] = jc.pairings(plan)
        return plan

    for mod in jc.STRATEGY_MODULES:
        if "plan_final_join" in vars(mod):
            mod.plan_final_join = plan_final_join
    merge_init = jc.mn.MergeNode.__init__
    plans: dict[int, tuple] = {}

    def init(self, *a, **k):
        merge_init(self, *a, **k)
        if k.get("planned_pairs") is not None:
            plans[id(self)] = (_state.get("plan"), _state.get("pairings"))

    jc.mn.MergeNode.__init__ = init  # type: ignore[method-assign]
    copy = jc.mn.MergeNode.copy

    def copied(self):
        node = copy(self)
        if id(self) in plans:
            plans[id(node)] = plans[id(self)]
        return node

    jc.mn.MergeNode.copy = copied  # type: ignore[method-assign]

    def get_node_joins(datasources, *a, **k):
        pairs = k.get("planned_pairs")
        if pairs is None or len(datasources) < 2:
            return resolved(datasources, *a, **k)
        planned = frozenset().union(*pairs.values())
        # what resolve picks unrestricted, beside what the plan states
        environment = k["environment"]
        shadow = resolved(
            datasources,
            *a,
            **{**k, "planned_pairs": _every_shared(datasources, environment)},
        )
        node = jc.CURRENT_MERGE[-1] if jc.CURRENT_MERGE else None
        plan, pairings = plans.get(id(node), (None, None))
        actual = {
            side.address
            for join in shadow
            for pair in (join.pairs if isinstance(join, Join) else [])
            for side in (pair.left, pair.right)
        }
        roots = environment.address_roots()
        _state["seen"] += 1
        actual_roots = {roots.get(a, a) for a in actual}
        planned_roots = {roots.get(a, a) for a in planned}
        # resolve may prune a planned key a surviving one determines; it may
        # never pair off the plan, nor drop every key the plan pairs on
        if actual_roots != planned_roots:
            _state["over"] += 1
        if not actual_roots <= planned_roots or (planned_roots and not actual_roots):
            _state["mismatched"] += 1
            if _out is not None:
                _out.write(
                    json.dumps(
                        {
                            "nodeid": _state["nodeid"],
                            "actual": sorted(actual),
                            "planned": sorted(planned),
                            "plan": plan,
                            "pairings": pairings,
                            "sides": [
                                {
                                    "id": d.identifier,
                                    "grain": sorted(d.grain.components),
                                    "outputs": sorted(
                                        c.address
                                        for c in d.output_concepts
                                        if c.address not in d.hidden_concepts
                                    ),
                                }
                                for d in datasources
                            ],
                        }
                    )
                    + "\n"
                )
        return resolved(datasources, *a, **k)

    jc.mn.get_node_joins = get_node_joins


def _visible(datasource, roots: dict[str, str]) -> frozenset[str]:
    return frozenset(
        roots.get(c.address, c.address)
        for c in datasource.output_concepts
        if c.address not in datasource.hidden_concepts
    )


def _every_shared(datasources, environment) -> dict[frozenset[str], frozenset[str]]:
    """Resolve no longer runs without a plan: pairing every two sides on every
    class they share is the unrestricted choice."""
    roots = environment.address_roots()
    return {
        frozenset({a.identifier, b.identifier}): _visible(a, roots) & _visible(b, roots)
        for i, a in enumerate(datasources)
        for b in datasources[i + 1 :]
    }


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_protocol(item, nextitem):
    import join_census as jc

    _state["nodeid"] = item.nodeid
    jc.REC.clear()
    yield
    paths = {k: n for k, n in jc.REC.items() if isinstance(n, int) and "." in k}
    paths.pop("final.merge_sides", None)
    paths.pop("final.cover_contributors", None)
    if paths and _out is not None:
        _out.write(json.dumps({"nodeid": item.nodeid, "paths": paths}) + "\n")


def pytest_unconfigure(config) -> None:
    if _out is not None:
        totals = {k: _state[k] for k in ("seen", "mismatched", "over")}
        _out.write(json.dumps(totals) + "\n")
        _out.close()
