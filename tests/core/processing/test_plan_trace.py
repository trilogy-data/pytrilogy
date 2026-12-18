import dataclasses
import inspect
import json
import re
import time

import pytest

from trilogy import Environment
from trilogy.core.enums import ComparisonOperator
from trilogy.core.models.build.concept import BuildGrain
from trilogy.core.models.build.conditions import BuildComparison
from trilogy.core.models.build.environment import SpanScope
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.keyspace import Keyspace, Region
from trilogy.core.processing import plan_trace, plan_trace_snapshots
from trilogy.core.processing.nodes import MergeNode
from trilogy.core.query_processor import process_query
from trilogy.core.statements.author import SelectStatement

MODEL = """
key customer_id int;
property customer_id.name string;
key order_id int;
property order_id.amount int;

datasource customers (customer_id: customer_id, name: name)
grain (customer_id)
address customers;

datasource orders (order_id: order_id, customer_id: ~customer_id, amount: amount)
grain (order_id)
address orders;

rowset by_customer <- select customer_id, name, count(order_id) as n;
"""


def _trace(query: str) -> dict:
    env, statements = Environment().parse(MODEL + query)
    select = [s for s in statements if isinstance(s, SelectStatement)][-1]
    with plan_trace.recording(query) as trace:
        process_query(env, select)
    assert not plan_trace.active()
    return json.loads(json.dumps(trace.to_dict()))


def test_inactive_recorder_is_a_no_op():
    assert not plan_trace.active()
    plan_trace.record("ignored", plan_trace.StrategyStep(None))
    with plan_trace.plan_scope("ignored", 0, [], []) as plan_id:
        assert plan_id is None
    assert plan_trace.current() is None


def test_phases_recorded_in_pipeline_order():
    trace = _trace("select name, count(order_id) as order_count;")
    phases = [s["phase"] for s in trace["steps"]]
    first = {p: phases.index(p) for p in dict.fromkeys(phases)}
    order = [p for p in plan_trace.PHASES if p in first]
    assert order == sorted(order, key=first.__getitem__)
    assert {"request", "concept_graph", "keyspace", "grouping", "group_graph"} <= set(
        phases
    )
    assert {"source", "node", "final", "strategy", "resolve", "ctes"} <= set(phases)
    assert phases.count("ctes") == 2
    assert len(trace["plans"]) == 1


def test_keyspace_step_carries_the_regions_and_the_domain_reaches_the_node():
    trace = _trace("select name, amount, count(order_id) as order_count;")
    keyspace = next(s for s in trace["steps"] if s["phase"] == "keyspace")["data"][
        "keyspace"
    ]
    spans = [r["spans"] for r in keyspace["regions"]]
    assert spans == [[], ["local.customer_id"]]
    assert keyspace["matrix"]["local.name"] == ["defined", "defined"]
    assert keyspace["matrix"]["local.amount"] == ["defined", "absent"]
    assert keyspace["output_demanded_spans"] == ["local.customer_id"]
    grouped = [s for s in trace["steps"] if s["phase"] == "group_graph"][-1]["data"]
    domains = [
        gid
        for gid, attrs in grouped["graph"]["nodes"].items()
        if attrs and attrs["extent_spans"]
    ]
    assert domains == ["grp:root:root:∅:extent:local.customer_id"]
    built = next(
        s
        for s in trace["steps"]
        if s["phase"] == "node" and s["data"]["group"] == domains[0]
    )
    assert built["data"]["node"]["datasource"] == "customers"
    resolved = next(s for s in trace["steps"] if s["phase"] == "resolve")["data"]
    assert resolved["datasource"]["region_spans"] == ["local.customer_id"]


def test_rowset_body_is_a_nested_plan_with_its_own_search():
    trace = _trace("select by_customer.name, by_customer.n;")
    plans = trace["plans"]
    assert [p["depth"] for p in plans] == [0, 1]
    assert plans[1]["parent"] == plans[0]["id"]
    assert plans[1]["parent_context"].startswith("grp:rowset:")
    rowset_built = [
        s for s in trace["steps"] if s["title"] == "built " + plans[1]["parent_context"]
    ]
    assert rowset_built and rowset_built[0]["plan"] == plans[0]["id"]
    inner = [s for s in trace["steps"] if s["plan"] == plans[1]["id"]]
    assert {"keyspace", "source", "final"} <= {s["phase"] for s in inner}
    searches = [s for s in inner if s["title"].startswith("network search")]
    assert searches and all(s["data"]["solution"] for s in searches)


def test_env_var_writes_a_trace_per_statement(tmp_path, monkeypatch):
    out = tmp_path / "plan.json"
    monkeypatch.setenv(plan_trace.TRACE_ENV, str(out))
    env, statements = Environment().parse(MODEL + "select name, count(order_id) as n;")
    process_query(env, [s for s in statements if isinstance(s, SelectStatement)][-1])
    written = json.loads(out.read_text(encoding="utf-8"))
    assert written["version"] == plan_trace.TRACE_VERSION
    assert any(s["phase"] == "sql" for s in written["steps"]) is False
    assert any(s["phase"] == "ctes" for s in written["steps"])
    assert not plan_trace.active()
    process_query(env, [s for s in statements if isinstance(s, SelectStatement)][-1])
    assert (tmp_path / "plan.2.json").exists()


def test_nested_recording_restores_the_outer_trace():
    with plan_trace.recording("outer") as outer:
        with plan_trace.recording("inner"):
            pass
        assert plan_trace.current() is outer
    assert not plan_trace.active()


def _tree_groups(node: dict | None, out: set[str] | None = None) -> set[str]:
    out = set() if out is None else out
    if not node or "ref" in node:
        return out
    if node.get("group"):
        out.add(node["group"])
    for parent in node["parents"]:
        _tree_groups(parent, out)
    return out


def test_final_tree_keeps_the_tag_of_a_root_published_through_its_scan():
    # the root's generator hands back a passthrough over its conditioned scan;
    # publishing collapses the passthrough, and the scan keeps the group's tag
    trace = _trace("select customer_id, count(order_id) as n where amount > 5;")
    built = {
        s["data"]["group"]
        for s in trace["steps"]
        if s["phase"] == "node" and s["data"]["node"] is not None
    }
    final = next(s for s in trace["steps"] if s["phase"] == "final")["data"]["node"]
    root = next(gid for gid in built if gid.startswith("grp:root:root:"))
    assert root in _tree_groups(final)


def test_steps_carry_planner_time_except_snapshot_only_steps():
    trace = _trace("select name, count(order_id) as order_count;")
    steps = trace["steps"]
    untimed = {s["phase"] for s in steps if s["ms"] is None}
    assert untimed == {"request", "strategy", "join"}
    assert all(s["ms"] >= 0 for s in steps if s["ms"] is not None)
    at = [s["at_ms"] for s in steps]
    assert at == sorted(at)
    assert trace["total_ms"] >= at[-1]


@plan_trace.off_clock
def _slow_snapshot() -> None:
    time.sleep(0.05)


def test_off_clock_time_is_not_planner_time():
    with plan_trace.recording() as trace:
        plan_trace.record("before", plan_trace.ResolveStep(None, None))
        _slow_snapshot()
        plan_trace.record("after", plan_trace.ResolveStep(None, None))
    assert trace.steps[-1].ms is not None and trace.steps[-1].ms < 25
    assert trace.total_ms is not None and trace.total_ms < 25


def test_jsonable_reads_slotted_dataclasses_by_field():
    grain = plan_trace.jsonable(BuildGrain(components={"local.b", "local.a"}))
    assert grain["components"] == ["local.a", "local.b"]
    assert grain["where_clause"] is None
    assert grain["abstract"] is False


def test_jsonable_renders_condition_atoms():
    atom = BuildComparison(left=1, right=2, operator=ComparisonOperator.EQ)
    assert plan_trace.jsonable([atom]) == [str(atom)]
    with plan_trace.recording("atoms"):
        assert plan_trace.jsonable([atom]) == ["1 = 2"]


def test_condition_atoms_serialize_as_expressions():
    trace = _trace("where amount > 5 select customer_id, amount;")
    atoms = [
        atom
        for s in trace["steps"]
        if s["phase"] == "node"
        for atom in s["data"]["attrs"]["condition_atoms"]
    ]
    assert atoms
    assert all(isinstance(a, str) and "5" in a for a in atoms)


def test_join_steps_name_the_deciding_rule_and_both_sides_facts():
    trace = _trace("select name, count(order_id) as order_count;")
    joins = [s for s in trace["steps"] if s["phase"] == "join"]
    assert joins
    data = joins[0]["data"]
    assert data["type"] == "left outer"
    assert data["rule"] == "region_contract"
    assert data["keys"]
    assert data["left_facts"]["hosts"] is True
    assert "held_spans" in data["right_facts"]
    assert data["merge_facts"]["sides"] == {}


def test_optimizer_steps_diff_each_phase_against_the_last():
    trace = _trace("select name, count(order_id) as order_count;")
    steps = [s for s in trace["steps"] if s["phase"] == "optimizer"]
    assert steps[-1]["data"]["phase"] == "final sweep"
    assert all(s["ms"] is not None for s in steps)
    collapsed = next(
        s["data"] for s in steps if s["data"]["rule"] == "CollapseSingleParent"
    )
    (removed,) = collapsed["removed"]
    assert removed["merged_into"] in collapsed["changed"]
    changed = collapsed["changed"][removed["merged_into"]]
    assert all(len(pair) == 2 and pair[0] != pair[1] for pair in changed.values())
    tombstones = [s for s in trace["steps"] if s["phase"] == "ctes"][-1]["data"][
        "removed"
    ]
    removed_by_steps = [r["name"] for s in steps for r in s["data"]["removed"]]
    assert [t["name"] for t in tombstones] == removed_by_steps


# planner fields a serializer leaves out on purpose
_UNTRACED = {
    "SpanScope.keyspace": "the plan's keyspace step records it",
    "Keyspace.canonical": "the environment's value roots; the traced keys are spelled by them",
    "MergeNode.environment": "planner context, not plan state",
    "MergeNode.depth": "planner context, not plan state",
    "QueryDatasource.source_map": "per-column routing; the tree's joins show it",
    "CTE.source_map": "per-column routing; the CTE's joins show it",
    "CTE.input_values": "read when the query runs, after planning",
    "CTE._render_scope": "held only while a render runs, never plan state",
}


def _fields(cls: type) -> list[str]:
    if dataclasses.is_dataclass(cls):
        return [f.name for f in dataclasses.fields(cls)]
    return [p for p in inspect.signature(cls.__init__).parameters if p != "self"]


@pytest.mark.parametrize(
    "cls,serializer,var",
    [
        (Keyspace, "keyspace", "ks"),
        (Region, "keyspace", "r"),
        (SpanScope, "span_scope", "scope"),
        (MergeNode, "_node", "node"),
        (QueryDatasource, "_qds", "source"),
        (CTE, "cte", "c"),
        (UnionCTE, "cte", "c"),
    ],
)
def test_serializers_cover_every_planner_field(cls, serializer, var):
    source = inspect.getsource(vars(plan_trace_snapshots)[serializer])
    missing = [
        f
        for f in _fields(cls)
        if f"{cls.__name__}.{f}" not in _UNTRACED
        and not re.search(rf"\b{var}\.{f}\b", source)
    ]
    assert not missing, (
        f"{serializer} drops {cls.__name__} fields {missing}: trace them, or list"
        " them in _UNTRACED with the reason"
    )


def test_group_graph_passes_are_snapshotted_apart():
    trace = _trace("select name, count(order_id) as order_count;")
    titles = [s["title"] for s in trace["steps"] if s["phase"] == "group_graph"]
    assert titles[:4] == [
        "group graph materialized",
        "FINAL added",
        (
            "concept sets stated, window folds and grouping providers elected,"
            " projections placed"
        ),
        "sources regrafted",
    ]
    elected = next(
        s for s in trace["steps"] if s["title"].startswith("build plan elected")
    )["data"]["elections"]
    assert set(elected["FINAL cover"]["groups"]) <= set(elected["build order"])


def test_domain_graph_and_published_final_are_recorded():
    trace = _trace("select name, count(order_id) as order_count;")
    titles = [s["title"] for s in trace["steps"]]
    assert "domain graph" in titles
    assert titles.index("FINAL assembled") < titles.index(
        "FINAL published: passthroughs elided, existence wired"
    )
    domain = next(s for s in trace["steps"] if s["phase"] == "domain")["data"]
    assert {"edges", "fds", "canonical_map", "merge_map"} <= domain.keys()


def test_union_arms_stitch_is_a_step():
    trace = _trace(
        "with both as union((select customer_id as id, name as label),"
        " (select order_id as id, amount::string as label)) -> (id, label);"
        " select both.id, both.label;"
    )
    stitched = [s for s in trace["steps"] if s["title"].startswith("union arms")]
    assert stitched and stitched[0]["data"]["node"] is not None
