import pytest

from trilogy import Dialects, Environment
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.v4_helper import (
    final_assembly,
    final_facts,
    final_parts,
    group_premerge,
)
from trilogy.core.processing.v4_helper.join_plan_model import (
    JoinPlan,
    Pairing,
    PairingKind,
)

MODEL = """
key order_id int;
key customer_id int;
property customer_id.customer_name string;
property customer_id.region string;
property order_id.amount float;

datasource orders (
    order_id: order_id,
    customer_id: customer_id,
    amount: amount,
)
grain (order_id)
query '''
select 1 order_id, 10 customer_id, 5.0 amount
union all select 2, 10, 7.0
union all select 3, 11, 1.0
''';

datasource customers (
    customer_id: customer_id,
    customer_name: customer_name,
    region: region,
)
grain (customer_id)
query '''
select 10 customer_id, 'a' customer_name, 'east' region
union all select 11, 'b', 'west'
''';
"""


@pytest.fixture
def plans(monkeypatch) -> list[JoinPlan]:
    captured: list[JoinPlan] = []
    planned = final_assembly.plan_final_join

    def capture(*args, **kwargs) -> JoinPlan:
        plan = planned(*args, **kwargs)
        captured.append(plan)
        return plan

    for module in (final_assembly, final_parts, group_premerge):
        monkeypatch.setattr(module, "plan_final_join", capture)
    return captured


def _run(query: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(MODEL)
    return [tuple(row) for row in executor.execute_text(query)[-1].fetchall()]


def _pairing_keys(plan: JoinPlan) -> set[str]:
    return set(plan.join_keys)


def test_aggregate_beside_its_dimension_is_a_lookup_on_the_key(plans):
    rows = _run(
        "select customer_id, customer_name, sum(amount) -> total order by customer_id;"
    )
    assert rows == [(10, "a", 12.0), (11, "b", 1.0)]
    merge = plans[-1]
    assert _pairing_keys(merge) == {"local.customer_id"}
    assert {p.kind for p in merge.pairings} == {PairingKind.LOOKUP}
    assert len(merge.islands()) == 1


def test_root_carries_only_the_key_its_sibling_pairs_on(plans):
    _run("select region, sum(amount) by customer_id -> total, customer_id;")
    roots = [carry for carry in plans[0].carry_demands.values()]
    assert roots and all(carry <= {"local.customer_id"} for carry in roots)


def test_global_scalar_beside_rows_is_a_scalar_pairing(plans):
    rows = _run(
        "auto rest <- (sum(amount) by *) - (sum(amount) by customer_id);"
        "select customer_id, rest order by customer_id;"
    )
    assert rows == [(10, 1.0), (11, 12.0)]
    merge = plans[-1]
    scalar = [p for p in merge.pairings if p.kind == PairingKind.SCALAR]
    assert scalar
    assert all(not p.keys and not p.implied for p in scalar)
    assert "local.customer_id" not in merge.permitted_keys
    assert len(merge.islands()) == 1


def test_group_merge_pairs_on_its_plan(monkeypatch):
    planned: list[JoinPlan | None] = []
    plan_merge = group_premerge._merge_plan

    def capture(*args, **kwargs) -> JoinPlan | None:
        plan = plan_merge(*args, **kwargs)
        planned.append(plan)
        return plan

    monkeypatch.setattr(group_premerge, "_merge_plan", capture)
    rows = _run(
        "select region, count(order_id) -> orders, "
        "sum(amount) by customer_id -> cust_total order by region;"
    )
    assert rows == [("east", 2, 12.0), ("west", 1, 1.0)]
    assert any(plan and "local.customer_id" in plan.permitted_keys for plan in planned)


def test_a_side_merged_below_pairs_only_across_sides():
    def pairing(left: str, right: str) -> Pairing:
        return Pairing(left, right, frozenset({f"{left}{right}"}), PairingKind.LOOKUP)

    plan = JoinPlan(
        contributors=("a", "b", "d"),
        pins={},
        identity={},
        carry_demands={},
        pairings=(pairing("a", "b"), pairing("a", "d"), pairing("b", "d")),
        carries={"a": frozenset(), "b": frozenset(), "d": frozenset()},
    )
    across = plan.across([frozenset({"a", "b"}), frozenset({"d"})])
    assert across.join_keys == {"ad", "bd"}
    assert plan.over(["a", "b", "d"]).join_keys == {"ab", "ad", "bd"}
    split = plan.across([frozenset({"a", "b"}), frozenset({"b", "d"})])
    assert ("b", "b") in {(p.left, p.right) for p in split.pairings}


class _Side:
    parents: tuple = ()


def test_planned_keys_need_every_side_planned():
    plan = JoinPlan(
        contributors=("a", "b"),
        pins={},
        identity={},
        carry_demands={},
        pairings=(Pairing("a", "b", frozenset({"k"}), PairingKind.LOOKUP),),
        carries={"a": frozenset(), "b": frozenset()},
    )
    a, b = _Side(), _Side()
    origin = {id(a): "a", id(b): "b"}
    planned = final_facts._planned_across([a, b], origin, plan)
    pairs = planned["planned_pairs"]
    assert pairs.permitted == plan.permitted_keys == {"k"}
    assert pairs.sides == {id(a): {"a"}, id(b): {"b"}}
    assert pairs.between(frozenset({"a"}), frozenset({"b"})) == {"k"}
    assert final_facts._planned_across([a, _Side()], origin, plan) == {}


def test_pair_keys_are_per_pair_with_what_they_imply():
    plan = JoinPlan(
        contributors=("a", "b", "c"),
        pins={},
        identity={},
        carry_demands={},
        pairings=(
            Pairing("a", "b", frozenset({"k"}), PairingKind.LOOKUP, frozenset({"n"})),
            Pairing("b", "c", frozenset({"j"}), PairingKind.BLEND),
            Pairing("c", "c", frozenset(), PairingKind.LOOKUP, frozenset({"m"})),
        ),
        carries={"a": frozenset(), "b": frozenset(), "c": frozenset()},
    )
    assert plan.pair_keys() == {
        frozenset({"a", "b"}): {"k", "n"},
        frozenset({"b", "c"}): {"j"},
        frozenset({"c"}): {"m"},
    }
    pairs = PlannedPairs({}, plan.pair_keys())
    assert pairs.permitted == plan.permitted_keys == {"k", "n", "j", "m"}
    assert pairs.between(frozenset({"a"}), frozenset({"c"})) == set()
    assert pairs.between(frozenset({"a", "c"}), frozenset({"b"})) == {"k", "n", "j"}
    assert pairs.between(frozenset({"c"}), frozenset({"b", "c"})) == {"j", "m"}


def test_planned_pairs_follow_replaced_and_added_parents():
    pairs = PlannedPairs(
        {1: frozenset({"a"}), 2: frozenset({"b"})},
        {frozenset({"a", "b"}): frozenset({"k"})},
    )
    assert pairs.rebound({1: 3}).sides == {3: {"a"}, 2: {"b"}}
    joined = pairs.joined(4, frozenset({"c"}), frozenset({"j"}))
    assert joined.sides[4] == {"c"}
    assert joined.between(frozenset({"c"}), frozenset({"a"})) == {"j"}
    assert joined.between(frozenset({"a"}), frozenset({"b"})) == {"k"}
