"""A rowset joins its reader only on the join the statement declares.

`r.status` beside `status` pairs on `r.customer_id = customer_id` alone, so
customer 1's two orders cross with the rowset's two rows, and cat (no order)
keeps her row with both statuses 'in-transit': `status` absorbs NULL, so it is
pinned to the select's row, and so it was in the rowset's body. No row has a
NULL status. Checked on the oracle twin, where `status` is derived on one model
and a column on the other.
"""

import pytest

from tests.helpers.rows import customer_twins, twin_rows
from trilogy.core.enums import Derivation
from trilogy.core.processing.v4_helper import group_graph_contracts
from trilogy.core.processing.v4_helper.join_plan_held import carryable
from trilogy.core.processing.v4_helper.models import DepthLabel, GroupAttrs
from trilogy.executor import Executor

ROWSET = "with r as select customer_id, status;\n"
PAIRED = [
    (1, "delivered", "delivered"),
    (1, "delivered", "in-transit"),
    (1, "in-transit", "delivered"),
    (1, "in-transit", "in-transit"),
    (2, "delivered", "delivered"),
    (3, "in-transit", "in-transit"),
]


@pytest.fixture(scope="module")
def twins() -> tuple[Executor, Executor]:
    return customer_twins()


SUBSET = "subset join r.customer_id = customer_id"
UNION = "union join r.customer_id = customer_id"


@pytest.mark.parametrize(
    "query, expected",
    [
        (f"select customer_id, status, r.status {SUBSET};", PAIRED),
        (f"select customer_id, status, r.status {SUBSET} where status is null;", []),
        (f"select customer_id, status, r.status {SUBSET} where r.status is null;", []),
        (f"select customer_id, r.status {SUBSET} where status is null;", []),
        (f"select customer_id, status, r.status {UNION};", PAIRED),
        (
            f"select customer_id, status, r.status {UNION} where status = 'delivered';",
            [(1, "delivered", "delivered"), (1, "delivered", "in-transit")]
            + [(2, "delivered", "delivered")],
        ),
        (f"select customer_id, status, r.status {UNION} where status is null;", []),
    ],
)
def test_rowset_pairs_on_the_declared_join_only(
    twins: tuple[Executor, Executor], query: str, expected: list[tuple]
) -> None:
    assert twin_rows(*twins, ROWSET + query) == expected


def test_union_join_keeps_the_orderless_customer_under_a_where(
    twins: tuple[Executor, Executor],
) -> None:
    query = f"select customer_id, status, r.status {UNION} where status = 'in-transit';"
    assert twin_rows(*twins, ROWSET + query) == [
        (1, "in-transit", "delivered"),
        (1, "in-transit", "in-transit"),
        (3, "in-transit", "in-transit"),
    ]


def test_subset_join_keeps_the_orderless_customer_under_a_where(
    twins: tuple[Executor, Executor],
) -> None:
    query = (
        f"select customer_id, status, r.status {SUBSET} where status = 'in-transit';"
    )
    assert twin_rows(*twins, ROWSET + query) == [
        (1, "in-transit", "delivered"),
        (1, "in-transit", "in-transit"),
        (3, "in-transit", "in-transit"),
    ]


ORDER_ROWSET = "with rs as select order_id as oid, amount as amt;\n"


@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "select customer_id, name, sum(rs.amt) as spend subset join rs.oid = order_id;",
            [(1, "ann", 30), (2, "bob", 30), (3, "cat", None)],
        ),
        (
            "select customer_id, count(rs.oid) as n subset join rs.oid = order_id;",
            [(1, 2), (2, 1), (3, 0)],
        ),
    ],
)
def test_aggregate_over_a_rowset_joined_on_its_row_key(
    twins: tuple[Executor, Executor], query: str, expected: list[tuple]
) -> None:
    assert twin_rows(*twins, ORDER_ROWSET + query) == expected


def test_declared_join_beside_a_property_of_the_superset_key(
    twins: tuple[Executor, Executor],
) -> None:
    rowset = "with rs2 as select customer_id as cid, order_id as oid; "
    query = "select name, count(rs2.oid) as n subset join rs2.cid = customer_id;"
    assert twin_rows(*twins, rowset + query) == [
        ("ann", 2),
        ("bob", 1),
        ("cat", 0),
    ]


FILTERED = "with rs2 as where amount > 15 select customer_id as cid, order_id as oid;\n"
CID_JOIN = "subset join rs2.cid = customer_id"


@pytest.mark.parametrize(
    "query, expected",
    [
        (
            f"select customer_id, name, rs2.oid {CID_JOIN};",
            [(1, "ann", 101), (2, "bob", 102), (3, "cat", None)],
        ),
        (
            f"select customer_id, count(rs2.oid) as n {CID_JOIN};",
            [(1, 1), (2, 1), (3, 0)],
        ),
        (
            f"select name, count(rs2.oid) as n {CID_JOIN};",
            [("ann", 1), ("bob", 1), ("cat", 0)],
        ),
        (
            f"select customer_id, rs2.oid {CID_JOIN} where rs2.oid is not null;",
            [(1, 101), (2, 102)],
        ),
    ],
)
def test_filtered_rowset_keeps_the_superset_rows_it_misses(
    twins: tuple[Executor, Executor], query: str, expected: list[tuple]
) -> None:
    assert twin_rows(*twins, FILTERED + query) == expected


def test_each_side_of_a_declared_join_is_asked_for_its_own_member(
    twins: tuple[Executor, Executor], monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: dict[str, set[frozenset[str]]] = {}
    refresh = group_graph_contracts._refresh_input_contracts

    def capture(group_graph_, group_edges, attrs, *args, **kwargs) -> None:
        refresh(group_graph_, group_edges, attrs, *args, **kwargs)
        for group in attrs.values():
            for contract in group.input_contracts:
                if contract.relation_keys:
                    side = attrs[contract.parent_group_id].derivation.value
                    asked.setdefault(side, set()).add(contract.relation_keys)

    monkeypatch.setattr(group_graph_contracts, "_refresh_input_contracts", capture)
    twins[0].generate_sql(
        ORDER_ROWSET
        + "select customer_id, count(rs.oid) as n subset join rs.oid = order_id;"
    )
    assert asked == {
        "rowset": {frozenset({"rs.oid"})},
        "root": {frozenset({"local.order_id"})},
    }


def test_a_member_computed_off_a_handle_is_its_rowsets_side() -> None:
    executor = customer_twins()[0]
    executor.parse_text(ORDER_ROWSET + "auto next_oid <- rs.oid + 1;")
    environment = executor.environment.materialize_for_select()
    keys = frozenset({"local.next_oid", "local.order_id"})
    rowset = GroupAttrs(
        depth_label=DepthLabel.D1,
        derivation=Derivation.ROWSET,
        boundary="rs",
        primary_members=("rs.oid",),
    )
    scan = GroupAttrs(
        depth_label=DepthLabel.D1,
        derivation=Derivation.ROOT,
        output_concepts=("local.customer_id",),
    )

    assert group_graph_contracts._edge_relation_keys(keys, rowset, environment) == {
        "local.next_oid"
    }
    assert group_graph_contracts._edge_relation_keys(keys, scan, environment) == {
        "local.order_id"
    }


def test_no_edge_is_asked_for_a_key_its_parent_cannot_carry(
    twins: tuple[Executor, Executor], monkeypatch: pytest.MonkeyPatch
) -> None:
    uncarried: list[tuple[str, frozenset[str]]] = []
    refresh = group_graph_contracts._refresh_input_contracts

    def capture(group_graph_, group_edges, attrs, demand, *rest) -> None:
        refresh(group_graph_, group_edges, attrs, demand, *rest)
        environment = demand.environment
        for group in attrs.values():
            for contract in group.input_contracts:
                pid = contract.parent_group_id
                keys = contract.preserve_keys
                held = carryable(group_graph_, attrs, pid, keys, environment)
                if held != keys:
                    uncarried.append((pid, keys - held))

    monkeypatch.setattr(group_graph_contracts, "_refresh_input_contracts", capture)
    twins[0].generate_sql(
        ORDER_ROWSET
        + "select customer_id, count(rs.oid) as n subset join rs.oid = order_id;"
    )
    assert uncarried == []
