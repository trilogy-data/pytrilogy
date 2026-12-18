from typing import Any

import pytest

from tests.helpers.models import CUSTOMER_ACTIVITY, CUSTOMERS_DERIVED
from tests.helpers.planning import Spy
from tests.helpers.rows import customer_twins, executor_for, sorted_rows, twin_rows
from trilogy.core.models.build.environment import SpanScope
from trilogy.core.processing.nodes import (
    SelectNode,
    merge_node_joins,
    merge_node_outputs,
)
from trilogy.core.processing.nodes.base_node import StrategyNode, region_reads

_SETS = """auto up_name <- upper(name);
auto ab_up <- filter up_name where name in ('ann', 'cat');
"""


def _scans(node: StrategyNode) -> set[str]:
    own = (
        {node.datasource.name}
        if isinstance(node, SelectNode) and node.datasource is not None
        else set()
    )
    return own.union(*(_scans(parent) for parent in node.parents))


def _joined(monkeypatch: pytest.MonkeyPatch) -> Spy:
    spy = Spy(
        merge_node_joins.joined_scope,
        lambda out, scope, sides: (
            scope,
            out,
            [{c.address for c in side.output_concepts} for side in sides],
            [(region_reads(side), _scans(side)) for side in sides],
        ),
    )
    for module in (merge_node_joins, merge_node_outputs):
        monkeypatch.setattr(module, "joined_scope", spy)
    return spy


def _merges_reading(seen: list[Any], span: str) -> list[tuple[SpanScope, list]]:
    return [(out, sides) for scope, out, sides, _ in seen if span in scope.reads]


def test_a_row_stream_reads_the_holder_node_for_its_probe(
    monkeypatch: pytest.MonkeyPatch,
):
    spy = _joined(monkeypatch)
    executor = executor_for(CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY + _SETS)
    query = "select customer_id, status where up_name in ab_up"
    assert sorted_rows(executor, query) == [
        (1, "delivered"),
        (1, "in-transit"),
        (3, "in-transit"),
    ]
    merges = _merges_reading(spy.seen, "local.customer_id")
    assert merges
    assert all(
        "local.customer_id" in out.reads and "local.customer_id" not in out.held
        for out, _ in merges
    )
    probes = [
        reads
        for scope, _, sides, side_reads in spy.seen
        if "local.customer_id" in scope.reads
        for outputs, (reads, _) in zip(sides, side_reads)
        if "local.up_name" in outputs
    ]
    assert probes
    assert all("local.customer_id" in reads for reads in probes)


def test_a_row_stream_reads_the_lone_source_its_gate_counts(
    monkeypatch: pytest.MonkeyPatch,
):
    from tests.engine.test_derived_key_domain import _CITIES

    spy = _joined(monkeypatch)
    derived, materialized = customer_twins(_CITIES)
    query = (
        "select customer_id, status where count(customer_id) by * > 2 "
        "and reason is null"
    )
    assert twin_rows(derived, materialized, query) == [
        (2, "delivered"),
        (3, "in-transit"),
    ]
    cities = [
        reads
        for scope, _, _, side_reads in spy.seen
        if "local.customer_id" in scope.reads
        for reads, scans in side_reads
        if scans == {"customer_cities"}
    ]
    assert cities
    assert all("local.customer_id" in reads for reads in cities)


@pytest.mark.parametrize(
    "where, expected",
    [
        ("status is null", []),
        (
            "status = 'in-transit'",
            [
                (1, "in-transit", "delivered"),
                (1, "in-transit", "in-transit"),
                (3, "in-transit", "in-transit"),
            ],
        ),
    ],
)
def test_a_filtered_row_stream_reads_its_holder_rows(where: str, expected: list[tuple]):
    """The select-phase row stream asks what the WHERE-phase one (the holder
    of the relation's region) answered, under a WHERE: it filters the holder's
    node and scans no table again."""
    derived, materialized = customer_twins()
    query = (
        "with r as select customer_id, status;\n"
        "select customer_id, status, r.status "
        f"subset join r.customer_id = customer_id where {where};"
    )
    assert twin_rows(derived, materialized, query) == expected
    sql = derived.generate_sql(query)[-1]
    assert sql.count("JOIN") == 4, sql


def test_a_window_shares_the_fact_stream_its_group_reads(
    monkeypatch: pytest.MonkeyPatch,
):
    """`order_seq` keeps the order rows' grain, so it and `status` are read
    off one stream of orders: no merge of two fact streams is planned."""
    spy = _joined(monkeypatch)
    executor = executor_for(CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY)
    query = "select status, count(customer_id) as n where order_seq is null"
    assert sorted_rows(executor, query) == [(None, 1)]
    facts = [
        out
        for out, sides in _merges_reading(spy.seen, "local.customer_id")
        if all("local.order_id" in side for side in sides)
    ]
    assert not facts
    assert executor.generate_sql(query + ";")[-1].count("JOIN") == 1
