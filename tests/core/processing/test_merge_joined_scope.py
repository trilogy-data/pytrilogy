from typing import Any

import pytest

from tests.helpers.models import CUSTOMER_ACTIVITY, CUSTOMERS_DERIVED
from tests.helpers.planning import Spy
from tests.helpers.rows import executor_for, sorted_rows
from trilogy.core.models.build_environment import SpanScope
from trilogy.core.processing.nodes import merge_node
from trilogy.core.processing.nodes.base_node import holder_rows, region_reads

_SETS = """auto up_name <- upper(name);
auto ab_up <- filter up_name where name in ('ann', 'cat');
"""


def _joined(monkeypatch: pytest.MonkeyPatch) -> Spy:
    spy = Spy(
        merge_node.joined_scope,
        lambda out, scope, sides: (
            scope,
            out,
            [{c.address for c in side.output_concepts} for side in sides],
            [(holder_rows(side), region_reads(side)) for side in sides],
        ),
    )
    monkeypatch.setattr(merge_node, "joined_scope", spy)
    return spy


def _merges_reading(seen: list[Any], span: str) -> list[tuple[SpanScope, list]]:
    return [(out, sides) for scope, out, sides, _ in seen if span in scope.reads]


def test_a_row_stream_rescanning_the_holder_extends_its_span(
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
    rescans = [
        rows_reads
        for scope, _, sides, side_reads in spy.seen
        if "local.customer_id" in scope.reads
        for outputs, rows_reads in zip(sides, side_reads)
        if "local.up_name" in outputs
    ]
    assert rescans
    assert all(
        "local.customer_id" in rows and "local.customer_id" not in reads
        for rows, reads in rescans
    )


def test_a_merge_of_two_fact_streams_holds_the_span_its_group_reads(
    monkeypatch: pytest.MonkeyPatch,
):
    spy = _joined(monkeypatch)
    executor = executor_for(CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY)
    query = "select status, count(customer_id) as n where order_seq is null"
    assert sorted_rows(executor, query) == [(None, 1)]
    facts = [
        out
        for out, sides in _merges_reading(spy.seen, "local.customer_id")
        if all("local.order_id" in side for side in sides)
    ]
    assert facts
    assert all("local.customer_id" in out.held for out in facts)
