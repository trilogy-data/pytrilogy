"""The extent election ranks nothing (seam 66 of
`docs/query_gen_simplification_audit_2026_10.md`). A span no domain, leaf,
completion or sink names is owned where its sources meet: the first exposer
reading every ROOT exposer of the span, each of which pads its own copy of the
region's rows. Where no exposer reads them all, no group owns the span and
each branch pads it."""

import pytest

from tests.engine.test_padded_null_pairing import TWO_REGIONS
from tests.helpers.models import CUSTOMER_ACTIVITY, CUSTOMERS_DERIVED
from tests.helpers.planning import Spy
from tests.helpers.rows import sorted_rows
from trilogy import Dialects
from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.processing.v4_helper import extent_ownership, group_graph
from trilogy.core.processing.v4_helper.models import (
    ExtentOwnership,
    GroupAttrs,
    RootReason,
)

Election = tuple[ExtentOwnership, nx.DiGraph, dict[str, GroupAttrs]]


def _elect(
    model: str, query: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[Election, list[tuple]]:
    spy = Spy(
        extent_ownership.elect_extent_owners,
        lambda ownership, graph, attrs, *args, **kwargs: (ownership, graph, attrs),
    )
    monkeypatch.setattr(group_graph, "elect_extent_owners", spy)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    rows = sorted_rows(executor, query)
    (election,) = {
        id(e[0]): e for e in spy.seen if e[0].sinks.keys() | e[0].unowned
    }.values()
    return election, rows


def _exposers(span: str, attrs: dict[str, GroupAttrs]) -> set[str]:
    return {
        g
        for g, a in attrs.items()
        if g != "__final__" and span in {*a.output_concepts, *a.members}
    }


def test_the_first_exposer_reading_every_source_owns_the_span(
    monkeypatch: pytest.MonkeyPatch,
):
    """Bucket `z` has no order (a PADDED region). The statement's rows and
    the WHERE's scan each pad it; the WHERE's test reads both, and the
    `sum(target) by bucket` beside it reads only the first. The test owns the
    span, so the sum pairs on solid keys and order 100's NULL bucket keeps
    its own target apart from the padding's."""
    (ownership, graph, attrs), rows = _elect(
        TWO_REGIONS,
        "select customer_id, bucket, sum(target) by bucket as t"
        " where coalesce(sum(target) by bucket, 0) = 0;",
        monkeypatch,
    )
    assert rows == [(3, None, None)]
    span = "local.bucket"
    assert span in ownership.sinks
    owner = ownership.sinks[span]
    sources = {
        g for g in _exposers(span, attrs) if attrs[g].derivation == Derivation.ROOT
    }
    assert len(sources) == 2
    assert sources <= nx.ancestors(graph, owner)
    (total,) = [
        g
        for g in _exposers(span, attrs)
        if attrs[g].derivation == Derivation.AGGREGATE
        and not attrs[g].depth_label.name.endswith("1")
    ]
    assert span not in ownership.extends(total, graph)


def test_sources_nothing_reads_together_leave_the_span_unowned(
    monkeypatch: pytest.MonkeyPatch,
):
    """`avg(customer_id) by *` is the WHERE's own scan, which nothing on the
    statement's row stream reads. The two streams each pad the orderless
    customer, so the span has no owner and neither is suppressed."""
    (ownership, graph, attrs), rows = _elect(
        CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY,
        "where customer_id >= avg(customer_id) by * and order_id is null"
        " select name, count(customer_id) as n;",
        monkeypatch,
    )
    assert rows == [("cat", 1)]
    span = "local.customer_id"
    assert span in ownership.unowned
    assert span not in ownership.spans
    reasons = {attrs[g].reason for g in _exposers(span, attrs)}
    assert {RootReason.ROW_STREAM, RootReason.CONDITION} <= reasons
    assert all(not ownership.suppressed_for(g, graph) for g in _exposers(span, attrs))
