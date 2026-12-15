"""A region with rows of its own and no domain is held by one source (seam 83
of `docs/query_gen_simplification_audit_2026_10.md`): the exposer no other
exposer of the span is upstream of, or among several the statement's row
stream. It and its readers extend the span, and every other source holds
it. Seams 66 to 82 owned the copies several sources padded where they met."""

import pytest

from tests.engine.test_padded_null_pairing import TWO_REGIONS
from tests.helpers.models import CUSTOMER_ACTIVITY, CUSTOMERS_DERIVED
from tests.helpers.planning import GroupScopes, Spy, group_scopes
from tests.helpers.rows import sorted_rows
from trilogy import Dialects
from trilogy.core import graph as nx
from trilogy.core.processing.v4_helper import extent_ownership, group_graph_contracts
from trilogy.core.processing.v4_helper.models import (
    ExtentOwnership,
    GroupAttrs,
    RootReason,
)

Election = tuple[ExtentOwnership, nx.DiGraph, dict[str, GroupAttrs], GroupScopes]


def _elect(
    model: str, query: str, span: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[Election, list[tuple]]:
    spy = Spy(
        extent_ownership.elect_extent_owners,
        lambda ownership, graph, attrs, *args, **kwargs: (ownership, graph, attrs),
    )
    monkeypatch.setattr(group_graph_contracts, "elect_extent_owners", spy)
    scopes = group_scopes(monkeypatch)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    rows = sorted_rows(executor, query)
    (election,) = {
        id(e[0]): e
        for e in spy.seen
        if any(not e[2][g].extent_spans for g in e[0].holders_of(span))
    }.values()
    return (*election, scopes), rows


def _held_by_other_sources(span: str, election: Election) -> None:
    ownership, graph, attrs, scopes = election
    (holder,) = ownership.holders_of(span)
    assert attrs[holder].reason == RootReason.ROW_STREAM
    others = {
        g
        for g, a in attrs.items()
        if g in graph and g != holder and a.reason == RootReason.CONDITION
    }
    assert others
    assert others <= scopes.held(ownership, span)


def test_the_row_stream_holds_a_region_its_where_scan_also_reads(
    monkeypatch: pytest.MonkeyPatch,
):
    """Bucket `z` has no order (a PADDED region). The statement's rows and
    the WHERE's scan each expose it; the row stream holds it, the WHERE's
    scan pairs on solid keys, and order 100's NULL bucket keeps its own
    target apart from the orderless customer's padding."""
    election, rows = _elect(
        TWO_REGIONS,
        "select customer_id, bucket, sum(target) by bucket as t"
        " where coalesce(sum(target) by bucket, 0) = 0;",
        "local.bucket",
        monkeypatch,
    )
    assert rows == [(3, None, None)]
    _held_by_other_sources("local.bucket", election)


def test_the_row_stream_holds_a_region_a_gate_scans_apart(
    monkeypatch: pytest.MonkeyPatch,
):
    """`avg(customer_id) by *` is the WHERE's own scan, which nothing on the
    statement's row stream reads. The row stream holds the orderless
    customer; the gate's scan reads its customers on solid keys."""
    election, rows = _elect(
        CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY,
        "where customer_id >= avg(customer_id) by * and order_id is null"
        " select name, count(customer_id) as n;",
        "local.customer_id",
        monkeypatch,
    )
    assert rows == [("cat", 1)]
    _held_by_other_sources("local.customer_id", election)
