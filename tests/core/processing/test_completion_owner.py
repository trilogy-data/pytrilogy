"""A completion-kept span (a partial source beside one holding every member)
has no holder: its rows are the complete source's, so whatever pads it holds
every member, and no group holds it (seam 87; seam 83 had each scan pad its
own copy and every other group hold it). A lookup FINAL joins onto rows that
already hold every member makes no row of it (`ExtentOwnership.lookups`, read
as `SpanScope.unextended`) instead of completing its source."""

import random

from tests.discovery.test_global_fallback_oracle_laws import shape
from tests.engine.test_completion_lookup_owner import MODEL as NOTES
from tests.helpers.planning import Spy, plan
from tests.helpers.rows import executor_for, fetch_rows, normalize_numbers
from tests.unnest import test_unnest_filter_laws as unnest
from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.processing.v4_helper import extent_ownership, group_graph
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID
from trilogy.core.processing.v4_helper.models import ExtentOwnership, RootReason


def _holding(ownership: ExtentOwnership, graph: nx.DiGraph, span: str) -> set[str]:
    return {
        gid
        for gid in graph
        if gid != FINAL_NODE_ID and span in ownership.unread(gid, graph)
    }


def _spy(monkeypatch) -> Spy:
    spy = Spy(
        extent_ownership.elect_extent_owners,
        lambda ownership, graph, attrs, *args, **kwargs: (ownership, graph, attrs),
    )
    monkeypatch.setattr(group_graph, "elect_extent_owners", spy)
    return spy


def test_the_row_stream_an_aggregate_reads_pads_the_span_alone():
    """The orders stream and the sum reading it pad `cust_id`; the customers
    lookup FINAL joins onto them makes no row of it, and nothing holds it."""
    query = "select cust_id, note, sum(amount) as s;"
    info, _ = plan(NOTES, query)
    ownership = info.group_attrs[FINAL_NODE_ID].extent_ownership
    assert ownership is not None
    (lookup,) = ownership.lookups
    assert info.group_attrs[lookup].reason == RootReason.ENTITY
    assert ownership.lookups[lookup] == {"local.cust_id"}
    assert not _holding(ownership, info.group_graph, "local.cust_id")
    rows = fetch_rows(executor_for(NOTES), query)
    assert sorted(rows, key=str) == [(1, "vip", 5), (2, None, 9), (3, None, 1)]


def test_a_lookup_beside_a_source_makes_no_row_of_the_span(
    monkeypatch,
):
    """Under the gate, the orders stream pads `cust_id`, and the gate's
    aggregate reads it. FINAL joins the customers peel (which reads the
    aggregate) onto the gated rows: it is a lookup and makes no row of the
    span, so the notes are not completed against `customers` again."""
    spy = _spy(monkeypatch)
    span = "local.cust_id"
    rows = fetch_rows(
        executor_for(NOTES), "where sum(amount) by cust_id > 4 select note;"
    )
    assert sorted(rows, key=str) == [("vip",), (None,)]
    ((ownership, graph, attrs),) = [e for e in spy.seen if e[0].lookups]
    assert RootReason.ENTITY in {attrs[g].reason for g in ownership.lookups}
    for lookup in ownership.lookups:
        assert attrs[lookup].derivation == Derivation.ROOT
        assert set(graph.successors(lookup)) == {FINAL_NODE_ID}
        assert ownership.lookups[lookup] == {span}
    assert not _holding(ownership, graph, span)


def test_streams_nothing_reads_together_each_pad_the_span(monkeypatch):
    """The trees' row stream and the species dimension both expose `genus`,
    and neither reads the other: nothing holds it, each pads its own copy,
    and the rows hold."""
    spy = _spy(monkeypatch)
    model, query, expected, _ = shape(46)
    rows = fetch_rows(executor_for(model), query)
    assert normalize_numbers(rows) == normalize_numbers(expected)
    assert spy.seen
    for ownership, graph, _ in spy.seen:
        assert not _holding(ownership, graph, "local.genus")


def test_an_element_gate_keeps_the_trees_with_an_empty_list(monkeypatch):
    """`sightings` lacks species `enrichment` holds, so `species` is
    completion-kept. Nothing holds it: the trees' row stream pads it, and the
    count reading the row stream and the unnest of its lists does not extend
    it again. The unnest is a slice of the trees' rows (partial on
    `tree_id`), not a fact referencing the species: the gate keeps a tree its
    city passes whatever its list holds."""
    spy = _spy(monkeypatch)
    data = unnest.random_data(4)
    executor = unnest._executor("licensed", data)
    query = "select species, count(tree_id) as n where ecoregion_id > 1 or city = 'B';"
    rows = sorted(tuple(r) for r in executor.execute_text(query)[-1].fetchall())
    assert spy.seen
    for ownership, graph, _ in spy.seen:
        assert not _holding(ownership, graph, "local.species")
    passing = random.Random(4)
    _, test = unnest.predicates(passing)[3]
    assert rows == unnest.SHAPES["count_by_species"][1](unnest.kept_trees(data, test))
    assert {"elm", "oak"} <= {species for species, _ in rows}
