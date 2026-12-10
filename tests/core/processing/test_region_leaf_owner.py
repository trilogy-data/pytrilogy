"""A region with rows of its own and no domain is held by the source padding
it: its lone source (the row stream, or the rowset boundary whose body padded
it), or among several the statement's row stream (seams 82 and 83 of
`docs/query_gen_simplification_audit_2026_10.md`; seam 63 named it off the
region's `DomainKind`). That leaf holds the rows as a domain holds
its own: it and its readers extend the span, every other group holds it, and
FINAL reads it off the leaf or a reader of it."""

import pytest

from tests.core.processing.test_v4_root_partition import _MODEL, _REV, _REV_KEYS
from tests.engine.test_rowset_unread_region import FAMILY, FAMILY_MODEL
from tests.helpers.models import CUSTOMER_ACTIVITY
from tests.helpers.planning import Spy, group_scopes, plan
from tests.helpers.rows import customer_twins, executor_for, sorted_rows
from tests.join_matrix.test_shared_attribute_aggregate_matrix import FORMS, _facts
from trilogy.core import graph as nx
from trilogy.core.processing.v4_helper import group_graph
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID
from trilogy.core.processing.v4_helper.extent_ownership import elect_extent_owners
from trilogy.core.processing.v4_helper.models import ExtentOwnership, RootReason

STORE_AND_RETURNS = FORMS["shared_dimension"][0].replace(
    "{facts}", _facts("date_id", "date_id", True)
)


def _leaf(model: str, query: str, span: str):
    info, _ = plan(model, query)
    ownership = info.group_attrs[FINAL_NODE_ID].extent_ownership
    assert ownership is not None
    (owner,) = ownership.holders_of(span)
    assert not info.group_attrs[owner].extent_spans
    with pytest.MonkeyPatch.context() as patch:
        scopes = group_scopes(patch)
        executor_for(model).generate_sql(query)
    graph = info.group_graph
    built = {gid for o, gid, _ in scopes.seen if o == ownership}
    assert owner in built
    reads = scopes.reads(ownership, span)
    for gid in built:
        on_line = gid == owner or owner in nx.ancestors(graph, gid)
        assert (gid in reads) == on_line
    return info, owner


def test_a_row_stream_region_is_owned_by_the_row_stream():
    """Every store sale is a row of the stream that counts it, the dated and
    the undated alike: the region the returns keep apart is the stream's."""
    info, owner = _leaf(
        STORE_AND_RETURNS, "select year, count(ticket) as s;", "local.ticket"
    )
    assert info.group_attrs[owner].reason == RootReason.ROW_STREAM


def test_a_boundary_region_is_owned_by_the_boundary():
    _, owner = _leaf(
        _MODEL,
        "with r as select user_id, state, line_id; select r.user_id, r.line_id;",
        "r.user_id",
    )
    assert owner.startswith("grp:rowset:")


def test_a_gate_reading_the_boundary_stands_in_for_it():
    """The boundary owns its region, and the gate's aggregate over it carries
    its rows and more: FINAL reads the key off the gate, which groups the
    boundary in place, rather than off the boundary with the gate joined
    back onto it."""
    select = FAMILY + "select s.u where count(s.i) by s.u = 0;"
    executor = executor_for(FAMILY_MODEL)
    sql = executor.generate_sql(select)[-1]
    assert "JOIN" not in sql.split("SELECT")[-1]
    assert sorted_rows(executor, select) == [(3,)]


def test_a_relation_region_is_held_by_the_row_stream(monkeypatch):
    """A key an authored relation coalesces: the rowset and the statement's
    rows each pad it and meet past both. The statement's row stream holds
    the region's rows (seam 83; it was sunk where the copies met)."""
    elections: list[tuple[ExtentOwnership, dict]] = []

    def recording(*args, **kwargs):
        elections.append((elect_extent_owners(*args, **kwargs), args[1]))
        return elections[-1][0]

    monkeypatch.setattr(group_graph, "elect_extent_owners", recording)
    derived, _ = customer_twins(CUSTOMER_ACTIVITY)
    derived.generate_sql(
        "with r as select customer_id, status;"
        " select customer_id, status, r.status"
        " union join r.customer_id = customer_id where status is null;"
    )
    ownership, attrs = elections[-1]
    (holder,) = ownership.holders_of("local.customer_id")
    assert attrs[holder].reason == RootReason.ROW_STREAM


def test_the_lone_source_of_a_region_is_its_leaf(monkeypatch):
    """The rowset `r` and the users each pad the region the union keeps
    apart, and nothing else pads it: each is the lone source of its span, so
    each holds the region's rows (seam 82; both were sinks)."""
    spy = Spy(
        elect_extent_owners,
        lambda ownership, _, attrs, *args, **kwargs: (ownership, attrs),
    )
    monkeypatch.setattr(group_graph, "elect_extent_owners", spy)
    rows = sorted_rows(executor_for(_MODEL), _REV + _REV_KEYS)
    assert rows == [
        (1, 1, "ca", "acme", 5.0),
        (1, 2, "ca", "zed", 7.0),
        (2, 3, "ny", "acme", 3.0),
        (3, None, "wa", None, None),
    ]
    (ownership, attrs), *_ = [
        (o, a) for o, a in spy.seen if "r.user_id" in o.held_spans
    ]
    assert not ownership.lookups
    (rowset,), (stream,) = (
        ownership.holders_of("r.user_id"),
        ownership.holders_of("local.user_id"),
    )
    assert rowset.startswith("grp:rowset:") and not attrs[rowset].extent_spans
    assert attrs[stream].reason == RootReason.ROW_STREAM
