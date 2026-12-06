"""A region domain with no bucket of its own names the group holding its rows
as its owner, as a domain group owns its spans: the row stream for a
ROW_STREAM region, the rowset boundary for a BOUNDARY one. Nothing ranks it,
and whatever reads that group may extend (seam 63 of
`docs/query_gen_simplification_audit_2026_10.md`)."""

from tests.core.processing.test_v4_root_partition import _MODEL
from tests.engine.test_rowset_unread_region import FAMILY, FAMILY_MODEL
from tests.helpers.models import CUSTOMER_ACTIVITY
from tests.helpers.planning import plan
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
    owner = ownership.holders[span]
    assert owner in ownership.leaves
    return info, ownership, owner


def test_a_row_stream_region_is_owned_by_the_row_stream():
    """Every store sale is a row of the stream that counts it, the dated and
    the undated alike: the region the returns keep apart is the stream's."""
    info, ownership, owner = _leaf(
        STORE_AND_RETURNS, "select year, count(ticket) as s;", "local.ticket"
    )
    assert info.group_attrs[owner].reason == RootReason.ROW_STREAM
    for reader in nx.descendants(info.group_graph, owner) - {FINAL_NODE_ID}:
        assert "local.ticket" in ownership.extends(reader, info.group_graph)


def test_a_boundary_region_is_owned_by_the_boundary():
    info, ownership, owner = _leaf(
        _MODEL,
        "with r as select user_id, state, line_id; select r.user_id, r.line_id;",
        "r.user_id",
    )
    assert owner.startswith("grp:rowset:")
    assert ownership.extends(owner, info.group_graph) == {"r.user_id"}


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


def test_a_relation_region_keeps_its_election(monkeypatch):
    """A key an authored relation coalesces: the union machinery builds its
    rows, and a leaf there grows the plan by the union's sides."""
    elections: list[ExtentOwnership] = []

    def recording(*args, **kwargs):
        elections.append(elect_extent_owners(*args, **kwargs))
        return elections[-1]

    monkeypatch.setattr(group_graph, "elect_extent_owners", recording)
    derived, _ = customer_twins(CUSTOMER_ACTIVITY)
    derived.generate_sql(
        "with r as select customer_id, status;"
        " select customer_id, status, r.status"
        " union join r.customer_id = customer_id where status is null;"
    )
    owned = [e for e in elections if "local.customer_id" in e.sinks]
    assert owned
    assert not any(e.leaves for e in owned)
