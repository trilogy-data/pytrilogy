"""Graph-time election of `~` extension-span owners (docs/extent_ownership.md).

These assert the DECISION, not a rendered shape: which group is licensed to
manufacture a span's extension rows, and that every other group is told not to.
The row-level consequences live in tests/engine/test_duckdb_partial_key_assembly
and tests/engine/test_duckdb_partial_fk_field_report.
"""

from tests.engine.test_duckdb_partial_fk_field_report import MODEL
from tests.helpers.models import PARTIAL_PROPERTY_SOURCE, TWO_FAMILIES
from tests.helpers.planning import group_scopes, plan
from trilogy import Dialects, Environment
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID


def _ownership(model: str, query: str):
    info, _ = plan(model, query)
    return info, info.group_attrs[FINAL_NODE_ID].extent_ownership


def test_every_span_is_owned_by_its_region_domain(monkeypatch):
    """Each demanded region has a domain group of its own, and that domain is
    the span's owner and reads every domain, as FINAL does; no other group is
    built from a node reading a domain, so each is told not to manufacture
    either family."""
    query = (
        "select order_id, item_id, user_id, product_id, total_revenue,"
        " total_quantity, total_cost;"
    )
    info, ownership = _ownership(MODEL, query)
    assert ownership is not None
    assert ownership.held_spans == frozenset({"local.user_id", "local.product_id"})
    domains = {
        gid: attrs.extent_spans
        for gid, attrs in info.group_attrs.items()
        if attrs.extent_spans
    }
    assert len(domains) == 2
    for owner, spans in ownership.holders.items():
        assert domains[owner] == spans
        assert spans <= set(info.group_attrs[owner].primary_members)

    scopes = group_scopes(monkeypatch)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    executor.generate_sql(query)
    built = {gid: scope for o, gid, scope in scopes.seen if o == ownership}
    assert set(domains) < set(built)
    for gid, scope in built.items():
        assert scope.held == (frozenset() if gid in domains else ownership.held_spans)


def test_dimension_attribute_demands_its_key_span():
    """A dimension attribute in the output demands its key's extension rows,
    even though the key itself is never projected. Reading demand off the merge
    grain instead would sweep in join axes nobody asks extension rows of."""
    info, _ = plan(TWO_FAMILIES, "select state, brand;")
    assert info.keyspace.output_demanded_spans == frozenset(
        {"local.user_id", "local.product_id"}
    )


def test_span_nobody_projects_is_not_demanded():
    info, _ = plan(TWO_FAMILIES, "select order_id, total_qty;")
    assert info.keyspace.output_demanded_spans == frozenset()
    ownership = info.group_attrs[FINAL_NODE_ID].extent_ownership
    assert ownership is not None
    assert ownership.held_spans == frozenset()


def test_span_reached_only_through_joins_is_owned_by_its_domain():
    """`select state, brand` names neither key, so no bucket exposes one; the
    region domains carry the keys as hidden members and own the spans."""
    info, ownership = _ownership(TWO_FAMILIES, "select state, brand;")
    assert ownership is not None
    assert ownership.held_spans == frozenset({"local.user_id", "local.product_id"})
    for owner, spans in ownership.holders.items():
        assert info.group_attrs[owner].extent_spans == spans
        assert spans <= set(info.group_attrs[owner].carried_keys)


def test_a_base_region_completion_is_held_by_no_group():
    """`returns` completes `lines` on the base region alone: each line is a
    row of `lines`, so whatever pads the span holds every member. No group
    holds it, each source pads its own copy, and every line shows once
    (seams 71, 83, 87)."""
    query = "select order_id, item_id, ret_order;"
    info, ownership = _ownership(PARTIAL_PROPERTY_SOURCE, query)
    assert ownership is not None
    (base,) = info.keyspace.regions
    assert base.live_completes
    assert not ownership.held_spans & base.live_completes
    env = Environment()
    env.parse(PARTIAL_PROPERTY_SOURCE)
    executor = Dialects.DUCK_DB.default_executor(environment=env)
    rows = executor.execute_text(query)[-1].fetchall()
    assert sorted(tuple(r) for r in rows) == [(1, 10, 1), (2, 10, None)]
