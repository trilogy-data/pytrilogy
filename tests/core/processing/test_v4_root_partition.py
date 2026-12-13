"""The root partition (`root_partition.partition_root_demand`): which root
columns are sourced together, and for which reader."""

from decimal import Decimal
from pathlib import Path

import pytest

from tests.helpers.planning import built_groups, recorded
from tests.helpers.rows import executor_for, fetch_rows
from trilogy import Dialects, Environment
from trilogy.core.exceptions import DisconnectedConceptsException
from trilogy.core.processing import plan_trace
from trilogy.core.processing.v4_helper.models import RootReason
from trilogy.core.processing.v4_helper.region_domains import DomainKind

_MODEL = """
key user_id int;
property user_id.state string;
key product_id int;
property product_id.category string;
property product_id.brand string;
property product_id.cost float;
key line_id int;
property line_id.sale_price float;

datasource users (uid: user_id, st: state)
grain (user_id)
query '''
select 1 uid, 'ca' st union all select 2 uid, 'ny' st union all select 3 uid, 'wa' st
''';

datasource products (pid: product_id, cat: category, b: brand, c: cost)
grain (product_id)
query '''
select 1 pid, 'toys' cat, 'acme' b, 1.0 c union all
select 2 pid, 'toys' cat, 'zed' b, 2.0 c union all
select 3 pid, 'books' cat, 'acme' b, 3.0 c
''';

datasource order_items (lid: line_id, uid: ~user_id, pid: product_id, price: sale_price)
grain (line_id)
query '''
select 1 lid, 1 uid, 1 pid, 5.0 price union all
select 2 lid, 1 uid, 2 pid, 7.0 price union all
select 3 lid, 2 uid, 3 pid, 3.0 price
''';
"""


# two families off one fact, and a second fact the items fan out over
_FORKED = """
key user_id int;
property user_id.region string;
key product_id int;
property product_id.brand string;
key order_id int;
property order_id.amount int;
key item_id int;
property item_id.qty int;
key warehouse_id int;
property warehouse_id.wname string;

datasource users (user_id: user_id, region: region)
grain (user_id)
query '''select 1 as user_id, 'west' as region union all select 2, 'east'
union all select 3, 'south' ''';

datasource products (product_id: product_id, brand: brand)
grain (product_id)
query '''select 10 as product_id, 'A' as brand union all select 20, 'B'
union all select 30, 'C' ''';

datasource orders (order_id: order_id, user_id: ~user_id, amount: amount)
grain (order_id)
query '''select 100 as order_id, 1 as user_id, 50 as amount union all select 101, 2, 60''';

datasource items (
    item_id: item_id, order_id: order_id, product_id: ~product_id,
    user_id: ~user_id, qty: qty,
)
grain (item_id)
query '''select 1000 as item_id, 100 as order_id, 10 as product_id, 1 as user_id, 5 as qty
union all select 1001, 100, 20, 1, 7
union all select 1002, 101, 10, 2, 11''';

datasource shipments (item_id: item_id, warehouse_id: warehouse_id)
grain (item_id, warehouse_id)
query '''select 1000 as item_id, 1 as warehouse_id union all select 1000, 2
union all select 1001, 1 union all select 1002, 2''';

datasource warehouses (warehouse_id: warehouse_id, wname: wname)
grain (warehouse_id)
query '''select 1 as warehouse_id, 'w1' as wname union all select 2, 'w2' ''';
"""

_PARTSUPP = """
key part_id int;
key supplier_id int;
property <part_id, supplier_id>.supply_cost float;
key line_id int;
property line_id.qty int;

datasource partsupp (part_id: part_id, supplier_id: supplier_id, supply_cost: supply_cost)
grain (part_id, supplier_id)
query '''select 1 as part_id, 10 as supplier_id, 1.5 as supply_cost
union all select 1, 20, 2.5 union all select 2, 10, 3.5''';

datasource lines (line_id: line_id, part_id: part_id, supplier_id: supplier_id, qty: qty)
grain (line_id)
query '''select 1000 as line_id, 1 as part_id, 10 as supplier_id, 5 as qty
union all select 1001, 1, 10, 7 union all select 1002, 1, 20, 2
union all select 1003, 2, 10, 9''';
"""

_CUSTOMERS = """
key customer_id int;
property customer_id.bal float;
property customer_id.name string;
key order_id int;
property order_id.amount int;

datasource customers (customer_id: customer_id, bal: bal, name: name)
grain (customer_id)
query '''select 1 as customer_id, 100.0 as bal, 'ann' as name
union all select 2, 300.0, 'bob' union all select 3, 500.0, 'cat' ''';

datasource orders (order_id: order_id, customer_id: customer_id, amount: amount)
grain (order_id)
query '''select 100 as order_id, 1 as customer_id, 10 as amount
union all select 101, 2, 20 union all select 102, 2, 30 union all select 103, 3, 40''';

auto avg_bal <- avg(bal) by *;
"""

_UNION = """
key cid int;
property cid.cname string;
key oid int;
property oid.ocust int;
property oid.amt float;
datasource customers (cid:cid, cname:cname) grain (cid)
  query '''select * from (values (1,'a'),(2,'b')) as t(cid, cname)''';
datasource orders (oid:oid, ocust:~ocust, amt:amt) grain (oid)
  query '''select * from (values (10,2,5.0),(11,4,7.0)) as t(oid, ocust, amt)''';
"""

_SCALAR = """
key customer_id int;
property customer_id.bal float;
key order_id int;

datasource customers (customer_id: customer_id, bal: bal)
grain (customer_id)
query '''select 1 as customer_id, 100.0 as bal union all select 2, 300.0''';

datasource orders (order_id: order_id, customer_id: ~customer_id)
grain (order_id)
query '''select 100 as order_id, 1 as customer_id''';

auto avg_bal <- avg(bal) by *;
"""


def _trace(query: str, model: str = _MODEL) -> tuple[plan_trace.PlanTrace, list[tuple]]:
    executor = executor_for(model)
    return recorded(executor, query), fetch_rows(executor, query)


def _root_reasons(trace: plan_trace.PlanTrace) -> dict[str, str | None]:
    """ROOT group id -> reason, off the last group graph of the plan."""
    graph = [s for s in trace.steps if s.phase == "group_graph"][-1].data.graph
    return {
        gid: node.get("reason")
        for gid, node in graph.nodes.items()
        if node.get("derivation") == "root"
    }


def _domains(trace: plan_trace.PlanTrace) -> dict[tuple[str, ...], str]:
    """Region spans -> where its rows come from, over every plan of the trace."""
    return {
        tuple(d.spans): d.kind
        for s in trace.steps
        if s.title == "region domains added"
        for d in s.data.domains
    }


def test_every_root_group_carries_its_reason():
    trace, _ = _trace(
        "where sum(sale_price) by user_id > 4"
        " select user_id, state, sum(sale_price) as revenue;"
    )
    reasons = _root_reasons(trace)
    assert reasons
    assert None not in reasons.values()
    assert RootReason.REGION.value in reasons.values()
    assert RootReason.ROW_STREAM.value in reasons.values()


def test_basic_input_root_is_named_apart_from_a_peel():
    path = Path(__file__).parents[2] / "modeling" / "thelook_duckdb" / "adhoc04.preql"
    env, statements = Environment(working_path=path.parent).parse(path.read_text())
    executor = Dialects.DUCK_DB.default_executor(environment=env)
    with plan_trace.recording("adhoc04") as trace:
        executor.generate_sql(statements[-1])
    reasons = _root_reasons(trace)
    inputs = [g for g, r in reasons.items() if r == RootReason.BASIC_INPUT.value]
    assert inputs == ["grp:root:root:∅:basic_input:local.id"]


def test_entity_cluster_is_peeled_onto_its_key():
    trace, rows = _trace(
        "select product_id, brand, sum(sale_price) as revenue order by product_id asc;"
    )
    assert [g for g in built_groups(trace) if ":dim:local.product_id" in g]
    assert rows == [(1, "acme", 5.0), (2, "zed", 7.0), (3, "acme", 3.0)]


@pytest.mark.parametrize(
    "model,query,expected",
    [
        (
            _MODEL,
            "select user_id, state, sum(sale_price) as revenue;",
            {("local.user_id",): DomainKind.OWN},
        ),
        (
            _MODEL,
            "with r as select user_id, state, line_id; select r.user_id, r.line_id;",
            {("local.user_id",): DomainKind.OWN, ("r.user_id",): DomainKind.BOUNDARY},
        ),
        (
            _UNION,
            "select cid, cname, sum(amt) as total union join ocust = cid;",
            {("local.ocust",): DomainKind.RELATION},
        ),
        (
            _SCALAR,
            "where bal > avg_bal and order_id is null select count(customer_id) as n;",
            {("local.customer_id",): DomainKind.PADDED},
        ),
        (
            _SCALAR,
            "where bal > avg_bal select customer_id, count(order_id) as n;",
            {("local.customer_id",): DomainKind.OWN},
        ),
    ],
)
def test_a_demanded_region_says_where_its_rows_come_from(
    model: str, query: str, expected: dict[tuple[str, ...], DomainKind]
):
    trace, _ = _trace(query, model)
    assert _domains(trace) == {k: v.value for k, v in expected.items()}


def test_families_peeled_off_two_keys_source_as_one_cluster():
    trace, rows = _trace(
        "select item_id, warehouse_id, brand, region, sum(qty) as q,"
        " sum(amount) by order_id as order_amount"
        " order by item_id asc, warehouse_id asc, brand asc;",
        _FORKED,
    )
    assert [
        g
        for g in built_groups(trace)
        if g.endswith(":dim:local.item_id|local.order_id")
    ]
    assert rows == [
        (1000, 1, "A", "west", 5, 50),
        (1000, 2, "A", "west", 5, 50),
        (1001, 1, "B", "west", 7, 50),
        (1002, 2, "A", "east", 11, 60),
        (None, None, "C", None, None, None),
        (None, None, None, "south", None, None),
    ]


def test_cluster_a_domain_carries_whole_rides_the_row_stream():
    trace, rows = _trace(
        "select item_id, order_id, brand, region, sum(qty) as q"
        " order by item_id asc, brand asc;",
        _FORKED,
    )
    assert not [g for g in built_groups(trace) if ":dim:" in g]
    assert rows == [
        (1000, 100, "A", "west", 5),
        (1001, 100, "B", "west", 7),
        (1002, 101, "A", "east", 11),
        (None, None, "C", None, None),
        (None, None, None, "south", None),
    ]


def test_condition_aggregate_at_a_composite_grain_keys_no_peel():
    trace, rows = _trace(
        "where sum(qty) by part_id, supplier_id > 5"
        " select part_id, supplier_id, supply_cost order by part_id asc;",
        _PARTSUPP,
    )
    assert not [g for g in built_groups(trace) if ":dim:" in g]
    assert rows == [(1, 10, 1.5), (2, 10, 3.5)]


@pytest.mark.parametrize(
    "query,expected",
    [
        # a filter's argument alone anchors no scan of its own
        (
            (
                "where count(order_id) by customer_id > 1 and bal > 150"
                " select customer_id, count(order_id) as n;"
            ),
            [(2, 2)],
        ),
        (
            (
                "where sum(amount) by customer_id > 15 and bal > 150"
                " select customer_id, sum(amount) as total order by customer_id asc;"
            ),
            [(2, 50), (3, 40)],
        ),
        # beside an output it rides that output's peel
        (
            (
                "where count(order_id) by customer_id > 1 and bal > 150"
                " select customer_id, name, count(order_id) as n;"
            ),
            [(2, "bob", 2)],
        ),
        # what a condition stage reads stays on the row stream its host reads
        (
            "where bal > avg_bal select customer_id, count(order_id) as n;",
            [(3, 1)],
        ),
        (
            "where bal > avg_bal select customer_id, name, bal, count(order_id) as n;",
            [(3, "cat", 500.0, 1)],
        ),
    ],
)
def test_filter_argument_fd_on_the_grouping_key(query: str, expected: list[tuple]):
    _, rows = _trace(query, _CUSTOMERS)
    assert rows == expected


def _rows(query: str, partial: bool) -> list[tuple]:
    model = _MODEL if partial else _MODEL.replace("~user_id", "user_id")
    _, rows = _trace(query, model)
    return [tuple(float(v) if isinstance(v, Decimal) else v for v in r) for r in rows]


_BY_USER = [(1, "ca", 12.0), (2, "ny", 3.0)]


@pytest.mark.parametrize("partial", [True, False])
def test_rowset_key_beside_its_own_dimension_dedups_to_the_key(partial: bool):
    """The rowset's key snapshots the FK path (`user_id.keys == {line_id}`);
    read as the merge axis it put `r.line_id` in the merge grain and the
    FINAL dedup passed the line-grain merge through (user 1 twice)."""
    rows = _rows(
        "with r as select user_id, state, line_id, sale_price;"
        " select r.user_id, r.state, sum(r.sale_price) as revenue"
        " order by r.user_id asc;",
        partial,
    )
    assert rows == _BY_USER + ([(3, "wa", None)] if partial else [])


@pytest.mark.parametrize("partial", [True, False])
def test_rowset_key_beside_a_base_dimension_pairs_on_a_declared_join(
    partial: bool,
):
    rows = _rows(
        "with r as select user_id, line_id, sale_price;"
        " select r.user_id, state, sum(r.sale_price) as revenue"
        " subset join r.user_id = user_id order by r.user_id asc;",
        partial,
    )
    assert rows == _BY_USER + ([(3, "wa", None)] if partial else [])


def test_rowset_key_beside_a_base_dimension_without_a_join():
    """A rowset handle beside a base attribute of its entity pairs only
    through a declared relation; the error names it."""
    with pytest.raises(DisconnectedConceptsException) as exc:
        _rows(
            "with r as select user_id, line_id, sale_price;"
            " select r.user_id, state, sum(r.sale_price) as revenue"
            " order by r.user_id asc;",
            True,
        )
    assert "`subset join r.user_id = user_id`" in str(exc.value)


@pytest.mark.parametrize("partial", [True, False])
def test_bare_key_beside_a_filtered_rowset_keeps_every_key(partial: bool):
    """The boundary is partial on the handle's CONTENT (`user_id`), which the
    host election read under the handle's spelling (`even.user_id`) as a
    complete binding: the filtered boundary out-hosted the users scan and the
    FINAL preserved it, dropping users 1 and 3. Under the declared subset the
    key is one axis read from the users side, so every user carries its key
    beside a NULL sale."""
    rows = _rows(
        "rowset even <- select user_id, sale_price where user_id % 2 = 0;"
        " select user_id, even.user_id, even.sale_price"
        " subset join even.user_id = user_id order by user_id asc;",
        partial,
    )
    assert rows == [(1, 1, None), (2, 2, 3.0), (3, 3, None)]


def _outer_row_streams(trace: plan_trace.PlanTrace) -> list[str]:
    step = next(
        s
        for s in trace.steps
        if s.plan == "p0" and s.title == "padded row streams split by entity"
    )
    return [
        gid
        for gid, bucket in step.data.buckets.items()
        if bucket.get("reason") == RootReason.ROW_STREAM.value
    ]


_REV = "rowset r <- select user_id, product_id, sum(sale_price) as rev;"
_REV_KEYS = (
    " union join r.user_id = user_id union join r.product_id = product_id"
    " select user_id, product_id, state, brand, r.rev"
    " order by user_id asc, product_id asc;"
)


@pytest.mark.parametrize("relation", ["union", "subset"])
def test_padded_key_stream_is_never_built(relation: str):
    """Every key the outer row stream holds pairs with one rowset whose
    padding the WHERE rejects: its rows add only rejected ones, so each key
    sources from its entity's scan (TPC-DS q64)."""
    trace, rows = _trace(
        _REV + " where r.rev > 4" + _REV_KEYS.replace("union", relation)
    )
    assert _outer_row_streams(trace) == []
    assert [g for g in built_groups(trace) if g.endswith(":dim:local.product_id")]
    assert [tuple(r) for r in rows] == [
        (1, 1, "ca", "acme", Decimal("5.0")),
        (1, 2, "ca", "zed", Decimal("7.0")),
    ]


@pytest.mark.parametrize(
    "query",
    [
        _REV + _REV_KEYS,
        _REV + " where r.rev > 4 and state = 'ca'" + _REV_KEYS,
        (
            "rowset a <- select user_id, sum(sale_price) as ra;"
            " rowset b <- select product_id, sum(sale_price) as rb;"
            " where a.ra > 4 and b.rb > 4"
            " union join a.user_id = user_id union join b.product_id = product_id"
            " select user_id, product_id, state, brand, a.ra, b.rb;"
        ),
    ],
    ids=["padding_kept", "attribute_filter", "two_rowsets"],
)
def test_padded_key_stream_kept(query: str):
    trace, _ = _trace(query)
    assert _outer_row_streams(trace)


def test_a_bridge_through_a_derived_connector_keeps_its_rows():
    """The search binds a derived connector on its join keys alone, but the
    connector's subplan returns rows at its own grain: a bridge through one
    pairs on that grain too, or user 3 gains a padded row."""
    _, rows = _trace(_REV + _REV_KEYS)
    assert [tuple(r) for r in rows] == [
        (1, 1, "ca", "acme", Decimal("5.0")),
        (1, 2, "ca", "zed", Decimal("7.0")),
        (2, 3, "ny", "acme", Decimal("3.0")),
        (3, None, "wa", None, None),
    ]


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where bal > avg_bal select customer_id, count(order_id) as n;", [(2, 0)]),
        ("where bal >= avg_bal select customer_id, order_id;", [(2, None)]),
        (
            "where bal > avg_bal and order_id is null select count(customer_id) as n;",
            [(1,)],
        ),
        ("where order_id is null select count(customer_id) as n;", [(1,)]),
        (
            "where bal > 150 and order_id is null select count(customer_id) as n;",
            [(1,)],
        ),
        ("where order_id is null select customer_id, bal;", [(2, Decimal("300.0"))]),
    ],
)
def test_an_absence_atom_precedes_the_selects_own_aggregation(
    query: str, expected: list[tuple]
):
    """`order_id is null` keeps the orderless customer; a domain would restate
    it at its join back, after `count(customer_id)` counted. Without a gate
    beside it the planner raised (seam 116)."""
    _, rows = _trace(query, _SCALAR)
    assert rows == expected
