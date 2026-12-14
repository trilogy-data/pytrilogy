"""A derived concept is a function of its keys: NULL wherever a key is absent.

Oracle is materialization invariance: storing a derivation as a column at its
grain must never change a query's rows.
"""

from dataclasses import replace

import pytest

from tests.helpers.models import (
    _CUSTOMER_BASE,
    _ORDER_ROWS,
    CUSTOMER_ACTIVITY,
    CUSTOMERS_DERIVED,
    CUSTOMERS_MATERIALIZED,
    NULLABLE_FK,
    PARTIAL_PROPERTY_SOURCE,
)
from tests.helpers.rows import (
    ExecutorCache,
    customer_twins,
    executor_for,
    plan_shape,
    sorted_rows,
    twin_rows,
    twins,
)
from tests.helpers.walk_order import WALKS, flip_walk_spelling
from trilogy.core import optimization
from trilogy.executor import Executor

_twins = ExecutorCache(twins)
_customer_twins = ExecutorCache(customer_twins)


@pytest.fixture(autouse=True, scope="module")
def _release_executors():
    yield
    _twins.close()
    _customer_twins.close()


def _labelled(label: str, *queries: str) -> list:
    return [pytest.param(query, id=f"{label}: {query}") for query in queries]


QUERIES = [
    *_labelled(
        "solid",
        "select customer_id, coalesce(sum(amount), 0) as total",
        "select customer_id, name where status = 'in-transit'",
        "select customer_id, order_id, order_rank",
        "select customer_id, activity",
        "select customer_id, status where status = 'delivered'",
        "select customer_id, status where amount > 15",
        "select customer_id, status where status is null",
        "select customer_id, status where status is null or status = 'delivered'",
        "select customer_id, status",
        "select customer_id, order_id, status",
        "select customer_id, status, count(order_id) as n",
        "select customer_id, count(status) as n_status, count(order_id) as n_orders",
        "select customer_id, undelivered",
        "select customer_id, sum(case when undelivered then 1 else 0 end) as n_undelivered",
        "select customer_id, amount_or_zero",
        "select customer_id, sum(amount_or_zero) as total",
        "select customer_id, label",
        "select customer_id, name, status, amount_or_zero, label",
        "select customer_id, status, activity",
        "select customer_id, sum(flag) as n_undelivered",
        "select customer_id, order_id, order_seq",
        "select customer_id, order_seq",
        "select customer_id, count(order_seq) as numbered",
        "select customer_id, name where order_seq = 1",
        "select customer_id, status where name = 'cat'",
        "select customer_id, status, amount where amount is null",
        "select customer_id, status, amount where amount is null or amount > 15",
    ),
    # the span is demanded only through a member it determines
    *_labelled(
        "span via a member",
        "select name, status",
    ),
    # the span is demanded only as an aggregate argument
    *_labelled(
        "span as an aggregate argument",
        "select status, count(customer_id) as customers",
    ),
    # a WHERE over an off-span column the statement does not project
    *_labelled(
        "unprojected off-span where",
        "select customer_id, status where amount is null",
    ),
    # the span is never named and the aggregate groups by a member it carries:
    # the solid stream holds that member for customers WITH an order only
    *_labelled(
        "unnamed span grouped by a carried member",
        "select name, count(status) as n",
        "select status, name, count(order_id) as n",
        "select name, label, order_seq",
    ),
    # aggregates over the region beside aggregates absent on it
    *_labelled(
        "fed beside unfed aggregates",
        "select status, count(customer_id) as c, sum(amount) as s",
        "select status, count(customer_id) as c, count(order_id) as o",
        "select status, count(name) as n",
        "select label, count(customer_id) as n",
        "select status, activity, count(customer_id) as n",
    ),
    # no output is a function of the customer: the region is not demanded, and
    # the orderless customer is not a row of the statement
    *_labelled(
        "region not demanded",
        "select order_id, status",
        "select order_id, status where name = 'ann'",
        "select order_id, order_seq where name = 'ann'",
        "select status, order_seq where customer_id = 1",
        "select order_id, status where customer_id in (1, 3)",
    ),
    # a rename of what the region carries is rendered on the domain
    *_labelled(
        "rename of a carried column",
        "select name as n2, status",
        "select customer_id as c2, status",
        "select name as n2, customer_id, count(coalesce(amount, 0)) as n",
    ),
    # a WHERE over a value the region's rows carry but no domain column holds
    # (a scalar over an aggregate by the span): its producer reads the domain
    # and the atom is restated at FINAL, over the united rows
    *_labelled(
        "where over a carried scalar",
        "select customer_id, status where activity = 'dormant'",
        "select customer_id, status where activity = 'active'",
        "select customer_id, name where activity = 'dormant'",
        "select customer_id, status, activity where activity = 'dormant'",
        "select name, status where activity = 'dormant'",
        "select customer_id, status where activity = 'dormant' or status = 'delivered'",
    ),
    # a WHERE over the span key itself: the extension row carries the
    # dimension's key, so the customer with no order passes
    *_labelled(
        "where over the span key",
        "select customer_id, status where customer_id in (2, 3)",
        "select customer_id, status where customer_id = 3",
        "select name, status where customer_id in (2, 3)",
    ),
    # the aggregate is grouped at a grain that determines the atom's input, so
    # the atom restated at FINAL rejects the rows its input would have lost
    *_labelled(
        "atom at a determining grain",
        "select customer_id, count(order_id) as n where activity = 'dormant'",
    ),
    # a filter concept is a value beside other outputs, and the statement's
    # population when it is the only output
    *_labelled(
        "filter concept",
        "select customer_id, late_name",
        "select customer_id, undelivered_customer",
        "select customer_id, big_name",
        "select name, late_name",
        "select order_id, late_name",
        "select late_name",
        "select undelivered_customer",
        "select big_name",
    ),
    # a derived null-rejection heals the `~`: the orderless customer is not a
    # row, on either model
    *_labelled(
        "derived null rejection heals",
        "select customer_id, amount_or_zero where amount_or_zero is not null",
        "select customer_id, name where undelivered",
    ),
    # a renamed group key reads the domain, and a COUNT read through the join
    # that adds the region's rows is 0 there, grouped or not
    *_labelled(
        "renamed group key",
        "select name as n2, count(status) as n",
        "select late_name, count(order_id) as n",
    ),
    # a null-accepting atom over an absent value under an aggregate the domain
    # feeds: applied on the aggregate's input, over the united rows, where the
    # padded row is NULL and a rejected order is not counted
    *_labelled(
        "null-accepting atom on a fed aggregate",
        "select customer_id, count(order_id) as n where flag = 1 or flag is null",
        "select customer_id, count(order_id) as n where status is null",
        "select customer_id, count(order_id) as n where status is null or status = 'delivered'",
        "select customer_id, sum(amount) as t where flag = 0 or flag is null",
        "select customer_id, count(order_id) as n where order_seq = 1 or order_seq is null",
        "select customer_id, count(order_id) as n where amount_or_zero > 10 or amount_or_zero is null",
        "select name, count(order_id) as n where order_seq = 1 or order_seq is null",
        "select customer_id, status, count(order_id) as n where order_seq = 1 or order_seq is null",
        "select customer_id, status, count(order_id) as n where flag = 1 or flag is null",
        "select order_id, count(customer_id) as n where order_seq = 1 or order_seq is null",
    ),
    # the aggregate is grouped by something absent on the region and counts the
    # span: the domain feeds it, so a carried atom is applied on its input
    # whatever the grain
    *_labelled(
        "carried atom on an aggregate counting the span",
        "select status, count(customer_id) as n where activity = 'dormant'",
        "select status, count(customer_id) as n where activity = 'active'",
        "select label, count(customer_id) as n where activity = 'dormant'",
        "select status, count(customer_id) as n where big_name is null",
        "select status, count(customer_id) as n where late_name is null",
    ),
    # a WHERE over an aggregate BY the span, evaluated over the region: the
    # count is 0 (and the sum NULL) for the customer with no order, tested
    # where the domain and the aggregate unite, never pushed into the
    # aggregate's HAVING or read as proving the feeder present
    *_labelled(
        "where over an aggregate by the span",
        "select customer_id, name where count(order_id) by customer_id = 0",
        "select customer_id where count(order_id) by customer_id = 0",
        "select customer_id, count(order_id) as n where count(order_id) by customer_id = 0",
        "select customer_id, name where count(order_id) by customer_id < 2",
        "select customer_id, name where count(order_id) by customer_id > 0",
        "select customer_id, name where count(order_id) by customer_id = 0 or name = 'ann'",
        "select customer_id, name where sum(amount) by customer_id is null",
        "select customer_id, name where sum(amount) by customer_id > 25",
        "select customer_id, status where count(order_id) by customer_id < 2",
        "select name, count(order_id) as n where count(order_id) by customer_id < 2",
    ),
    # a null-accepting WHERE over an absent value beside dimension-only
    # outputs: its producer reaches FINAL on its own and pairs with the
    # domain on the span the condition scan carries
    *_labelled(
        "null-accepting where beside dimensions",
        "select customer_id, name where status is null",
        "select customer_id where status is null",
        "select customer_id, name where status is null or amount > 15",
        "select customer_id, name where flag = 1 or flag is null",
    ),
    # the status stream over the solid scan keeps the ORDER grain beside the
    # span riding hidden on that scan, so it carries `amount` for the WHERE
    *_labelled(
        "status stream keeps the order grain",
        "select name, status where status is null or amount > 15",
        "select name, status where status is null or amount > 15 or amount is null",
        "select name, label where status is null or amount > 15",
    ),
    # the span is never named: the condition scan pairs with the domain on the
    # span it hides BEFORE the dedup to the output grain strips it
    *_labelled(
        "unnamed span pairs before dedup",
        "select name where status is null",
        "select name where status is null or status = 'delivered'",
        "select name where undelivered is null",
        "select name where status is null and name != 'bob'",
        "select name where count(order_id) by customer_id = 0",
        "select name, count(order_id) as n where status is null",
    ),
    # nothing demands the customer region: it is not a row of the statement,
    # so its span is never extended and no order derivation is evaluated on a
    # padding of the orderless customer
    *_labelled(
        "undemanded region is not padded",
        "select order_id, label",
        "select order_id, label where status is null",
        "select status where count(order_id) by customer_id = 0",
        "select status, sum(amount) as t where count(order_id) by customer_id = 0",
        "select status, count(order_id) as n where count(order_id) by customer_id = 0",
        "select status, sum(amount) as t where count(order_id) by customer_id < 2",
    ),
    # a bare `is null` over a column the `~` scan binds is routed off the scan
    # as a merge-level test; with no extension it is applied over the lone scan
    *_labelled(
        "bare is-null off a partial scan",
        "select label where status is null",
        "select order_id where status is null",
        "select label where undelivered is null",
    ),
    # a ROLLUP over a key the region carries: the derivation is computed on the
    # solid rows and the region's rows enter below the pass, never joined back
    # to its subtotal rows
    *_labelled(
        "rollup over a carried key",
        "select *rollup((select customer_id, count(status) as n), customer_id)",
        "select *rollup((select name, count(status) as n), name)",
        "select *rollup((select customer_id, name, count(status) as n), customer_id, name)",
        "select *rollup((select customer_id, count(label) as n, sum(flag) as f), customer_id)",
        "select *rollup((select customer_id, status, count(order_id) as n), customer_id, status)",
        "select *rollup((select name, status, count(customer_id) as n), name, status)",
        "select *rollup((select customer_id, sum(amount_or_zero) as t), customer_id)",
        "select *rollup((select customer_id as cid, coalesce(count(status), 0) as n), customer_id)",
        "select *rollup((select customer_id, count(order_id) as n where status is null), customer_id)",
        "select *rollup((select customer_id, count(order_id) as n where status is null or status = 'delivered'), customer_id)",
        "select *rollup((select customer_id, count(status) as n where name != 'ann'), customer_id)",
        "select *rollup((select name, count(order_id) as n where order_seq = 1 or order_seq is null), name)",
    ),
    # a ROLLUP over a key absent on the region whose aggregate counts it
    *_labelled(
        "rollup over an absent counted key",
        "select *rollup((select status, count(customer_id) as c, count(order_id) as o), status)",
        "select *rollup((select status, count(customer_id) as c, sum(amount) as s), status)",
        "select *rollup((select status, count(customer_id) as n where activity = 'dormant'), status)",
    ),
    # a statement-wide gate the region's rows feed
    *_labelled(
        "statement-wide gate",
        "select customer_id, status where count(customer_id) by * > 2",
        "select customer_id, label where count(customer_id) by * > 2",
        "select customer_id, flag where count(customer_id) by * > 2",
        "select customer_id, status where customer_id >= avg(customer_id) by *",
        "select customer_id, status where customer_id >= avg(customer_id) by * and status is null",
        "select customer_id, count(status) as n where count(customer_id) by * > 2",
        "select status, count(customer_id) as n where count(customer_id) by * > 2",
        "select *rollup((select customer_id, count(status) as n where count(customer_id) by * > 2), customer_id)",
        "where customer_id >= avg(customer_id) by * and status is null select name, count(customer_id) as n",
        "where customer_id >= avg(customer_id) by * and order_id is null select name, count(customer_id) as n",
    ),
    # the gate counts the domain, not the condition scan it shares with an
    # atom over the orders (which holds only the customers an order references)
    *_labelled(
        "gate counts the domain",
        "select customer_id, status where count(order_id) by * > 2 and count(customer_id) by * > 2",
        "select customer_id, status where count(customer_id) by * > 2 and activity = 'dormant'",
        "select customer_id, status where count(customer_id) by * > 2 and (amount > 15 or amount is null)",
    ),
    # a per-member atom under a ROLLUP keyed by the span is applied on the
    # pass's input: FINAL would test the subtotal rows
    *_labelled(
        "per-member atom under a span rollup",
        "select *rollup((select customer_id, count(status) as n where count(order_id) by customer_id < 2), customer_id)",
        "select *rollup((select customer_id, count(status) as n where count(order_id) by customer_id < 2 or name = 'ann'), customer_id)",
        "select *rollup((select name, count(status) as n where sum(amount) by customer_id > 25), name)",
    ),
    # a `by *` aggregate as an OUTPUT is one value beside every row: its input
    # being a row of the statement too does not source the customer apart from
    # the order columns, and its grain is no join key
    *_labelled(
        "by-star aggregate output",
        "select customer_id, status, count(customer_id) by * as total",
        "select customer_id as c2, status, count(customer_id) by * as total",
        "select upper(name) as u, status, count(name) by * as t",
        "select name as n2, status, sum(amount) by * as amt",
        "select customer_id, status, count(customer_id) by * as total, sum(amount) by * as amt",
    ),
    # a WHERE the domain applies itself: beside an aggregate the region does
    # not feed, the filtered solid stream is not the statement's population
    *_labelled(
        "where the domain applies",
        "select status, count(customer_id) as c, sum(amount) as s where name = 'cat'",
        "select status, count(customer_id) as c, sum(amount) as s where name != 'ann'",
        "select status, count(customer_id) as c, sum(amount) as s where customer_id = 3",
        "select status, count(customer_id) as c, count(order_id) as o where name = 'cat'",
        "select label, count(name) as c, max(amount) as s where name in ('cat', 'bob')",
    ),
    # a WHERE filters the statement's rows and never adds one: an aggregate of
    # its own counting the region does not make the orderless customer a row
    *_labelled(
        "where adds no row",
        "select status, count(order_id) as o where count(customer_id) by customer_id > 0",
        "select status where count(customer_id) by customer_id > 0",
        "select order_id, status where count(customer_id) by customer_id > 0",
        "select status, sum(amount) as t where count(name) by customer_id > 0",
        "select status, count(customer_id) as c where count(customer_id) by customer_id > 0",
    ),
    # an inline aggregate argument under a ROLLUP is a concept of its own, so
    # one taking a value on a padded row is computed on the solid rows before
    # the region's rows enter below the pass, at any depth of its lineage
    *_labelled(
        "inline argument under rollup",
        "select *rollup((select customer_id, sum(coalesce(amount, 0)) as t), customer_id)",
        "select *rollup((select customer_id, sum(1 + coalesce(amount, 0)) as t), customer_id)",
        "select *rollup((select customer_id, sum(amount_or_zero + 1) as t), customer_id)",
        "select *rollup((select customer_id, sum(case when undelivered then 1 else 0 end) as n), customer_id)",
        "select *rollup((select name, count(coalesce(amount, 0)) as n), name)",
        "select *rollup((select name, count(coalesce(name, 'x')) as n, sum(coalesce(amount, 0)) as t), name)",
        "select *cube((select customer_id, sum(coalesce(amount, 0)) as t, count(status) as n), customer_id)",
        "select *rollup((select customer_id as cid, sum(coalesce(amount, 0)) as t where name != 'ann'), customer_id)",
    ),
    # an argument left to render inline beside one projected below the padding
    # keeps its own row inputs
    *_labelled(
        "inline argument keeps its row inputs",
        "select customer_id, sum(double_amount) as t, count(status) as n",
        "select *rollup((select customer_id, sum(double_amount) as t, count(status) as n), customer_id)",
        "select *rollup((select customer_id, sum(amount * 2) as t, count(label) as n), customer_id)",
    ),
    # a renamed ROLLUP key renders from the pass's key, not from the column of
    # the same name computed below the pass
    *_labelled(
        "renamed rollup key",
        "select *rollup((select status as s2, sum(amount) as a, sum(amount_or_zero) as t), status)",
        "select *rollup((select status as s2, label as l2, sum(amount_or_zero) as t, sum(flag) as f), status, label)",
    ),
    # an aggregate over the region grouped by a key absent on it, as an OUTPUT
    # beside the rows: the region's rows are its NULL group, and the padded
    # row pairs with it
    *_labelled(
        "aggregate by an absent key as output",
        "select customer_id, status, count(customer_id) by status as per_status",
        "select name, label, count(name) by label as per_label, sum(amount) by label as amt",
        "select customer_id, status, count(customer_id) by status as per_status where name != 'ann'",
        "select customer_id, status, count(customer_id) by status as c, count(customer_id) by * as total",
        "select name, status, count(customer_id) by status as c, count(order_id) by customer_id as o",
    ),
    # a count of a key under a ROLLUP counts at the key's grain on every row
    # of the pass
    *_labelled(
        "key count under rollup",
        "select *rollup((select name, status, count(customer_id) as n), name, status)",
        "select *rollup((select status, count(customer_id) as c, count(order_id) as o), status)",
        "select *rollup((select undelivered, count(customer_id) as n), undelivered)",
    ),
]

# the same expression spelled inline and as a named concept
SPELLINGS = [
    ("sum(flag)", "sum(case when undelivered then 1 else 0 end)"),
    ("count(amount_or_zero)", "count(coalesce(amount, 0))"),
    (
        "max(status)",
        "max(case when delivery_date is not null then 'delivered' else 'in-transit' end)",
    ),
]


@pytest.fixture(scope="module")
def derived() -> Executor:
    return _customer_twins(CUSTOMER_ACTIVITY)[0]


@pytest.fixture(scope="module")
def materialized() -> Executor:
    return _customer_twins(CUSTOMER_ACTIVITY)[1]


@pytest.mark.parametrize("query", QUERIES)
def test_materialization_invariance(
    derived: Executor, materialized: Executor, query: str
):
    twin_rows(derived, materialized, query)


@pytest.mark.parametrize(
    "query,expected",
    [
        ("select name where undelivered is null", [("cat",)]),
        ("select customer_id, name where undelivered is null", [(3, "cat")]),
    ],
)
def test_condition_over_an_absent_value_keeps_the_orderless_customer(
    derived: Executor, materialized: Executor, query: str, expected: list
):
    assert twin_rows(derived, materialized, query) == expected


@pytest.mark.parametrize("named,inline", SPELLINGS)
def test_inline_spelling_matches_named(derived: Executor, named: str, inline: str):
    assert sorted_rows(derived, f"select customer_id, {named} as v") == sorted_rows(
        derived, f"select customer_id, {inline} as v"
    )


# A derivation PRESENT on the region (`upper(name)` reads what the customer
# carries) beside one absent there: it is the region's rows, evaluated on the
# domain and not on the solid stream it was split from (one row per order,
# fanning a consumer out), and the aggregate over it is padded, not inlined.
_CUSTOMERS = """root datasource customers (customer_id: customer_id, name: name)
grain (customer_id)
query '''
select 1 as customer_id, 'ann' as name union all
select 2, 'bob' union all
select 3, 'cat'
''';"""
_CUSTOMERS_UPPER = """property customer_id.upper_name string;
root datasource customers (customer_id: customer_id, name: name, upper_name: upper_name)
grain (customer_id)
query '''
select 1 as customer_id, 'ann' as name, 'ANN' as upper_name union all
select 2, 'bob', 'BOB' union all
select 3, 'cat', 'CAT'
''';"""
_UPPER_DERIVED = CUSTOMERS_DERIVED + "auto upper_name <- upper(name);"
_UPPER_MATERIALIZED = CUSTOMERS_MATERIALIZED.replace(_CUSTOMERS, _CUSTOMERS_UPPER)


@pytest.mark.parametrize(
    "query",
    [
        "select customer_id, upper_name, status",
        "select upper_name, status",
        "select upper_name, count(status) as n",
        "select customer_id, upper_name, count(order_id) as n",
        "select customer_id, upper_name, label",
    ],
)
def test_present_derivation_beside_an_absent_one(query: str):
    assert _CUSTOMERS in CUSTOMERS_MATERIALIZED
    twins = _twins(
        _UPPER_DERIVED + CUSTOMER_ACTIVITY, _UPPER_MATERIALIZED + CUSTOMER_ACTIVITY
    )
    rows = twin_rows(*twins, query)
    assert any("CAT" in r for r in rows)


# The twin is blind (both models pad alike): the domain pads the per-customer
# count onto the status aggregate's input, where `count = 0` renders coalesced
# and accepts the padded row, so it is not null-rejecting and never pushed below
# that join.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select status, count(customer_id) as n where count(order_id) by customer_id = 0",
            [(None, 1)],
        ),
        (
            "select status, count(customer_id) as n where count(order_id) by customer_id > 0",
            [("delivered", 2), ("in-transit", 1)],
        ),
        (
            "select customer_id, name where count(order_id) by customer_id = 0",
            [(3, "cat")],
        ),
        # count_distinct's value over an empty group is 0 too, so it zero-fills
        # exactly as count does
        (
            "select customer_id, name where count_distinct(order_id) by customer_id = 0",
            [(3, "cat")],
        ),
        (
            "select status, count(customer_id) as n where count_distinct(order_id) by customer_id = 0",
            [(None, 1)],
        ),
        # every other aggregate is NULL over an empty group, which is what the
        # padding join already leaves: nothing to coalesce
        (
            "select customer_id, name where sum(amount) by customer_id is null",
            [(3, "cat")],
        ),
    ],
)
def test_per_key_atom_under_an_aggregate_by_another_key(
    derived: Executor, query: str, expected: list[tuple]
):
    assert sorted_rows(derived, query) == expected


# Each aggregate reads the region's rows at its own grain, and neither pairs a
# name with a status: the statement's rows are the domain's.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select name, status, count(customer_id) by status as c, count(customer_id) by name as n",
            [
                ("ann", "delivered", 2, 1),
                ("ann", "in-transit", 2, 1),
                ("bob", "delivered", 2, 1),
                ("cat", "in-transit", 2, 1),
            ],
        ),
        (
            "select name, status, count(order_id) by status as c, count(order_id) by name as n",
            [
                ("ann", "delivered", 2, 2),
                ("ann", "in-transit", 1, 2),
                ("bob", "delivered", 2, 1),
                ("cat", "in-transit", 1, 0),
            ],
        ),
        (
            "select name, status, count(customer_id) by status as c, max(amount) by name as m",
            [
                ("ann", "delivered", 2, 20),
                ("ann", "in-transit", 2, 20),
                ("bob", "delivered", 2, 30),
                ("cat", "in-transit", 2, None),
            ],
        ),
    ],
)
def test_aggregates_at_disjoint_grains_pair_on_the_region_rows(
    derived: Executor, materialized: Executor, query: str, expected: list[tuple]
):
    assert twin_rows(derived, materialized, query) == expected


def test_orderless_customer_takes_the_status_fallback(derived: Executor):
    assert sorted_rows(derived, "select customer_id, status, count(order_id) as n") == [
        (1, "delivered", 1),
        (1, "in-transit", 1),
        (2, "delivered", 1),
        (3, "in-transit", 0),
    ]


# `greatest`/`least` skip a NULL argument, so on a padded row they take a value
@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "select customer_id, sum(floored) as v",
            [(1, 30), (2, 30), (3, None)],
        ),
        (
            "select customer_id, max(capped) as v",
            [(1, 20), (2, 30), (3, None)],
        ),
        (
            "select customer_id, count(floored) as v",
            [(1, 2), (2, 1), (3, 0)],
        ),
    ],
)
def test_null_skipping_function_is_absent_on_the_region(
    query: str, expected: list[tuple]
):
    executor = executor_for(
        CUSTOMERS_DERIVED
        + "auto floored <- greatest(amount, 0);\nauto capped <- least(amount, 100);"
        + CUSTOMER_ACTIVITY
    )
    assert sorted_rows(executor, query) == expected


# Aggregates are evaluated OVER a region's extended rows, which is right for
# every operator whose padded-row answer equals its empty-group answer (`count`
# is 0 both ways, `sum`/`min`/`max`/`avg` are NULL both ways). `array_agg`
# collects present values on every dialect, so the padding's NULL is no
# element and a group of nothing else is NULL like an empty one.
# The oracle cannot judge it: the materialized twin pads the same way.
ARRAY_AGG_CASES = [
    (
        "select customer_id, array_agg(amount) as amts",
        [(1, [10, 20]), (2, [30]), (3, None)],
    ),
    (
        "select customer_id, name, array_agg(amount) as amts",
        [(1, "ann", [10, 20]), (2, "bob", [30]), (3, "cat", None)],
    ),
    (
        "select customer_id, array_agg(amount) as amts, count(order_id) as n",
        [(1, [10, 20], 2), (2, [30], 1), (3, None, 0)],
    ),
    # the argument is carried on the region: the orderless customer is a real
    # element of the NULL status's group
    (
        "select status, array_agg(customer_id) as cs",
        [("delivered", [1, 2]), ("in-transit", [1]), (None, [3])],
    ),
    # under a ROLLUP it shares the pass with a derivation absent on the region
    (
        "select *rollup((select customer_id, array_agg(amount) as a, count(status) as n), customer_id)",
        [(1, [10, 20], 2), (2, [30], 1), (3, None, 0), (None, [10, 20, 30], 3)],
    ),
]


def _sorted_arrays(rows: list[tuple]) -> list[tuple]:
    return [tuple(sorted(v) if isinstance(v, list) else v for v in row) for row in rows]


@pytest.mark.parametrize("query,expected", ARRAY_AGG_CASES)
@pytest.mark.parametrize("model", ["derived", "materialized"])
def test_array_agg_over_a_region_is_empty_not_a_null_element(
    request: pytest.FixtureRequest, model: str, query: str, expected: list[tuple]
):
    executor: Executor = request.getfixturevalue(model)
    assert _sorted_arrays(sorted_rows(executor, query)) == _sorted_arrays(expected)


# The twin is blind here: a bound `amount` is a ROOT value on both models. The
# atom is applied on the aggregate's input, over the united rows: the padded
# row has no amount and no flag.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select status, count(customer_id) as n where amount > 15 or amount is null",
            [("delivered", 1), ("in-transit", 1), (None, 1)],
        ),
        (
            "select status, count(customer_id) as n where flag = 1 or flag is null",
            [("in-transit", 1), (None, 1)],
        ),
        ("select status, count(customer_id) as n where order_seq is null", [(None, 1)]),
        (
            "select customer_id, count(order_id) as n where amount > 15 or amount is null",
            [(1, 1), (2, 1), (3, 0)],
        ),
    ],
)
def test_atom_under_an_aggregate_the_domain_feeds(
    derived: Executor, materialized: Executor, query: str, expected: list[tuple]
):
    assert twin_rows(derived, materialized, query) == expected


# An existence set reading only what the region carries keeps its solid
# source: it is not the region's rows.
_EXISTENCE_SETS = """
auto ab_id <- filter customer_id where name in ('ann', 'cat');
auto ab_name <- filter name where name in ('ann', 'cat');
auto n_orders <- count(order_id) by customer_id;
"""


@pytest.mark.parametrize(
    "query,expected",
    [
        ("select customer_id, n_orders where customer_id in ab_id", [(1, 2), (3, 0)]),
        (
            "select customer_id, status where customer_id in ab_id",
            [(1, "delivered"), (1, "in-transit"), (3, "in-transit")],
        ),
        (
            "select name, status where customer_id in ab_id",
            [("ann", "delivered"), ("ann", "in-transit"), ("cat", "in-transit")],
        ),
        (
            "select customer_id, status where name in ab_name",
            [(1, "delivered"), (1, "in-transit"), (3, "in-transit")],
        ),
    ],
)
@pytest.mark.parametrize(
    "model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED], ids=["derived", "mat"]
)
def test_existence_set_over_carried_values_keeps_its_source(
    model: str, query: str, expected: list[tuple]
):
    assert (
        sorted_rows(executor_for(model + _EXISTENCE_SETS + CUSTOMER_ACTIVITY), query)
        == expected
    )


def test_a_set_pushed_below_drops_its_feeder():
    """Pushdown moves `customer_id in ab_id` into the grouped orders scan; the
    merge above it no longer reads the set, so it is no longer a parent and
    the merge folds away instead of re-projecting the scan."""
    sql = executor_for(CUSTOMERS_DERIVED + _EXISTENCE_SETS).generate_sql(
        "select customer_id, status where customer_id in ab_id;"
    )[-1]
    assert sql.count(" as (\n") == 3, sql


# An aggregate by the span beside a row-level atom over the facts: both are
# FINAL feeders of the domain, and the atom's feeder joins it on the span.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, name where count(order_id) by customer_id < 2 and undelivered",
            [],
        ),
        (
            "select customer_id, name where sum(amount) by customer_id is null and status is null",
            [],
        ),
        (
            "select customer_id, name where count(order_id) by customer_id < 2 and (status = 'in-transit' or status is null)",
            [(3, "cat")],
        ),
        (
            "select customer_id, name where sum(amount) by customer_id > 25 and (status = 'in-transit' or status is null)",
            [(1, "ann")],
        ),
    ],
)
def test_row_atom_beside_a_span_aggregate_joins_on_the_span(
    derived: Executor, materialized: Executor, query: str, expected: list[tuple]
):
    assert twin_rows(derived, materialized, query) == expected


def test_else_fires_when_the_key_is_present(derived: Executor):
    assert sorted_rows(derived, "select customer_id, activity") == [
        (1, "active"),
        (2, "active"),
        (3, "dormant"),
    ]


_PARTIAL_NULLABLE_FK = """
key customer_id int;
property customer_id.name string;
key order_id int;
property order_id.amount int;

root datasource customers (customer_id: customer_id, name: name)
grain (customer_id)
query '''select 1 as customer_id, 'ann' as name union all select 2, 'bob' union all select 3, 'cat' ''';

root datasource orders (order_id: order_id, customer_id: ~?customer_id, amount: amount)
grain (order_id)
query '''select 100 as order_id, 1 as customer_id, 5 as amount union all select 101, null, 7 union all select 102, 2, 9''';

auto big <- case when amount > 6 then 'big' else 'small' end;
auto customer_label <- coalesce(name, 'unknown');
"""


@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "select order_id, customer_label",
            [(100, "ann"), (101, "unknown"), (102, "bob"), (None, "cat")],
        ),
        (
            "select order_id, customer_label where order_id = 101",
            [(101, "unknown")],
        ),
        (
            "select order_id, customer_id where customer_id is null",
            [(101, None)],
        ),
        (
            "select customer_id, big where customer_id is null or customer_id = 3",
            [(3, "small"), (None, "big")],
        ),
        (
            "select order_id, name where name is null",
            [(101, None)],
        ),
        (
            "select customer_id, big",
            [(1, "small"), (2, "big"), (3, "small"), (None, "big")],
        ),
        (
            "select customer_label, big, count(order_id) as n",
            [
                ("ann", "small", 1),
                ("bob", "big", 1),
                ("cat", "small", 0),
                ("unknown", "big", 1),
            ],
        ),
        (
            "select customer_id, customer_label, count(order_id) as n",
            [(1, "ann", 1), (2, "bob", 1), (3, "cat", 0), (None, "unknown", 1)],
        ),
        (
            "select customer_label, count(order_id) as n",
            [("ann", 1), ("bob", 1), ("cat", 0), ("unknown", 1)],
        ),
        (
            "select customer_label, sum(amount) as t",
            [("ann", 5), ("bob", 9), ("cat", None), ("unknown", 7)],
        ),
        (
            "select customer_id, customer_label, big",
            [
                (1, "ann", "small"),
                (2, "bob", "big"),
                (3, "cat", "small"),
                (None, "unknown", "big"),
            ],
        ),
        (
            "select customer_label, big, count(order_id) as n where customer_label = 'unknown'",
            [("unknown", "big", 1)],
        ),
        (
            "select customer_label, count(order_id) as n where customer_label != 'unknown'",
            [("ann", 1), ("bob", 1), ("cat", 0)],
        ),
        (
            "select customer_id, customer_label, count(order_id) as n where count(order_id) by customer_id < 1",
            [(3, "cat", 0)],
        ),
        (
            "select customer_label, count(order_id) as n order by n desc, customer_label asc limit 2",
            [("ann", 1), ("bob", 1)],
        ),
    ],
)
def test_partial_nullable_key_null_is_a_value(query: str, expected: list[tuple]):
    """`~?`: the order with no customer holds the NULL member, which no
    customer row has; the customer with no order is the region. A domain of
    the customer's rows holds the NULL member when a derivation of what it
    carries takes a value there."""
    executor = executor_for(_PARTIAL_NULLABLE_FK)
    assert sorted_rows(executor, query) == expected


def test_nullable_key_is_a_value_not_absence():
    executor = executor_for(NULLABLE_FK)
    assert sorted_rows(executor, "select order_id, customer_label") == [
        (100, "ann"),
        (101, "unknown"),
    ]


def test_present_entity_with_an_unbound_property_still_evaluates():
    executor = executor_for(PARTIAL_PROPERTY_SOURCE)
    assert sorted_rows(executor, "select order_id, is_returned") == [
        (1, True),
        (2, False),
    ]
    assert sorted_rows(
        executor, "select order_id, bool_or(is_returned) as any_return"
    ) == [
        (1, True),
        (2, False),
    ]


@pytest.mark.parametrize(
    "query, expected",
    [
        ("select order_id, item_id, qty where rf != 5", [(1, 10, 5), (2, 10, 7)]),
        ("select order_id, item_id, rf where rf != 5", [(1, 10, 1), (2, 10, 0)]),
        ("select order_id, qty where rf = 0", [(2, 7)]),
    ],
)
def test_where_over_a_coalesce_of_a_partially_bound_property(query, expected):
    executor = executor_for(
        PARTIAL_PROPERTY_SOURCE + "auto rf <- coalesce(ret_order, 0);"
    )
    assert sorted_rows(executor, query) == expected


def test_rollup_subtotal_row_keeps_its_value(derived: Executor):
    query = "select *rollup((select customer_id, coalesce(sum(amount), 0) as total), customer_id)"
    assert sorted_rows(derived, query) == [(1, 30), (2, 30), (3, 0), (None, 60)]


# The twin is blind where both models pad alike, so the region's rows below an
# aggregate not grouped by its key are pinned by hand: `status` is NULL for the
# customer with no order under a ROLLUP, and beside a `by *` gate her row feeds.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select *rollup((select customer_id, count(status) as n), customer_id)",
            [(1, 2), (2, 1), (3, 0), (None, 3)],
        ),
        (
            "select *rollup((select customer_id, name, count(status) as n), customer_id, name)",
            [
                (1, "ann", 2),
                (1, None, 2),
                (2, "bob", 1),
                (2, None, 1),
                (3, "cat", 0),
                (3, None, 0),
                (None, None, 3),
            ],
        ),
        (
            "select *rollup((select customer_id, count(order_id) as n where status is null), customer_id)",
            [(3, 0), (None, 0)],
        ),
        (
            "select *rollup((select customer_id, count(status) as n where count(order_id) by customer_id < 2), customer_id)",
            [(2, 1), (3, 0), (None, 1)],
        ),
        (
            "select customer_id, status where count(customer_id) by * > 2",
            [(1, "delivered"), (1, "in-transit"), (2, "delivered"), (3, "in-transit")],
        ),
        (
            "select customer_id, status where count(order_id) by * > 2 and count(customer_id) by * > 2",
            [(1, "delivered"), (1, "in-transit"), (2, "delivered"), (3, "in-transit")],
        ),
        (
            "select customer_id, label where count(customer_id) by * > 2",
            [
                (1, "ann-delivered"),
                (1, "ann-in-transit"),
                (2, "bob-delivered"),
                (3, "cat-in-transit"),
            ],
        ),
        (
            "select customer_id, status where customer_id >= avg(customer_id) by * and status is null",
            [],
        ),
        (
            "where customer_id >= avg(customer_id) by * and order_id is null select name, count(customer_id) as n",
            [("cat", 1)],
        ),
        (
            "select customer_id, status, count(customer_id) by * as total",
            [
                (1, "delivered", 3),
                (1, "in-transit", 3),
                (2, "delivered", 3),
                (3, "in-transit", 3),
            ],
        ),
        (
            "select customer_id as c2, status, count(customer_id) by * as total",
            [
                (1, "delivered", 3),
                (1, "in-transit", 3),
                (2, "delivered", 3),
                (3, "in-transit", 3),
            ],
        ),
        (
            "select status, count(customer_id) as c, sum(amount) as s where name = 'cat'",
            [(None, 1, None)],
        ),
        (
            "select status, count(customer_id) as c, sum(amount) as s where name != 'ann'",
            [("delivered", 1, 30), (None, 1, None)],
        ),
        (
            "select *rollup((select customer_id, sum(coalesce(amount, 0)) as t), customer_id)",
            [(1, 30), (2, 30), (3, None), (None, 60)],
        ),
        (
            "select *rollup((select customer_id, sum(1 + coalesce(amount, 0)) as t), customer_id)",
            [(1, 32), (2, 31), (3, None), (None, 63)],
        ),
        (
            "select customer_id, sum(double_amount) as t, count(status) as n",
            [(1, 60, 2), (2, 60, 1), (3, None, 1)],
        ),
        (
            "select *rollup((select status as s2, sum(amount) as a, sum(amount_or_zero) as t), status)",
            [("delivered", 40, 40), ("in-transit", 20, 20), (None, 60, 60)],
        ),
        (
            "select customer_id, status, count(customer_id) by status as per_status",
            [
                (1, "delivered", 2),
                (1, "in-transit", 2),
                (2, "delivered", 2),
                (3, "in-transit", 2),
            ],
        ),
        (
            "select *rollup((select name, status, count(customer_id) as n), name, status)",
            [
                ("ann", "delivered", 1),
                ("ann", "in-transit", 1),
                ("ann", None, 1),
                ("bob", "delivered", 1),
                ("bob", None, 1),
                ("cat", None, 1),
                ("cat", None, 1),
                (None, None, 3),
            ],
        ),
        (
            "select *rollup((select undelivered, count(customer_id) as n), undelivered)",
            [(False, 2), (True, 1), (None, 1), (None, 3)],
        ),
    ],
)
def test_region_rows_below_an_aggregate_not_grouped_by_its_key(
    derived: Executor, materialized: Executor, query: str, expected: list[tuple]
):
    assert twin_rows(derived, materialized, query) == expected


def test_where_aggregate_over_a_region_adds_no_row(
    derived: Executor, materialized: Executor
):
    query = "select order_id, status where count(customer_id) by customer_id > 0"
    expected = [(100, "delivered"), (101, "in-transit"), (102, "delivered")]
    assert twin_rows(derived, materialized, query) == expected


_RETURNS = """
key return_id int;
root datasource returns (return_id: return_id, customer_id: ~customer_id)
grain (return_id)
query '''
select 900 as return_id, 1 as customer_id
''';
"""


# One ROLLUP pass reads one row stream, so two facts are joined below it and
# each key repeats per row of the other: a count of a key is DISTINCT there.
@pytest.mark.parametrize("model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED])
def test_counts_of_two_facts_under_one_rollup(model: str):
    executor = executor_for(model + _RETURNS + CUSTOMER_ACTIVITY)
    query = "select *rollup((select customer_id, count(order_id) as n, count(return_id) as r), customer_id)"
    assert sorted_rows(executor, query) == [
        (1, 2, 1),
        (2, 1, 0),
        (3, 0, 0),
        (None, 3, 1),
    ]


_TWO_RETURNS = """
key return_id int;
root datasource returns (return_id: return_id, customer_id: ~customer_id)
grain (return_id)
query '''
select 900 as return_id, 1 as customer_id union all select 901, 1
''';
"""


# Each fact's rows repeat per row of the other in the one pass's stream: every
# aggregate a repeated row changes reads one row per tuple of its own grain.
@pytest.mark.parametrize("model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED])
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select *rollup((select customer_id, sum(amount) as a, count(return_id) as r), customer_id)",
            [(1, 30, 2), (2, 30, 0), (3, None, 0), (None, 60, 2)],
        ),
        (
            "select *rollup((select customer_id, avg(amount) as a, count(return_id) as r), customer_id)",
            [(1, 15.0, 2), (2, 30.0, 0), (3, None, 0), (None, 20.0, 2)],
        ),
        (
            "select *rollup((select name, count(amount) as n, count(return_id) as r), name)",
            [("ann", 2, 2), ("bob", 1, 0), ("cat", 0, 0), (None, 3, 2)],
        ),
        (
            "select *rollup((select customer_id, max(amount) as m, sum(amount) as s, count(return_id) as r), customer_id)",
            [(1, 20, 30, 2), (2, 30, 30, 0), (3, None, None, 0), (None, 30, 60, 2)],
        ),
        (
            "select *rollup((select customer_id, sum(amount) as a, count(return_id) as r where name != 'bob'), customer_id)",
            [(1, 30, 2), (3, None, 0), (None, 30, 2)],
        ),
    ],
)
def test_two_facts_under_one_rollup_read_each_row_once(
    model: str, query: str, expected: list[tuple]
):
    executor = executor_for(model + _TWO_RETURNS + CUSTOMER_ACTIVITY)
    assert sorted_rows(executor, query) == expected


def _collapse_twice(*args, **kwargs):
    phases = _original_rule_plan(*args, **kwargs)
    (collapse,) = [p for p in phases if p.name == "collapse_single_parent"]
    return phases + [
        replace(collapse, name="collapse_again", depends_on=(), refires_after=())
    ]


_original_rule_plan = optimization.build_optimization_rule_plan


# Collapsing again folds the scalar into the pass's SELECT, where it re-derives
# the aggregate: it must read the pass's own rewritten one (the first-row read,
# the named argument), not the lineage the scalar holds.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select *rollup((select customer_id, sum(amount) as a, count(return_id) as r, a * 2 as a2), customer_id)",
            [(1, 30, 2, 60), (2, 30, 0, 60), (3, None, 0, None), (None, 60, 2, 120)],
        ),
        (
            "select *rollup((select customer_id, sum(coalesce(amount, 0)) as t, t + 1 as t1), customer_id)",
            [(1, 30, 31), (2, 30, 31), (3, None, None), (None, 60, 61)],
        ),
        (
            "select *rollup((select customer_id, sum(coalesce(amount, 0)) as t, count(status) as n, t * 2 as t2), customer_id)",
            [(1, 30, 2, 60), (2, 30, 1, 60), (3, None, 0, None), (None, 60, 3, 120)],
        ),
    ],
)
def test_scalar_folded_into_pass_reads_its_rewritten_aggregate(
    monkeypatch, query: str, expected: list[tuple]
):
    monkeypatch.setattr(optimization, "build_optimization_rule_plan", _collapse_twice)
    executor = executor_for(CUSTOMERS_DERIVED + _TWO_RETURNS + CUSTOMER_ACTIVITY)
    assert sorted_rows(executor, query) == expected


# A second fact binding the span names another key path to it, so the concept
# graph's FD no longer says the order determines its customer; the model's
# does, and the row stream keeps carrying the span its region joins back on.
@pytest.mark.parametrize("model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED])
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, status, sum(amount) by status as s",
            [
                (1, "delivered", 40),
                (1, "in-transit", 20),
                (2, "delivered", 40),
                (3, "in-transit", 20),
            ],
        ),
        (
            "select customer_id, status, count(customer_id) by status as per_status",
            [
                (1, "delivered", 2),
                (1, "in-transit", 2),
                (2, "delivered", 2),
                (3, "in-transit", 2),
            ],
        ),
        (
            "select name, status, count(order_id) as n",
            [
                ("ann", "delivered", 1),
                ("ann", "in-transit", 1),
                ("bob", "delivered", 1),
                ("cat", "in-transit", 0),
            ],
        ),
    ],
)
def test_second_fact_binding_the_span_keeps_the_rows_paired(
    model: str, query: str, expected: list[tuple]
):
    assert (
        sorted_rows(executor_for(model + _RETURNS + CUSTOMER_ACTIVITY), query)
        == expected
    )


def test_rollup_by_an_absent_key_counts_the_region(
    derived: Executor, materialized: Executor
):
    query = "select *rollup((select status, count(customer_id) as c, sum(amount) as s), status)"
    for executor in (derived, materialized):
        assert sorted_rows(executor, query)[:3] == [
            ("delivered", 2, 40),
            ("in-transit", 1, 20),
            (None, 1, None),
        ]


# An OPTIONAL entity: `returns` is looked up through its `~` bound (order, item)
# and brings a further key. A line with no return has no `return_id` entity, so
# a derivation keyed on it is NULL there, not its COALESCE default.
_LINES = """
key order_id int;
key item_id int;
key return_id int;
properties <order_id, item_id> (qty int);
property return_id.reason string?;

root datasource lines (o: order_id, i: item_id, q: qty)
grain (order_id, item_id)
query '''select 1 as o, 10 as i, 5 as q union all select 2, 10, 7 union all select 3, 11, 9''';
"""

_OPTIONAL_DERIVED = _LINES + """
root datasource returns (o: ~order_id, i: ~item_id, r: return_id, reason: reason)
grain (return_id)
query '''select 1 as o, 10 as i, 900 as r, 'broken' as reason union all select 3, 11, 901, null''';

auto reason_label <- coalesce(reason, 'none');
"""

_OPTIONAL_MATERIALIZED = _LINES + """
auto reason_label <- coalesce(reason, 'none');

root datasource returns (
    o: ~order_id, i: ~item_id, r: return_id, reason: reason, rl: reason_label,
)
grain (return_id)
query '''select 1 as o, 10 as i, 900 as r, 'broken' as reason, 'broken' as rl
union all select 3, 11, 901, null, 'none' ''';
"""


# `reason_label` absorbs NULL, so it takes its fallback on a line with no return
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select order_id, item_id, reason_label",
            [(1, 10, "broken"), (2, 10, "none"), (3, 11, "none")],
        ),
        ("select order_id, reason_label", [(1, "broken"), (2, "none"), (3, "none")]),
        (
            "select item_id, qty, reason_label",
            [(10, 5, "broken"), (10, 7, "none"), (11, 9, "none")],
        ),
        (
            "select order_id, item_id, qty, return_id, reason_label",
            [
                (1, 10, 5, 900, "broken"),
                (2, 10, 7, None, "none"),
                (3, 11, 9, 901, "none"),
            ],
        ),
        ("select order_id, count(reason_label) as n", [(1, 1), (2, 1), (3, 1)]),
    ],
)
def test_optional_entity_fallback_fires_on_rows_without_it(
    query: str, expected: list[tuple]
):
    twins = _twins(_OPTIONAL_DERIVED, _OPTIONAL_MATERIALIZED)
    assert twin_rows(*twins, query) == expected


def test_optional_entity_solid_stream_reads_returns_alone():
    """The solid stream beside the `{order, item}` domain is `returns` by
    itself: re-sourced at FINAL under its group's own scope, it does not
    complete its `~` keys with `lines`, which the domain already holds."""
    _, materialized = _twins(_OPTIONAL_DERIVED, _OPTIONAL_MATERIALIZED)
    sql = materialized.generate_sql(
        "select order_id, item_id, qty, return_id, reason_label;"
    )[-1]
    assert sql.count('as "lines"') == 1
    assert "FULL JOIN" not in sql


_COMPLETION_BESIDE_DOMAIN = """
key customer_id int;
property customer_id.name string;
key order_id int;
key item_id int;
properties <order_id, item_id> (qty int, ret_order int?);
auto is_returned <- ret_order is not null;

root datasource customers (customer_id: customer_id, name: name)
grain (customer_id)
query '''select 1 as customer_id, 'ann' as name union all select 2, 'bob' union all select 3, 'cat' ''';

root datasource orders (order_id: order_id, customer_id: ~customer_id)
grain (order_id)
query '''select 1 as order_id, 1 as customer_id union all select 2, 2''';

root datasource lines (o: order_id, i: item_id, q: qty)
grain (order_id, item_id)
query '''select 1 as o, 10 as i, 5 as q union all select 2, 10, 7 union all select 2, 11, 1''';

root datasource returns (o: ~order_id, i: ~item_id, ro: ret_order)
grain (order_id, item_id)
query '''select 1 as o, 10 as i, 1 as ro''';
"""


@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "select customer_id, name, order_id, item_id, is_returned",
            [
                (1, "ann", 1, 10, True),
                (2, "bob", 2, 10, False),
                (2, "bob", 2, 11, False),
                (3, "cat", None, None, None),
            ],
        ),
        (
            "select name, order_id, item_id, ret_order",
            [
                ("ann", 1, 10, 1),
                ("bob", 2, 10, None),
                ("bob", 2, 11, None),
                ("cat", None, None, None),
            ],
        ),
    ],
)
@pytest.mark.parametrize("walk", WALKS)
def test_completion_keeps_its_padding_beside_a_domain_on_its_span(
    monkeypatch: pytest.MonkeyPatch, walk: str, query: str, expected: list[tuple]
):
    """`order_id` keeps the unordered customer out of the base region AND is a
    span `returns` completes `lines` on: the customer domain owning it must not
    turn `lines LEFT JOIN returns` into an INNER join. Walked returns first,
    returns meets orders only through lines."""
    flip_walk_spelling(monkeypatch, walk)
    executor = executor_for(_COMPLETION_BESIDE_DOMAIN)
    assert sorted_rows(executor, query) == expected


_FILTERED_SET = CUSTOMERS_DERIVED + """auto up_name <- upper(name);
auto ab_up <- filter up_name where name in ('ann', 'cat');
"""


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, status where up_name in ab_up",
            [(1, "delivered"), (1, "in-transit"), (3, "in-transit")],
        ),
        ("select customer_id where up_name in ab_up", [(1,), (3,)]),
        ("select customer_id, name where up_name not in ab_up", [(2, "bob")]),
    ],
)
def test_membership_set_sourced_beside_its_probe(query: str, expected: list[tuple]):
    """The set and the probe come from one CTE: the subselect reads it under its
    own alias, or the probe binds to the subselect's rows and is always true."""
    assert (
        sorted_rows(executor_for(_FILTERED_SET + CUSTOMER_ACTIVITY), query) == expected
    )


_NULL_NAMED = _FILTERED_SET.replace(
    "select 3, 'cat'", "select 3, 'cat' union all select 5, null"
)


@pytest.mark.parametrize(
    "query,expected",
    [
        ("select customer_id where up_name in ab_up", [(1,), (3,)]),
        (
            "select customer_id, status where up_name in ab_up",
            [(1, "delivered"), (1, "in-transit"), (3, "in-transit")],
        ),
        (
            "select customer_id, name where up_name not in ab_up",
            [(2, "bob"), (5, None)],
        ),
        (
            "select customer_id, status where up_name not in ab_up",
            [(2, "delivered"), (5, "in-transit")],
        ),
    ],
)
def test_null_probe_is_not_a_member_of_a_filtered_set(
    query: str, expected: list[tuple]
):
    """The set holds the filter's rows only, never the NULL its CASE leaves on
    a rejected row, so a NULL probe is not a member."""
    assert sorted_rows(executor_for(_NULL_NAMED + CUSTOMER_ACTIVITY), query) == expected


# A domain-fed aggregate beside one it cannot feed: the atom is applied on each
# aggregate's input, and `status` is never evaluated on a padded row.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select status, count(customer_id) as n, sum(amount) as s where activity = 'dormant'",
            [(None, 1, None)],
        ),
        (
            "select status, count(customer_id) as n, count(order_id) as o, sum(amount) as s where activity = 'dormant'",
            [(None, 1, 0, None)],
        ),
        (
            "select status, count(customer_id) as n, sum(amount) as s where activity = 'active'",
            [("delivered", 2, 40), ("in-transit", 1, 20)],
        ),
    ],
)
@pytest.mark.parametrize("model", ["derived", "materialized"])
def test_unfed_aggregate_beside_a_fed_one_takes_the_atom(
    request: pytest.FixtureRequest, model: str, query: str, expected: list[tuple]
):
    executor: Executor = request.getfixturevalue(model)
    assert sorted_rows(executor, query) == expected


# `upper(name)` reads only what the domain carries: its input is the domain,
# not a fresh customer scan INNER-joined to the solid stream.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select upper_name, status, count(customer_id) as n where activity = 'dormant'",
            [("CAT", "in-transit", 1)],
        ),
        (
            "select upper_name, status, count(order_id) as n where activity = 'dormant'",
            [("CAT", "in-transit", 0)],
        ),
        (
            "select upper_name, count(customer_id) as n, sum(amount) as s where activity = 'dormant'",
            [("CAT", 1, None)],
        ),
    ],
)
@pytest.mark.parametrize(
    "model", [_UPPER_DERIVED, _UPPER_MATERIALIZED], ids=["derived", "mat"]
)
def test_present_derivation_reads_a_filtered_domain(
    model: str, query: str, expected: list[tuple]
):
    assert sorted_rows(executor_for(model + CUSTOMER_ACTIVITY), query) == expected


# A dimension keyed on its own entity (`city` by `city_id`) and a second `~`
# fact on the customer.
_CITIES = """
key city_id int;
property city_id.city string;
property customer_id.city_id int;
key return_id int;
property return_id.reason string?;

root datasource customer_cities (customer_id: customer_id, city_id: city_id)
grain (customer_id)
query '''select 1 as customer_id, 10 as city_id union all select 2, 10 union all select 3, 20''';

root datasource cities (city_id: city_id, city: city)
grain (city_id)
query '''select 10 as city_id, 'x' as city union all select 20, 'y' ''';

root datasource returns (return_id: return_id, customer_id: ~customer_id, reason: reason)
grain (return_id)
query '''select 500 as return_id, 1 as customer_id, 'broken' as reason''';
"""


@pytest.fixture(scope="module")
def derived_cities() -> Executor:
    return _customer_twins(_CITIES)[0]


@pytest.fixture(scope="module")
def materialized_cities() -> Executor:
    return _customer_twins(_CITIES)[1]


# A WHERE no region domain can restate (a total the region's rows feed) or a
# rollup over the span reads the region's rows below every derivation: a
# NULL-absorbing one takes its fallback on the select's row (grain pin), any
# other, and every one under a rollup, is NULL there by the key-domain rule.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, status where count(customer_id) by * > 2",
            [(1, "delivered"), (1, "in-transit"), (2, "delivered"), (3, "in-transit")],
        ),
        (
            "select customer_id, label where count(customer_id) by * > 2",
            [
                (1, "ann-delivered"),
                (1, "ann-in-transit"),
                (2, "bob-delivered"),
                (3, "cat-in-transit"),
            ],
        ),
        (
            "select customer_id, status, flag where count(customer_id) by * > 2",
            [
                (1, "delivered", 0),
                (1, "in-transit", 1),
                (2, "delivered", 0),
                (3, "in-transit", 1),
            ],
        ),
        (
            "select customer_id, amount_or_zero where count(customer_id) by * > 2",
            [(1, 10), (1, 20), (2, 30), (3, 0)],
        ),
        (
            "select customer_id, order_seq where count(customer_id) by * > 2",
            [(1, 1), (1, 2), (2, 1), (3, None)],
        ),
        (
            "select customer_id, status where count(customer_id) by * > 2 and undelivered is null",
            [(3, "in-transit")],
        ),
        (
            "select customer_id, name where count(customer_id) by * > 2 and name = 'zed'",
            [],
        ),
        (
            "select customer_id, status where count(customer_id) by * > 2 and coalesce(flag, 1) = 1",
            [(1, "in-transit"), (3, "in-transit")],
        ),
        (
            "select customer_id, status where count(customer_id) by * > 2 and reason is null",
            [(2, "delivered"), (3, "in-transit")],
        ),
        (
            "select customer_id, label where customer_id >= avg(customer_id) by *",
            [(2, "bob-delivered"), (3, "cat-in-transit")],
        ),
        (
            "select *rollup((select customer_id, count(status) as n), customer_id)",
            [(1, 2), (2, 1), (3, 0), (None, 3)],
        ),
        (
            "select *rollup((select customer_id, sum(flag) as n), customer_id)",
            [(1, 1), (2, 0), (3, None), (None, 1)],
        ),
        (
            "select *rollup((select customer_id, max(label) as ml), customer_id)",
            [
                (1, "ann-in-transit"),
                (2, "bob-delivered"),
                (3, None),
                (None, "bob-delivered"),
            ],
        ),
        (
            "select *rollup((select customer_id, max(order_seq) as m), customer_id)",
            [(1, 2), (2, 1), (3, None), (None, 2)],
        ),
        (
            "select *rollup((select customer_id, count(order_id) as n where status is null or status = 'delivered'), customer_id)",
            [(1, 1), (2, 1), (3, 0), (None, 2)],
        ),
    ],
)
def test_padded_region_derivation_is_null_on_padding(
    derived_cities: Executor,
    materialized_cities: Executor,
    query: str,
    expected: list[tuple],
):
    assert twin_rows(derived_cities, materialized_cities, query) == expected


# `city` is a ROOT group key: it crosses no aggregate, so the per-customer
# count restates where the domain's rows join back, and `reason is null` is
# not pushed into the returns scan.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select city, count(customer_id) as n where count(order_id) by customer_id = 0 and reason is null",
            [("y", 1)],
        ),
        (
            "select city, name where count(order_id) by customer_id = 0 and reason is null",
            [("y", "cat")],
        ),
    ],
)
@pytest.mark.parametrize(
    "model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED], ids=["derived", "mat"]
)
def test_root_group_key_keyed_off_the_span(
    model: str, query: str, expected: list[tuple]
):
    assert (
        sorted_rows(executor_for(model + _CITIES + CUSTOMER_ACTIVITY), query)
        == expected
    )


# A statement-wide gate (`count(order_id) by *`) has one value for every row,
# the region's included: the per-customer count is not a HAVING on the orders
# scan, and `status` is not evaluated on the padded row.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select name where count(order_id) by customer_id = 0 and count(order_id) by * > 0",
            [("cat",)],
        ),
        (
            "select name where count(order_id) by customer_id = 0 and count(order_id) by * > 5",
            [],
        ),
        (
            "select status, count(customer_id) as n where count(order_id) by * > 0",
            [("delivered", 2), ("in-transit", 1), (None, 1)],
        ),
        (
            "select customer_id, count(order_id) as n where count(order_id) by * > 0 and count(order_id) by customer_id < 2",
            [(2, 1), (3, 0)],
        ),
    ],
)
@pytest.mark.parametrize("model", ["derived", "materialized"])
def test_statement_wide_gate_beside_a_region(
    request: pytest.FixtureRequest, model: str, query: str, expected: list[tuple]
):
    executor: Executor = request.getfixturevalue(model)
    assert sorted_rows(executor, query) == expected


# An alias a past statement left in the environment names the key's class
# (`c2` sorts first) but no table binds it: the keyspace spells the key as
# its tables do, so the plan does not depend on what ran before.
@pytest.mark.parametrize("alias", ["c2", "zz"])
def test_plan_ignores_an_unrelated_alias(alias: str):
    query = (
        "select customer_id, count(order_id) as n where count(order_id) by * > 0"
        " and count(order_id) by customer_id < 2;"
    )
    executor = executor_for(CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY)
    fresh = executor.generate_sql(query)[-1]
    executor.execute_text(f"select customer_id as {alias};")
    assert executor.generate_sql(query)[-1] == fresh
    executor.close()


# An aggregate by a column the domain carries (`city`) read by a WHERE pairs
# with the domain on that column at FINAL: the domain exposes it, and the
# sole contributor is filtered before its dedup strips it.
@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select name where count(order_id) by city = 0 and count(order_id) by customer_id = 0",
            [("cat",)],
        ),
        (
            "select name where count(customer_id) by city = 1 and count(order_id) by customer_id = 0",
            [("cat",)],
        ),
        ("select name where count(order_id) by city = 0", [("cat",)]),
        ("select name where count(customer_id) by city = 2", [("ann",), ("bob",)]),
        (
            "select city, name where count(order_id) by city = 0",
            [("y", "cat")],
        ),
    ],
)
@pytest.mark.parametrize(
    "model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED], ids=["derived", "mat"]
)
def test_aggregate_by_a_carried_column_pairs_on_it(
    model: str, query: str, expected: list[tuple]
):
    assert (
        sorted_rows(executor_for(model + _CITIES + CUSTOMER_ACTIVITY), query)
        == expected
    )


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, status where sum(amount) by status > 15 or status is null",
            [(1, "delivered"), (1, "in-transit"), (2, "delivered"), (3, "in-transit")],
        ),
        (
            "select customer_id, status where coalesce(sum(amount) by status, 0) = 0",
            [],
        ),
        (
            "select customer_id, status where count(order_id) by status > 1 or status is null",
            [(1, "delivered"), (2, "delivered")],
        ),
        (
            "select customer_id, name where sum(amount) by status > 25 or status is null",
            [(1, "ann"), (2, "bob")],
        ),
        (
            "select customer_id, name where coalesce(sum(amount) by status, 0) < 25",
            [(1, "ann"), (3, "cat")],
        ),
        (
            "select customer_id, label where sum(amount) by status > 25 or status is null",
            [(1, "ann-delivered"), (2, "bob-delivered")],
        ),
        (
            "select customer_id, status where sum(amount) by status > 15",
            [(1, "delivered"), (1, "in-transit"), (2, "delivered"), (3, "in-transit")],
        ),
        (
            "select customer_id, name where sum(amount) by status < 25 or status is null",
            [(1, "ann"), (3, "cat")],
        ),
        (
            "select customer_id where sum(amount) by status < 25 or status is null",
            [(1,), (3,)],
        ),
        (
            "select customer_id, amount where sum(amount) by status > 25 or status is null",
            [(1, 10), (2, 30)],
        ),
        (
            "select customer_id, flag where sum(amount) by status > 15 or status is null",
            [(1, 0), (1, 1), (2, 0), (3, 1)],
        ),
        (
            "select customer_id, label, status where sum(amount) by status > 25 or status is null",
            [
                (1, "ann-delivered", "delivered"),
                (2, "bob-delivered", "delivered"),
            ],
        ),
    ],
)
@pytest.mark.parametrize("model", ["derived", "materialized"])
def test_null_accepting_atom_keeps_the_padded_row(
    request: pytest.FixtureRequest, model: str, query: str, expected: list[tuple]
):
    executor: Executor = request.getfixturevalue(model)
    assert sorted_rows(executor, query) == expected


# A `?` store beside the `~` customer region: an order with no store is a REAL
# row (`unknown`); the orderless customer has no store entity, and the
# `coalesce` takes its fallback on her row too.
_NULLABLE_STORE = """
key customer_id int;
property customer_id.name string;
key store_id int;
property store_id.store_name string;
key order_id int;
property order_id.delivery_date date?;
property order_id.amount int;

root datasource customers (customer_id: customer_id, name: name)
grain (customer_id)
query '''select 1 as customer_id, 'ann' as name union all select 2, 'bob' union all select 3, 'cat' ''';

root datasource stores (store_id: store_id, store_name: store_name)
grain (store_id)
query '''select 7 as store_id, 'main' as store_name''';

root datasource orders (
    order_id: order_id, customer_id: ~customer_id, store_id: ?store_id,
    delivery_date: delivery_date, amount: amount,
)
grain (order_id)
query '''
select 100 as order_id, 1 as customer_id, 7 as store_id, date '2026-01-01' as delivery_date, 10 as amount union all
select 101, 1, null, null, 20 union all
select 102, 2, 7, date '2026-01-02', 30
''';

auto status <- case when delivery_date is not null then 'delivered' else 'in-transit' end;
auto store_label <- coalesce(store_name, 'unknown');
"""


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, store_label where sum(amount) by status > 15 or status is null",
            [(1, "main"), (1, "unknown"), (2, "main"), (3, "unknown")],
        ),
        (
            "select customer_id, store_label, status where sum(amount) by status > 15 or status is null",
            [
                (1, "main", "delivered"),
                (1, "unknown", "in-transit"),
                (2, "main", "delivered"),
                (3, "unknown", "in-transit"),
            ],
        ),
        (
            "select customer_id, status, store_label where coalesce(sum(amount) by status, 0) < 25",
            [(1, "in-transit", "unknown"), (3, "in-transit", "unknown")],
        ),
    ],
)
def test_nullable_key_beside_a_region_domain(query: str, expected: list[tuple]):
    executor = executor_for(_NULLABLE_STORE)
    assert sorted_rows(executor, query) == expected


def test_having_on_a_passed_through_key_beside_an_aggregate(derived: Executor):
    assert sorted_rows(
        derived,
        "select customer_id, count(order_id) as n having n = 0 or customer_id = 1",
    ) == [(1, 2), (3, 0)]


_UNION_ORDERS = """
key customer_id int;
key order_id int;
property order_id.amount int;
property order_id.year int;
root datasource customers (customer_id: customer_id) grain (customer_id)
query '''select 1 as customer_id union all select 2 union all select 3''';
datasource orders_old (order_id: order_id, customer_id: ~customer_id, amount: amount, year: year)
grain (order_id)
complete where year <= 2020
query '''select 100 as order_id, 1 as customer_id, 5 as amount, 2019 as year''';
datasource orders_new (order_id: order_id, customer_id: ~customer_id, amount: amount, year: year)
grain (order_id)
complete where year > 2020
query '''select 101 as order_id, 2 as customer_id, 9 as amount, 2022 as year''';
auto big <- case when amount > 6 then 'big' else 'small' end;
"""


@pytest.mark.parametrize(
    "query, expected",
    [
        ("select customer_id, max(big) as b", [(1, "small"), (2, "big"), (3, "small")]),
        ("select customer_id, count(big) as b", [(1, 1), (2, 1), (3, 1)]),
    ],
)
def test_named_argument_over_a_union_source_is_solid(query: str, expected: list[tuple]):
    executor = executor_for(_UNION_ORDERS)
    assert sorted_rows(executor, query) == expected


_TWO_SPANS = """
key customer_id int;
key product_id int;
key order_id int;
root datasource customers (customer_id: customer_id) grain (customer_id)
query '''select 1 as customer_id union all select 2 union all select 3''';
root datasource products (product_id: product_id) grain (product_id)
query '''select 10 as product_id union all select 11 union all select 12''';
root datasource orders (order_id: order_id, customer_id: ~customer_id, product_id: ~product_id)
grain (order_id)
query '''select 100 as order_id, 1 as customer_id, 10 as product_id
union all select 101, 1, 11 union all select 102, 2, 10''';
"""


def test_counting_a_second_span_demands_its_region():
    """`count(product_id)` counts the product no order references, under a
    customer it has none of."""
    executor = executor_for(_TWO_SPANS)
    assert sorted_rows(
        executor,
        "select customer_id, count(order_id) as n, count(product_id) as np",
    ) == [(1, 2, 2), (2, 1, 1), (3, 0, 0), (None, 0, 1)]


_PSTATUS = "auto pstatus <- case when amount > 15 then 'big' end;\n"


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, pstatus, sum(amount) by pstatus as s",
            [(1, "big", 50), (1, None, 10), (2, "big", 50), (3, None, None)],
        ),
        (
            "select customer_id, pstatus where coalesce(sum(amount) by pstatus, 0) = 0",
            [(3, None)],
        ),
        (
            "select customer_id, pstatus, sum(amount) by pstatus as s, count(customer_id) by pstatus as n",
            [
                (1, "big", 50, 2),
                (1, None, 10, 2),
                (2, "big", 50, 2),
                (3, None, None, 2),
            ],
        ),
    ],
)
def test_padded_null_is_not_the_value_null_group(query: str, expected: list[tuple]):
    assert twin_rows(*_customer_twins(_PSTATUS), query) == expected


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, status where count(customer_id) by status = 1",
            [],
        ),
        (
            "select customer_id where count(customer_id) by status = 1",
            [],
        ),
        (
            "select name, status where count(customer_id) by status = 1",
            [],
        ),
        (
            "select customer_id, status, count(customer_id) by status as c where count(customer_id) by status = 1",
            [],
        ),
    ],
)
def test_where_aggregate_counting_the_region_by_an_absent_key(
    derived: Executor, materialized: Executor, query: str, expected: list[tuple]
):
    assert twin_rows(derived, materialized, query) == expected


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            "select customer_id, status, count(customer_id) by status as n where coalesce(sum(amount) by customer_id, 0) != 30 or customer_id = 2",
            [(2, "delivered", 1), (3, "in-transit", 1)],
        ),
        (
            "select customer_id, status, count(customer_id) by status as n where coalesce(sum(amount) by customer_id, 0) != 30",
            [(3, "in-transit", 1)],
        ),
        (
            "select name, status, count(customer_id) by status as n where coalesce(sum(amount) by customer_id, 0) != 30 or customer_id = 2",
            [("bob", "delivered", 1), ("cat", "in-transit", 1)],
        ),
        (
            "select customer_id, pstatus, count(customer_id) by pstatus as n where coalesce(sum(amount) by pstatus, 0) = 0",
            [(3, None, 1)],
        ),
        # `s` restates the WHERE's own aggregate, so it is computed once over
        # the solid rows and joins the padded stream on `pstatus`: cat's padded
        # NULL is not order 100's value-NULL group, and `s` is NULL on her row
        # as it is without the WHERE (`test_padded_null_is_not_the_value_null_group`)
        (
            "select customer_id, pstatus, count(customer_id) by pstatus as n, sum(amount) by pstatus as s where coalesce(sum(amount) by pstatus, 0) = 0",
            [(3, None, 1, None)],
        ),
    ],
)
def test_where_beside_a_region_fed_output_aggregate_filters_the_rows(
    query: str, expected: list[tuple]
):
    assert twin_rows(*_customer_twins(_PSTATUS), query) == expected


# The persisted shape of a derivation: `status` bound ONLY in a table at its
# own grain, apart from the orders that carry the customer. Reading it back
# must give the orderless customer the same pinned fallback.
_ORDERS_PLAIN = f"""
root datasource orders (
    order_id: order_id, customer_id: ~customer_id,
    delivery_date: delivery_date, amount: amount,
)
grain (order_id)
query '''{_ORDER_ROWS}''';
"""
_STATUS_PERSISTED = """
auto status <- case when delivery_date is not null then 'delivered' else 'in-transit' end;
root datasource order_status (order_id: order_id, status: status)
grain (order_id)
query '''
select 100 as order_id, 'delivered' as status union all
select 101, 'in-transit' union all
select 102, 'delivered'
''';
"""
_STATUS_DERIVED = """
auto status <- case when delivery_date is not null then 'delivered' else 'in-transit' end;
"""
# `status` lives on the order; each spelling below re-homes it on the customer
_REHOMED = """
auto any_status <- coalesce(any(status) by customer_id, 'none');
auto last_status <- coalesce(max(status) by customer_id, 'none');
auto each_status <- coalesce(group(status) by customer_id, 'none');
"""


def _persisted_twins() -> tuple[Executor, Executor]:
    base = _CUSTOMER_BASE + _ORDERS_PLAIN
    return _twins(
        base + _STATUS_DERIVED + _REHOMED, base + _STATUS_PERSISTED + _REHOMED
    )


@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "select order_id, status",
            [(100, "delivered"), (101, "in-transit"), (102, "delivered")],
        ),
        (
            "select customer_id, order_id, status",
            [
                (1, 100, "delivered"),
                (1, 101, "in-transit"),
                (2, 102, "delivered"),
                (3, None, "in-transit"),
            ],
        ),
        (
            "select customer_id, coalesce(status, 'none') as s",
            [(1, "delivered"), (1, "in-transit"), (2, "delivered"), (3, "in-transit")],
        ),
    ],
)
def test_persisted_property_keeps_its_key_domain(query: str, expected: list[tuple]):
    assert twin_rows(*_persisted_twins(), query) == expected


def test_any_by_the_customer_takes_one_of_its_statuses():
    for executor in _persisted_twins():
        rows = sorted_rows(executor, "select customer_id, any_status")
        assert rows[1:] == [(2, "delivered"), (3, "in-transit")]
        assert rows[0] in [(1, "delivered"), (1, "in-transit")]


def test_max_by_the_customer_picks_its_status():
    assert twin_rows(*_persisted_twins(), "select customer_id, last_status") == [
        (1, "in-transit"),
        (2, "delivered"),
        (3, "in-transit"),
    ]


def test_group_by_the_customer_pairs_every_customer_with_its_statuses():
    assert twin_rows(*_persisted_twins(), "select customer_id, each_status") == [
        (1, "delivered"),
        (1, "in-transit"),
        (2, "delivered"),
        (3, "in-transit"),
    ]


def test_a_renamed_key_beside_a_total_is_read_off_one_stream(
    derived: Executor, materialized: Executor
):
    query = "select customer_id as c2, status, count(customer_id) by * as total;"
    for executor in (derived, materialized):
        final = executor.generate_sql(query)[-1].rsplit("SELECT", 1)[-1]
        assert final.count("JOIN") == 1
        assert "on 1=1" in final


# An alias of a key is another name for it: declaring one, read or not, never
# changes a plan. `aa` sorts before both keys, so it names their value class
# wherever names alone decide; `order_id` is bound on its own table only.
@pytest.mark.parametrize(
    "query",
    [
        "select customer_id, count(order_id) as n where count(order_id) by * > 0 and count(order_id) by customer_id < 2",
        "select customer_id, count(order_id) as n where count(order_id) by customer_id = 0",
        "select customer_id, sum(amount) as t where flag = 0 or flag is null",
        "select name, late_name",
        "select *rollup((select customer_id, sum(amount_or_zero + 1) as t), customer_id)",
    ],
)
@pytest.mark.parametrize("alias", ["customer_id", "order_id"])
def test_an_unused_alias_of_a_key_changes_no_plan(alias: str, query: str):
    model = CUSTOMERS_DERIVED + CUSTOMER_ACTIVITY
    plain = executor_for(model)
    aliased = executor_for(model + f"auto aa <- {alias};")
    statement = query + ";"
    try:
        assert plan_shape(aliased.generate_sql(statement)[-1]) == plan_shape(
            plain.generate_sql(statement)[-1]
        )
        assert sorted_rows(aliased, query) == sorted_rows(plain, query)
    finally:
        plain.close()
        aliased.close()
