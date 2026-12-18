"""A ratio of an aggregate by a key to one by a property the key reaches only
through a key no group reads (`customer -> address -> state`) keeps the join
key between the two (issue #1206, the TPC-DS docs demo).

The concept graph has no node for `address_id`, so the by-customer side was
never allowed to carry `state` while the join plan paired the two aggregates
on it: the merge was keyless and the guard raised."""

import pytest

from trilogy import Dialects
from trilogy.core.models.environment.environment import Environment
from trilogy.executor import Executor

MODEL = """
key customer_id int;
key address_id int;
property address_id.state string?;
key education string;

datasource customers (c_id: customer_id, c_addr: {addr})
grain (customer_id)
query '''
select 1 c_id, 10 c_addr union all select 2, 10 union all
select 3, 20 union all select 4, 20''';

datasource addresses (a_id: address_id, a_state: state)
grain (address_id)
query '''select 10 a_id, 'VT' a_state union all select 20, 'NY' ''';

key item_id int;
key ticket int;
property <item_id, ticket>.sales_price float?;
property <item_id, ticket>.return_amount float?;

datasource store_sales (
  item_id: item_id, ticket: ticket, cust: {cust}, price: sales_price, edu: education
)
grain (item_id, ticket)
query '''
select 1 item_id, 1 ticket, 1 cust, 30.0 price, 'College' edu union all
select 1, 2, 1, 5.0, 'Primary' union all
select 2, 1, 2, 70.0, 'College' union all
select 3, 1, 3, 10.0, 'College' union all
select 4, 1, 4, 15.0, 'College' union all
select 4, 2, 4, 25.0, 'College' ''';

datasource store_returns (item_id: ~item_id, ticket: ~ticket, amt: return_amount)
grain (item_id, ticket)
query '''select 1 item_id, 1 ticket, 5.0 amt''';
"""

COMPLETE = MODEL.replace("{addr}", "address_id").replace("{cust}", "customer_id")
PARTIAL = MODEL.replace("{addr}", "~?address_id").replace("{cust}", "~?customer_id")

SHARE = """
{where}
select
    customer_id,
    state,
    {total} as customer_sales,
    {total} by state as state_sales,
    customer_sales / state_sales as share
order by customer_id asc;
"""


def _run(model: str, where: str = "", total: str = "sum(sales_price)") -> list:
    executor: Executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(model)
    query = SHARE.format(where=where, total=total)
    return [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]


@pytest.mark.parametrize("model", [COMPLETE, PARTIAL], ids=["complete", "partial"])
def test_share_of_state_sales(model: str):
    rows = _run(model, where="where education = 'College'")
    assert [(r[0], r[1], float(r[2]), float(r[3])) for r in rows] == [
        (1, "VT", 30.0, 100.0),
        (2, "VT", 70.0, 100.0),
        (3, "NY", 10.0, 50.0),
        (4, "NY", 40.0, 50.0),
    ]
    assert [r[4] for r in rows] == pytest.approx([0.3, 0.7, 0.2, 0.8])


@pytest.mark.parametrize("model", [COMPLETE, PARTIAL], ids=["complete", "partial"])
def test_share_of_state_sales_unfiltered(model: str):
    rows = _run(model)
    assert [(r[0], float(r[2]), float(r[3])) for r in rows] == [
        (1, 35.0, 105.0),
        (2, 70.0, 105.0),
        (3, 10.0, 50.0),
        (4, 40.0, 50.0),
    ]


def test_share_of_non_rollable_state_total():
    rows = _run(COMPLETE, total="avg(sales_price)")
    assert [r[0] for r in rows] == [1, 2, 3, 4]
    assert [float(v) for r in rows for v in r[2:4]] == pytest.approx(
        [17.5, 35.0, 70.0, 35.0, 10.0, 50 / 3, 20.0, 50 / 3]
    )


DANGLING = """
key customer_id int;
key address_id int;
property address_id.state string?;

datasource customers (c_id: customer_id, c_addr: ~?address_id)
grain (customer_id)
query '''
select 1 c_id, 10 c_addr union all select 2, 10 union all
select 3, 30 union all select 4, null''';

datasource addresses (a_id: ~address_id, a_state: state)
grain (address_id)
query '''select 10 a_id, 'VT' a_state''';

key item_id int;
property item_id.sales_price float?;

datasource store_sales (item_id: item_id, cust: ~?customer_id, price: sales_price)
grain (item_id)
query '''
select 1 item_id, 1 cust, 30.0 price union all select 2, 2, 70.0 union all
select 3, 3, 7.0 union all select 4, 4, 3.0 union all select 5, 99, 1.0''';
"""

TWO_HOP = """
key customer_id int;
key address_id int;
key zip string;
property zip.state string?;

datasource customers (c_id: customer_id, c_addr: address_id)
grain (customer_id)
query '''select 1 c_id, 10 c_addr union all select 2, 10 union all select 3, 20''';

datasource addresses (a_id: address_id, a_zip: zip)
grain (address_id)
query '''select 10 a_id, '05401' a_zip union all select 20, '10001' ''';

datasource zips (z: zip, s: state)
grain (zip)
query '''select '05401' z, 'VT' s union all select '10001', 'NY' ''';

key item_id int;
property item_id.sales_price float?;

datasource store_sales (item_id: item_id, cust: customer_id, price: sales_price)
grain (item_id)
query '''
select 1 item_id, 1 cust, 30.0 price union all select 2, 2, 70.0 union all
select 3, 3, 10.0''';
"""


def test_a_customer_without_a_state_keeps_its_sales():
    rows = _run(DANGLING)
    assert [(r[0], r[1], float(r[2]), float(r[3])) for r in rows] == [
        (1, "VT", 30.0, 100.0),
        (2, "VT", 70.0, 100.0),
        (3, None, 7.0, 11.0),
        (4, None, 3.0, 11.0),
        (99, None, 1.0, 11.0),
    ]


def test_share_through_two_hidden_keys():
    rows = _run(TWO_HOP)
    assert [(r[0], r[1], float(r[2]), float(r[3])) for r in rows] == [
        (1, "VT", 30.0, 100.0),
        (2, "VT", 70.0, 100.0),
        (3, "NY", 10.0, 10.0),
    ]
