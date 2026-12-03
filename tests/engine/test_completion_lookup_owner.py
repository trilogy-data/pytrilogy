import pytest

from trilogy import Dialects, Environment

MODEL = """
key cust_id int;
property cust_id.note string;
key order_id int;
property order_id.amount int;

root datasource customers (c: cust_id)
grain (cust_id)
query '''select 1 as c union all select 2 union all select 3''';

root datasource notes (c: ~cust_id, note: note)
grain (cust_id)
query '''select 1 as c, 'vip' as note''';

root datasource orders (o: order_id, c: cust_id, amt: amount)
grain (order_id)
query '''select 10 as o, 1 as c, 5 as amt union all select 11, 2, 9 union all select 12, 3, 1''';
"""


@pytest.mark.parametrize(
    "query, expected",
    [
        ("where sum(amount) by cust_id > 4 select note;", [("vip",), (None,)]),
        (
            "where sum(amount) by cust_id > 4 or amount = 1 select cust_id, note;",
            [(1, "vip"), (2, None), (3, None)],
        ),
    ],
)
def test_a_lookup_does_not_own_a_completion_kept_span(query: str, expected: list):
    """`notes` lacks some customers, every one of which `customers` holds, so
    the region it keeps apart has no rows of its own. The notes lookup is
    left-joined onto the gated rows, which already hold each customer: it is
    not completed against `customers` first (seam 57)."""
    env = Environment()
    env.parse(MODEL)
    executor = Dialects.DUCK_DB.default_executor(environment=env)
    assert 'as "customers"' not in executor.generate_sql(query)[-1]
    rows = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    assert sorted(rows, key=str) == sorted(expected, key=str)
