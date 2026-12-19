"""A window over rows a `~` join padded follows the decided reading: it ranks
the distinct tuples of its argument, partition and order fields
(`docs/modeling_concepts.md`), so it is NULL on a padded row lacking one of
their entities and a value on one holding them all.

`LINE_ITEMS`: lines (1, 1), (1, 2), (2, 1); user 3 ('wa') and product 3 (cost
3.0) have none. `CUSTOMERS_DERIVED`: customer 3 (cat) has no order."""

import pytest

from tests.helpers.models import CUSTOMERS_DERIVED, LINE_ITEMS
from trilogy import Dialects, Environment

LINE_CASES = [
    (
        "select user_id, product_id, rank(user_id) over (order by state desc) as r;",
        [(1, 1, 3), (1, 2, 3), (2, 1, 2), (3, None, 1), (None, 3, None)],
    ),
    (
        "select user_id, product_id, rank(product_id) over (order by cost desc) as r;",
        [(1, 1, 3), (1, 2, 2), (2, 1, 3), (3, None, None), (None, 3, 1)],
    ),
    (
        "select user_id, product_id, rank(user_id) over (order by cost desc) as r;",
        [(1, 1, 2), (1, 2, 1), (2, 1, 2), (3, None, None), (None, 3, None)],
    ),
    (
        (
            "select user_id, product_id, row_number(user_id) over "
            "(order by user_id asc nulls last) as rn;"
        ),
        [(1, 1, 1), (1, 2, 1), (2, 1, 2), (3, None, 3), (None, 3, None)],
    ),
    (
        (
            "select user_id, product_id, row_number(user_id) over "
            "(order by user_id asc nulls last, product_id asc nulls last) as rn;"
        ),
        [(1, 1, 1), (1, 2, 2), (2, 1, 3), (3, None, None), (None, 3, None)],
    ),
    (
        (
            "select user_id, product_id, lag(state) over "
            "(order by user_id asc nulls last) as p;"
        ),
        [(1, 1, None), (1, 2, None), (2, 1, "ca"), (3, None, "ny"), (None, 3, None)],
    ),
]

CUSTOMER_CASES = [
    (
        (
            "select customer_id, order_id, name, rank(customer_id) over "
            "(order by name desc) as r;"
        ),
        [
            (1, 100, "ann", 3),
            (1, 101, "ann", 3),
            (2, 102, "bob", 2),
            (3, None, "cat", 1),
        ],
    ),
    (
        (
            "select customer_id, order_id, row_number(customer_id) over "
            "(order by customer_id asc, order_id asc nulls last) as rn;"
        ),
        [(1, 100, 1), (1, 101, 2), (2, 102, 3), (3, None, None)],
    ),
    (
        (
            "select customer_id, count(order_id) as n, rank(customer_id) over "
            "(order by count(order_id) asc) as r;"
        ),
        [(1, 2, 3), (2, 1, 2), (3, 0, 1)],
    ),
]


def _rows(model: str, query: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(model)
    rows = executor.execute_text(query)[-1].fetchall()
    return sorted((tuple(r) for r in rows), key=repr)


@pytest.mark.parametrize("query,expected", LINE_CASES)
def test_line_window_reading(query: str, expected: list[tuple]) -> None:
    assert _rows(LINE_ITEMS, query) == sorted(expected, key=repr)


@pytest.mark.parametrize("query,expected", CUSTOMER_CASES)
def test_customer_window_reading(query: str, expected: list[tuple]) -> None:
    assert _rows(CUSTOMERS_DERIVED, query) == sorted(expected, key=repr)
