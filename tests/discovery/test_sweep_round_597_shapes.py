"""Reduced shapes of the bugs 0.3.597 closed, each failing on main.

A pinned value is evaluated on the select's rows (`docs/grain_pin.md`), so a
window beside it changes nothing: cat, the customer with no order, keeps the
fallback (`Pin.projection_invariant`). Main looked the pinned value up at its
reads' own key, the order, where cat has no row (`Pin.lookup_drops_padded_anchor`).

Two windows in one OR each hold the other's inputs and elected each other as
the rows they read, which closed a cycle (`Reads.ordered_reads_acyclic`).

Rows checked by hand against `tests/helpers/models`: orders 100 (ann, delivered,
10), 101 (ann, in transit, 20), 102 (bob, delivered, 30); cat has none.
`order_seq` is 1, 2, 1 and `order_rank` 3, 2, 1."""

import pytest

from tests.helpers.models import CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED
from trilogy import Dialects, Environment

PINNED_BESIDE_WINDOW = [
    (
        "select customer_id, status, order_seq;",
        [
            (1, "delivered", 1),
            (1, "in-transit", 2),
            (2, "delivered", 1),
            (3, "in-transit", None),
        ],
    ),
    (
        "select customer_id, status, order_rank;",
        [
            (1, "delivered", 3),
            (1, "in-transit", 2),
            (2, "delivered", 1),
            (3, "in-transit", None),
        ],
    ),
    (
        "select customer_id, coalesce(amount, 0) as a, order_seq;",
        [(1, 10, 1), (1, 20, 2), (2, 30, 1), (3, 0, None)],
    ),
    (
        (
            "select customer_id, label, lag(amount) over (partition by customer_id "
            "order by order_id) as la;"
        ),
        [
            (1, "ann-delivered", None),
            (1, "ann-in-transit", 10),
            (2, "bob-delivered", None),
            (3, "cat-in-transit", None),
        ],
    ),
]

WINDOWS_IN_AN_OR = [
    (
        (
            "select status, count(customer_id) as n where order_seq is null "
            "or order_rank > 1;"
        ),
        [("delivered", 1), ("in-transit", 1), (None, 1)],
    ),
    (
        (
            "select status, count(customer_id) as n where order_seq = 1 "
            "or order_rank > 1;"
        ),
        [("delivered", 2), ("in-transit", 1)],
    ),
    (
        "select order_id where order_seq = 2 or order_rank = 1;",
        [(101,), (102,)],
    ),
]


def _rows(model: str, query: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(model)
    rows = [tuple(row) for row in executor.execute_text(query)[-1].fetchall()]
    return sorted(rows, key=lambda row: tuple((v is None, str(v)) for v in row))


@pytest.mark.parametrize("model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED])
@pytest.mark.parametrize(("query", "expected"), PINNED_BESIDE_WINDOW)
def test_a_window_beside_a_pinned_value_keeps_the_pin(
    model: str, query: str, expected: list[tuple]
):
    assert _rows(model, query) == expected


@pytest.mark.parametrize("model", [CUSTOMERS_DERIVED, CUSTOMERS_MATERIALIZED])
@pytest.mark.parametrize(("query", "expected"), WINDOWS_IN_AN_OR)
def test_two_windows_in_an_or_plan(model: str, query: str, expected: list[tuple]):
    assert _rows(model, query) == expected
