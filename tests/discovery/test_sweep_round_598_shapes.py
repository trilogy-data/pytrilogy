"""Reduced shapes of the bugs 0.3.598 closed, each failing on main.

`user_id, product_id` over `LINE_ITEMS` is the lines' pairs, user 3 (no line)
and product 3 (no line): two `~` families meeting in a FULL join, each padding
the other. A WHERE that holds on a padded row keeps it.

A constant (`1 = 1`) reads no row, so it makes no side the WHERE's population
(`NullReject.constant_names_no_population`): main joined the users INNER and
dropped product 3. A literal membership OR'd with `is null` holds on the
padding as `= 1 or is null` does; its `existence_arguments` is `[()]`, truthy,
so main pushed it into each side as if it read a set, and the same narrowing
dropped the row (`NullReject.literal_in_or_null_keeps_padding`).

Beside a window and a NULL-absorbing value both padded rows went.

Rows checked by hand: lines 1 (user 1, product 1, 5.0), 2 (user 1, product 2,
7.0), 3 (user 2, product 1, 3.0); users 1 ca, 2 ny, 3 wa; costs 1.0, 2.0, 3.0."""

from decimal import Decimal

import pytest

from tests.helpers.models import LINE_ITEMS
from trilogy import Dialects, Environment

COUNT = "select user_id, product_id, state, count(line_id) as n"
PINNED_WINDOW = (
    "select user_id, product_id, coalesce(state, 'none') as lbl, "
    "row_number line_id over user_id order by sale_price asc as rn"
)
PINNED_WINDOW_ROWS = [
    (1, 1, "ca", 1),
    (1, 2, "ca", 2),
    (2, 1, "ny", 1),
    (3, None, "wa", None),
    (None, 3, "none", None),
]
ALL_PAIRS = [
    (1, 1, "ca", 1),
    (1, 2, "ca", 1),
    (2, 1, "ny", 1),
    (3, None, "wa", 0),
    (None, 3, None, 0),
]

CONSTANT_WHERE = [
    (f"{COUNT} where 1 = 1;", ALL_PAIRS),
    (f"{COUNT} where true;", ALL_PAIRS),
    (
        "select user_id, product_id, cost, count(line_id) as n where 1 = 1;",
        [
            (1, 1, Decimal("1.0"), 1),
            (1, 2, Decimal("2.0"), 1),
            (2, 1, Decimal("1.0"), 1),
            (3, None, None, 0),
            (None, 3, Decimal("3.0"), 0),
        ],
    ),
    (
        "select user_id, product_id, state, margin where 1 = 1;",
        [
            (1, 1, "ca", Decimal("4.0")),
            (1, 2, "ca", Decimal("5.0")),
            (2, 1, "ny", Decimal("2.0")),
            (3, None, "wa", None),
            (None, 3, None, None),
        ],
    ),
    (f"{PINNED_WINDOW} where 1 = 1;", PINNED_WINDOW_ROWS),
]

LITERAL_IN_OR_NULL = [
    (f"{COUNT} where user_id in (1, 2, 3) or user_id is null;", ALL_PAIRS),
    (
        f"{PINNED_WINDOW} where user_id in (1, 2, 3) or user_id is null;",
        PINNED_WINDOW_ROWS,
    ),
    (
        f"{COUNT} where user_id not in (1, 2) or user_id is null;",
        [(3, None, "wa", 0), (None, 3, None, 0)],
    ),
    (
        f"{COUNT} where state in ('ca') or state is null;",
        [(1, 1, "ca", 1), (1, 2, "ca", 1), (None, 3, None, 0)],
    ),
    (
        (
            "select user_id, product_id, cost, count(line_id) as n "
            "where product_id in (1, 2) or product_id is null;"
        ),
        [
            (1, 1, Decimal("1.0"), 1),
            (1, 2, Decimal("2.0"), 1),
            (2, 1, Decimal("1.0"), 1),
            (3, None, None, 0),
        ],
    ),
    (
        (
            "select user_id, product_id, state, margin "
            "where user_id in (1, 3) or user_id is null;"
        ),
        [
            (1, 1, "ca", Decimal("4.0")),
            (1, 2, "ca", Decimal("5.0")),
            (3, None, "wa", None),
            (None, 3, None, None),
        ],
    ),
]


def _rows(query: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(LINE_ITEMS)
    rows = [tuple(row) for row in executor.execute_text(query)[-1].fetchall()]
    return sorted(rows, key=lambda row: tuple((v is None, str(v)) for v in row))


@pytest.mark.parametrize(("query", "expected"), CONSTANT_WHERE)
def test_a_constant_where_keeps_padded_rows(query: str, expected: list[tuple]):
    assert _rows(query) == expected


@pytest.mark.parametrize(("query", "expected"), LITERAL_IN_OR_NULL)
def test_a_literal_membership_or_null_keeps_padded_rows(
    query: str, expected: list[tuple]
):
    assert _rows(query) == expected
