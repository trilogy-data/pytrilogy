"""Reduced shapes of the bug 0.3.599 closed, each failing on main.

`user_id, product_id` over `LINE_ITEMS` is the lines' pairs, user 3 (no line)
and product 3 (no line): two `~` families meeting in a FULL join, each padding
the other. A WHERE OR'ing one family's column with the other's holds on a
padded row when the unpadded family's disjunct does.

The aggregate host applies the WHERE on its input rows. Beside a lookup its
grain determines (`state` of `user_id`), main restated it at FINAL too, where
the other family's column (`cost`) is read off a side joining it to the
lines: that side pads the row no line references, so the restated atom was
UNKNOWN there and the row was lost (`NullReject.final_restate_reads_padding`).

Rows checked by hand: lines 1 (user 1, product 1, 5.0), 2 (user 1, product 2,
7.0), 3 (user 2, product 1, 3.0); users 1 ca, 2 ny, 3 wa; costs 1.0, 2.0, 3.0."""

from decimal import Decimal

import pytest

from tests.helpers.models import LINE_ITEMS
from trilogy import Dialects, Environment

CA_OR_COSTLY = "where state = 'ca' or cost > 2.5"
COUNT = "select user_id, product_id, state, count(line_id) as n"
COST_COUNT = "select user_id, product_id, cost, count(line_id) as n"

CASES = [
    (
        f"{COUNT} {CA_OR_COSTLY};",
        [(1, 1, "ca", 1), (1, 2, "ca", 1), (None, 3, None, 0)],
    ),
    (
        f"select user_id, product_id, state, revenue {CA_OR_COSTLY};",
        [
            (1, 1, "ca", Decimal("5.0")),
            (1, 2, "ca", Decimal("7.0")),
            (None, 3, None, None),
        ],
    ),
    (
        f"{COUNT} where cost > 2.5 or user_id = 1;",
        [(1, 1, "ca", 1), (1, 2, "ca", 1), (None, 3, None, 0)],
    ),
    (
        f"{COUNT} where state = 'wa' or cost between 2.5 and 4;",
        [(3, None, "wa", 0), (None, 3, None, 0)],
    ),
    (
        f"{COST_COUNT} where cost = 1.0 or state = 'wa';",
        [
            (1, 1, Decimal("1.0"), 1),
            (2, 1, Decimal("1.0"), 1),
            (3, None, None, 0),
        ],
    ),
    (
        "select user_id, product_id, cost, revenue where state = 'wa' or cost = 2.0;",
        [(1, 2, Decimal("2.0"), Decimal("7.0")), (3, None, None, None)],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
def test_or_across_families_keeps_padded_row(query: str, expected: list[tuple]):
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(LINE_ITEMS)
    rows = executor.execute_text(query)[-1].fetchall()
    assert sorted((tuple(r) for r in rows), key=repr) == sorted(expected, key=repr)
