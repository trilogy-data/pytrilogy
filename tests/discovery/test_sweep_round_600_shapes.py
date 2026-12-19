"""Reduced shapes of the bugs 0.3.600 closed, each failing on main.

`user_id, product_id` over `LINE_ITEMS` is the lines' pairs, user 3 (no line)
and product 3 (no line): two `~` families meeting in a FULL join. A set
membership OR'd with the other family's atom holds on a padded row.

Main lost or invented rows three ways (`NullReject.joined_set_loses_member`,
`set_condition_proves_no_row`): the membership was placed on the line rows
only, so FINAL padded every user and product back unfiltered; the set's scan
carried the lines' span, so `product_id ? cost > 2.5` read only products with
a line; and the set's own `cost > 2.5` proved `cost` for the rows it gates,
typing the `cost` lookup INNER.

Rows checked by hand: lines 1 (user 1, product 1), 2 (user 1, product 2), 3
(user 2, product 1); users 1 ca, 2 ny, 3 wa; costs 1.0, 2.0, 3.0."""

from decimal import Decimal

import pytest

from tests.helpers.models import LINE_ITEMS
from trilogy import Dialects, Environment

COSTLY = "product_id in (product_id ? cost > 2.5)"
WA = "user_id in (user_id ? state = 'wa')"
PAIRS = "select user_id, product_id"
COUNT = "count(line_id) as n"

CASES = [
    (
        f"{PAIRS} where user_id = 3 or {COSTLY};",
        [(3, None), (None, 3)],
    ),
    (
        f"{PAIRS} where product_id in (product_id ? cost > 1.5) or state = 'wa';",
        [(1, 2), (3, None), (None, 3)],
    ),
    (
        f"{PAIRS}, state where {WA} or product_id = 3;",
        [(3, None, "wa"), (None, 3, None)],
    ),
    (
        f"select line_id, user_id, product_id where {WA} or cost > 2.5;",
        [(None, 3, None), (None, None, 3)],
    ),
    (
        f"{PAIRS}, {COUNT} where user_id = 3 or {COSTLY};",
        [(3, None, 0), (None, 3, 0)],
    ),
    (
        f"{PAIRS}, cost, {COUNT} where user_id = 3 or {COSTLY};",
        [(3, None, None, 0), (None, 3, Decimal("3.0"), 0)],
    ),
    (
        f"{PAIRS}, state, {COUNT} where cost > 2.5 or {WA};",
        [(3, None, "wa", 0), (None, 3, None, 0)],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
def test_set_or_across_families_keeps_padded_rows(query: str, expected: list[tuple]):
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(LINE_ITEMS)
    rows = executor.execute_text(query)[-1].fetchall()
    assert sorted((tuple(r) for r in rows), key=repr) == sorted(expected, key=repr)
