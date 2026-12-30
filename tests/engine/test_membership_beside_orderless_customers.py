"""A set tests the customers with no order too, whichever group tests it."""

import pytest

from tests.helpers.models import CUSTOMERS_DERIVED
from tests.helpers.rows import executor_for, sorted_rows

MEMBERS = """auto up_name <- upper(name);
auto members <- filter up_name where name in ({names});
"""
STATUSES = {1: ("delivered", "in-transit"), 2: ("delivered",), 3: ("in-transit",)}
TOTALS = {1: 30, 2: 30, 3: None}


@pytest.mark.parametrize(
    "names,kept", [("'ann', 'cat'", (1, 3)), ("'ann'", (1,)), ("'cat'", (3,))]
)
def test_set_keeps_its_own_customers(names: str, kept: tuple[int, ...]) -> None:
    executor = executor_for(CUSTOMERS_DERIVED + MEMBERS.format(names=names))
    where = "where up_name in members"
    shown = [(c, s) for c in kept for s in STATUSES[c]]
    query = f"select customer_id, status {where};"
    assert sorted_rows(executor, query) == shown
    assert executor.generate_sql(query)[-1].count("JOIN") == 1
    assert sorted_rows(
        executor,
        f"select customer_id, status, sum(amount) by customer_id as total {where};",
    ) == [(c, s, TOTALS[c]) for c, s in shown]
