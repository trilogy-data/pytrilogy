"""A pinned value (`grain_pin`) is evaluated on the select's row, so its
fallback fires on a row padded on its anchors. A WHERE over it keeps exactly
the rows the unfiltered select shows it on: the pin proves none of its anchors
non-null, and no region is empty for lack of it."""

import pytest

from tests.engine.test_duckdb_partial_key_assembly import _FORKED
from tests.engine.test_two_fact_derivations import DERIVED
from tests.helpers.rows import executor_for, sorted_rows
from trilogy.executor import Executor


@pytest.fixture(scope="module")
def two_fact() -> Executor:
    return executor_for(DERIVED)


@pytest.fixture(scope="module")
def forked() -> Executor:
    return executor_for(_FORKED)


_SHOWN = "select customer_id, amt_label, sev_label"


@pytest.mark.parametrize(
    "select, where, column, value",
    [
        (
            "select customer_id, order_id, ticket_id, amt_label",
            "amt_label = 'small'",
            3,
            "small",
        ),
        (_SHOWN, "amt_label = 'small'", 1, "small"),
        (_SHOWN, "sev_label = 'lo'", 2, "lo"),
        (_SHOWN, "amt_label is not null", 1, None),
        ("select customer_id, amt_label", "amt_label is not null", 1, None),
    ],
)
def test_two_fact_filter_keeps_what_it_shows(
    two_fact: Executor, select: str, where: str, column: int, value: str | None
):
    expected = [
        row
        for row in sorted_rows(two_fact, f"{select};")
        if (row[column] == value if value else row[column] is not None)
    ]
    assert len(expected) >= 3
    assert sorted_rows(two_fact, f"{select} where {where};") == expected


def test_condition_twin_computes_its_own_aggregate(forked: Executor):
    """The WHERE tests `min(amount) by user_id` over every row and keeps user
    1's later order; the select shows it over the rows kept, where that order
    is the user's first."""
    query = (
        "select product_id, user_id, order_status"
        " where order_status = 'LATER' or order_status is null;"
    )
    assert "min(" in forked.generate_sql(query)[-1].lower()
    assert sorted_rows(forked, query) == [
        (20, 1, "FIRST"),
        (30, None, "LATER"),
        (None, 3, "LATER"),
    ]
