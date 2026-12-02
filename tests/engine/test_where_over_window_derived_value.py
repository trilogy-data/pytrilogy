"""A WHERE over a value derived from a window (`rank_flag` of `rank amount`,
`lag_plus` of `lag amount`) keeps the rows the unfiltered select shows it
holding on, and a `~` key changes nothing but the extension rows it adds.

A WHERE tests a window's every-row value and drops rows before the window
reads them, so the select shows it recomputed over the rows kept
(`docs/staged_where_design.md`); a lead or lag reads its new neighbours. HAVING
tests the value shown."""

import pytest

from tests.engine.test_duckdb_partial_key_assembly import _SIMPLE
from tests.helpers.rows import executor_for, sorted_rows
from trilogy.executor import Executor

_WINDOWS = """
auto amt_rank <- rank amount by amount desc;
auto rank_flag <- case when amt_rank = 1 then 'top' else 'rest' end;
auto lag_amt <- lag amount by amount;
auto lag_flag <- case when lag_amt is null then 'first' else 'next' end;
auto lag_plus <- lag_amt + 1;
"""


@pytest.fixture(scope="module")
def partial() -> Executor:
    return executor_for(_SIMPLE + _WINDOWS)


@pytest.fixture(scope="module")
def complete() -> Executor:
    return executor_for((_SIMPLE + _WINDOWS).replace("~", ""))


@pytest.mark.parametrize("model", ["partial", "complete"])
def test_a_row_key_the_where_merge_hides_still_groups_the_window(model, request):
    executor = request.getfixturevalue(model)
    assert sorted_rows(
        executor,
        "select product_id, user_id, rank_flag where rank_flag = 'rest';",
    ) == [(10, 1, "rest"), (10, 2, "top"), (20, 1, "rest")]


def test_the_extension_row_keeps_its_pinned_else(partial: Executor):
    assert sorted_rows(partial, "select user_id, state, rank_flag;") == [
        (1, "CA", "rest"),
        (1, "CA", "top"),
        (2, "NY", "rest"),
        (3, "TX", "rest"),
    ]
    assert sorted_rows(
        partial, "select user_id, state, rank_flag where rank_flag = 'rest';"
    ) == [(1, "CA", "rest"), (2, "NY", "top"), (3, "TX", "rest")]
    assert (
        sorted_rows(
            partial, "select user_id, state, rank_flag where rank_flag is null;"
        )
        == []
    )


@pytest.mark.parametrize(
    "value, where",
    [
        ("amt_rank", "amt_rank = 1"),
        ("amt_rank", "amt_rank > 1"),
        ("amt_rank", "amt_rank = 2"),
        ("rank_flag", "rank_flag = 'rest'"),
        ("rank_flag", "rank_flag = 'top'"),
        ("lag_flag", "lag_flag = 'next'"),
        ("lag_flag", "lag_flag = 'first'"),
        ("lag_plus", "lag_plus is not null"),
    ],
)
@pytest.mark.parametrize(
    "keys",
    [
        "user_id",
        "user_id, state",
        "order_id, user_id",
        "product_id, user_id",
        "order_id",
    ],
)
def test_a_partial_key_only_adds_extension_rows(
    partial: Executor, complete: Executor, value, where, keys
):
    query = f"select {keys}, {value} where {where};"
    width = keys.count(",") + 1
    solid = [
        row
        for row in sorted_rows(partial, query)
        if None not in row[:width] and 3 not in row[:width]
    ]
    assert solid == sorted_rows(complete, query)


@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "select order_id, lag_amt where lag_amt is not null;",
            [(101, None), (102, 60)],
        ),
        (
            "select order_id, lag_plus where lag_plus is not null;",
            [(101, None), (102, 61)],
        ),
        (
            "select order_id, lag_flag where lag_flag = 'next';",
            [(101, "first"), (102, "next")],
        ),
        (
            "select user_id, lag_flag where lag_flag = 'next';",
            [(1, "next"), (2, "first")],
        ),
        (
            "select order_id, lag_amt having lag_amt is not null;",
            [(101, 50), (102, 60)],
        ),
        (
            "select order_id, lag_plus having lag_plus is not null;",
            [(101, 51), (102, 61)],
        ),
    ],
)
def test_a_where_drops_rows_before_a_navigation_window_reads_them(
    complete: Executor, query, expected
):
    assert sorted_rows(complete, query) == expected
