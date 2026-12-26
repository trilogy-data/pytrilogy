"""A WHERE over a value derived from an aggregate (`order_status` of
`min(amount) by user_id`) keeps exactly the rows the unfiltered select shows it
holding on, and the select shows the value over the rows kept: user 1's later
order, kept alone, is that user's first. HAVING tests the value shown."""

import pytest

from tests.engine.test_duckdb_partial_key_assembly import _FORKED
from tests.helpers.rows import executor_for, sorted_rows
from trilogy.executor import Executor

PLAIN = """
key user_id int;
key order_id int;
property order_id.amount int;

auto user_first_amount <- min(amount) by user_id;
auto order_status <- case when amount = user_first_amount then 'FIRST' else 'LATER' end;

root datasource orders (order_id: order_id, user_id: user_id, amount: amount)
grain (order_id)
query '''
select 100 as order_id, 1 as user_id, 50 as amount union all
select 101, 2, 60 union all
select 102, 1, 70
''';
"""

_WHERES = [
    ("order_status = 'LATER'", lambda v: v == "LATER"),
    ("order_status = 'FIRST'", lambda v: v == "FIRST"),
    ("order_status is not null", lambda v: v is not None),
    ("order_status = 'LATER' or order_status is null", lambda v: v != "FIRST"),
]


@pytest.fixture(scope="module")
def plain() -> Executor:
    return executor_for(PLAIN)


@pytest.fixture(scope="module")
def forked() -> Executor:
    return executor_for(_FORKED)


def _over_kept(columns: list[str], row: tuple) -> tuple:
    """User 1's later order (70), its first order (50) filtered out."""
    alone = {"order_status": "FIRST", "label": "base", "user_first_amount": 70}
    shown = dict(zip(columns, row))
    if shown.get("user_id", 1) == 1:
        shown |= {c: v for c, v in alone.items() if c in shown}
    return tuple(shown.values())


def _agrees(
    executor: Executor, select: str, where: str, holds, value: str = "order_status"
) -> None:
    columns = [c.strip() for c in select.removeprefix("select").split(",")]
    kept = [
        row
        for row in sorted_rows(executor, f"{select};")
        if holds(row[columns.index(value)])
    ]
    if value in ("order_status", "label") and not holds("FIRST"):
        kept = [_over_kept(columns, row) for row in kept]
    assert sorted_rows(executor, f"{select} where {where};") == kept


@pytest.mark.parametrize("where, holds", _WHERES)
@pytest.mark.parametrize(
    "select",
    [
        "select user_id, order_status",
        "select order_id, order_status",
        "select user_id, order_status, user_first_amount",
        "select order_status",
    ],
)
def test_plain_filter_keeps_what_it_shows(plain: Executor, select, where, holds):
    _agrees(plain, select, where, holds)


@pytest.mark.parametrize(
    "select, where, holds",
    [
        (select, where, holds)
        for select in (
            "select user_id, order_status",
            "select product_id, user_id, order_status",
            "select item_id, order_id, product_id, user_id, order_status",
        )
        for where, holds in _WHERES
    ],
)
def test_extension_rows_filter_keeps_what_it_shows(
    forked: Executor, select, where, holds
):
    _agrees(forked, select, where, holds)


_ROW_AND_AGGREGATE = _FORKED + """
auto user_orders <- count(order_id) by user_id;
auto c_mix <- coalesce(amount, user_orders);
auto label <- case when amount > user_first_amount then 'up' else 'base' end;
auto share_flag <- case when amount * 2 > sum(amount) by user_id then 'big' else 'small' end;
auto qty_flag <- case when qty > (max(qty) by user_id) - 1 then 'max' else 'no' end;
"""


@pytest.fixture(scope="module")
def row_and_aggregate() -> Executor:
    return executor_for(_ROW_AND_AGGREGATE)


@pytest.mark.parametrize(
    "value, seen",
    [
        ("order_status", "LATER"),
        ("c_mix", 50),
        ("label", "up"),
        ("share_flag", "big"),
        ("qty_flag", "max"),
    ],
)
@pytest.mark.parametrize("keys", ["user_id", "user_id, state", "order_id, user_id"])
@pytest.mark.parametrize("or_seen", [False, True])
def test_a_row_value_beside_an_aggregate_is_absent_on_the_extension_row(
    row_and_aggregate: Executor, value, seen, keys, or_seen
):
    """Each reads a row value user 3 has none of, so it is NULL on user 3's
    extension row, filtered or not."""
    where = f"{value} is null"
    if or_seen:
        where = f"{value} = {seen!r} or {where}"
    _agrees(
        row_and_aggregate,
        f"select {keys}, {value}",
        where,
        lambda v: v is None or (or_seen and v == seen),
        value,
    )


def test_having_filters_the_value_shown(plain: Executor):
    select = "select user_id, order_status"
    assert sorted_rows(plain, f"{select} where order_status = 'LATER';") == [
        (1, "FIRST")
    ]
    assert sorted_rows(plain, f"{select} having order_status = 'LATER';") == [
        (1, "LATER")
    ]
