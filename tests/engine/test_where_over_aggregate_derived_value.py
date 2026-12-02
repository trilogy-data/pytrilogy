"""A WHERE over a value derived from an aggregate (`order_status` of
`min(amount) by user_id`) keeps exactly the rows the unfiltered select shows it
holding on. The aggregate is decided before the WHERE, so the atom never
filters its input, and a group re-deriving the value below the atom's host
reads rows the host never filtered, so it tests the atom too."""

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


def _agrees(executor: Executor, select: str, where: str, holds) -> None:
    status = [c.strip() for c in select.removeprefix("select").split(",")].index(
        "order_status"
    )
    expected = [
        row for row in sorted_rows(executor, f"{select};") if holds(row[status])
    ]
    assert sorted_rows(executor, f"{select} where {where};") == expected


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


_ABSENT_ON_PADDING = pytest.mark.xfail(
    strict=True,
    reason="unpinned, order_status is absent on user 3's extension row (NULL"
    " unfiltered), but the filtered plan evaluates the CASE on the padding",
)


@pytest.mark.parametrize(
    "select, where, holds",
    [
        pytest.param(
            select,
            where,
            holds,
            marks=(
                _ABSENT_ON_PADDING
                if select == "select user_id, order_status"
                and where.endswith(" is null")
                else ()
            ),
        )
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


def test_a_user_with_a_later_order_shows_only_it(plain: Executor):
    assert sorted_rows(
        plain, "select user_id, order_status where order_status = 'LATER';"
    ) == [(1, "LATER")]
