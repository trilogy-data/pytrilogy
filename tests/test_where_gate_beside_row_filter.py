"""A flat WHERE tests a cross-row value over every row, and the select shows
it recomputed over the rows the WHERE keeps (`docs/staged_where_design.md`).
A row filter beside the gate must thin neither the gate's rows nor leave the
select showing the gate's value: on main a WHERE-scope rank was ranked over the
filtered rows, and a total with no grain (`count(order_id)` with no keys, or
`by *`) showed the value over every row. Each query is checked against
reference SQL over the same rows."""

import duckdb
import pytest

from trilogy import Dialects
from trilogy.executor import Executor

ROWS = [(100, 50, 1), (101, 60, 2), (102, 70, 1), (103, 60, 2), (104, 20, 3)]
VALUES = " union all ".join(
    f"select {o} as order_id, {a} as amount, {u} as user_id" for o, a, u in ROWS
)
MODEL = f"""
key order_id int;
property order_id.amount int;
property order_id.user_id int;
auto amt_rank <- rank amount by amount desc;
auto user_rank <- rank order_id over user_id by amount desc;
auto total <- sum(amount) by *;
auto order_count <- count(order_id);
auto user_total <- sum(amount) by user_id;
root datasource orders (order_id: order_id, amount: amount, user_id: user_id)
grain (order_id)
query '''{VALUES}''';
"""


def _per_row(source: str) -> str:
    return f"""select order_id, amount, user_id,
      rank() over (order by amount desc) as amt_rank,
      rank() over (partition by user_id order by amount desc) as user_rank,
      sum(amount) over () as total,
      sum(amount) over (partition by user_id) as user_total
      from {source}"""


ROW_FILTERS = ["amount < 70", "amount > 55", "user_id = 1"]
PER_ROW_GATES = [
    ("amt_rank", "amt_rank = 1"),
    ("amt_rank", "amt_rank = 2"),
    ("amt_rank", "amt_rank <= 2"),
    ("user_rank", "user_rank = 1"),
    ("total", "total = 260"),
    ("user_total", "user_total > 100"),
]
TOTAL_GATES = ["order_count = 5", "total = 260"]


@pytest.fixture(scope="module")
def executor() -> Executor:
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(MODEL)
    return executor


@pytest.fixture(scope="module")
def reference() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute(f"create table t as {VALUES}")
    return connection


def _rows(executor: Executor, query: str) -> list[tuple]:
    return sorted(tuple(r) for r in executor.execute_text(query)[-1].fetchall())


@pytest.mark.parametrize("row_filter", ROW_FILTERS)
@pytest.mark.parametrize("value, gate", PER_ROW_GATES)
def test_per_row_value_gate_beside_a_row_filter(
    executor: Executor, reference, value: str, gate: str, row_filter: str
):
    where = f"{gate} and {row_filter}"
    kept = (
        "(select g.order_id, g.amount, g.user_id"
        f" from ({_per_row('t')}) g where {where})"
    )
    expected = sorted(
        reference.execute(
            f"select order_id, {value} from ({_per_row(kept)})"
        ).fetchall()
    )
    assert _rows(executor, f"select order_id, {value} where {where};") == expected


@pytest.mark.parametrize("row_filter", [None, *ROW_FILTERS])
@pytest.mark.parametrize("gate", TOTAL_GATES)
def test_total_gate_beside_a_row_filter(
    executor: Executor, reference, gate: str, row_filter: str | None
):
    over_every_row = gate.replace("order_count", "(select count(*) from t)").replace(
        "total", "(select sum(amount) from t)"
    )
    count, total = reference.execute(
        f"select count(*), sum(amount) from t"
        f" where {row_filter or 'true'} and {over_every_row}"
    ).fetchone()
    where = gate if row_filter is None else f"{gate} and {row_filter}"
    expected = [] if count == 0 else [(count, total)]
    assert _rows(executor, f"select order_count, total where {where};") == expected


def test_a_rank_gate_ranks_every_row(executor: Executor):
    assert (
        _rows(executor, "select order_id, amt_rank where amt_rank = 1 and amount < 70;")
        == []
    )


def test_a_rank_gate_alone_shows_the_rank_over_the_kept_rows(executor: Executor):
    assert _rows(executor, "select order_id, amt_rank where amt_rank = 4;") == [
        (104, 1)
    ]
