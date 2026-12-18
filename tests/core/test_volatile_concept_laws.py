"""A concept over a volatile function is one value per row
(formal/Trilogy/Sharing.lean, 0.3.595), on DuckDB, SQLite and ClickHouse
through chdb where it installs.

Each case shows `x <- random(1000) + k * 0`, over the row's key or its group,
beside expressions of it, and maybe a WHERE on it, and checks every output against the row's own `x`:

- an expression of `x` is that expression of the shown `x`
  (`Sharing.drawn_outputs_agree`; main drew `x` again per column,
  `select_twice_redraws`);
- a WHERE on `x`, or on a set of the ids whose `x` passes, keeps only rows
  whose shown `x` passes (`Sharing.where_drawn_keeps`; `where_redraws`);
- an aggregate or window over `x` at the group of the shown rows reads their
  `x` (main read a second scan's draws: `twin_scan_redraws`).

`random(n)` is a fraction on DuckDB and ClickHouse and an integer below `n` on
SQLite, so the thresholds are each engine's median.
"""

import random
from collections.abc import Callable

import pytest

from tests.windows.test_window_laws import CHDB, new_executor
from trilogy import Dialects, Executor

DIALECTS = [Dialects.DUCK_DB, Dialects.SQLITE, *CHDB]
SEEDS = range(40)
ROWS = 120
MEDIAN = {Dialects.DUCK_DB: 0.5, Dialects.SQLITE: 500, Dialects.CLICKHOUSE: 0.5}

MODEL = """
key id int;
property id.g int;
datasource draws (id: id, g: g) grain (id) address draws;
auto x <- random(1000) + {reads} * 0;
"""
DDL = {
    Dialects.DUCK_DB: "create table draws (id int, g int)",
    Dialects.SQLITE: "create table draws (id int, g int)",
    Dialects.CLICKHOUSE: "create table draws (id Int64, g Int64) engine = Memory",
}

Row = dict[str, float]
Check = Callable[[Row, list[Row], float], bool]


def _close(a: float | None, b: float | None) -> bool:
    if a is None or b is None:
        return a is b
    return abs(float(a) - float(b)) <= 1e-9 * max(1.0, abs(float(b)))


def _peers(row: Row, rows: list[Row]) -> list[float]:
    return [r["x"] for r in rows if r["g"] == row["g"]]


# (Trilogy, its value given the row, the shown rows and the threshold)
OUTPUTS: dict[str, tuple[str, Check]] = {
    "double": ("x * 2", lambda r, rs, t: _close(r["v"], 2 * r["x"])),
    "shift": ("x + id", lambda r, rs, t: _close(r["v"], r["x"] + r["id"])),
    "by_id": ("sum(x) by id", lambda r, rs, t: _close(r["v"], r["x"])),
    "max_g": ("max(x) by g", lambda r, rs, t: _close(r["v"], max(_peers(r, rs)))),
    "sum_g": ("sum(x) by g", lambda r, rs, t: _close(r["v"], sum(_peers(r, rs)))),
    "filter": (
        "x ? x > {t}",
        lambda r, rs, t: _close(r["v"], r["x"] if r["x"] > t else None),
    ),
    "case": (
        "case when x > {t} then 1 else 0 end",
        lambda r, rs, t: r["v"] == (1 if r["x"] > t else 0),
    ),
    "rank": (
        "rank id over g order by x asc",
        lambda r, rs, t: r["v"] == 1 + sum(1 for x in _peers(r, rs) if x < r["x"]),
    ),
    "text": ("cast(x as string)", lambda r, rs, t: _close(float(r["v"]), r["x"])),
}


# a WHERE keeping the rows whose `x` passes, plain or through a set
WHERES = ["", " where x > {t}", " where id in (id ? x > {t})"]
# a draw reading only the group is still one value per row (main drew it
# again under a set of its rows: the lookup by `id` once needed it to read `id`)
READS = ["id", "g"]


def _case(seed: int) -> tuple[list[str], str, str]:
    rng = random.Random(seed)
    names = rng.sample(sorted(OUTPUTS), rng.randint(1, 3))
    return names, rng.choice(WHERES), rng.choice(READS)


def _executor(dialect: Dialects, reads: str) -> Executor:
    executor = new_executor(dialect)
    executor.execute_raw_sql("drop table if exists draws")
    executor.execute_raw_sql(DDL[dialect])
    rows = ", ".join(f"({k}, {k % 4})" for k in range(ROWS))
    executor.execute_raw_sql(f"insert into draws values {rows}")
    executor.parse_text(MODEL.format(reads=reads))
    return executor


def _query(names: list[str], where: str, t: float) -> str:
    outputs = ", ".join(
        f"{OUTPUTS[n][0].format(t=t)} as v{i}" for i, n in enumerate(names)
    )
    return f"select id, g, x, {outputs}{where.format(t=t)};"


# chdb is slower per case; a quarter of the seeds still writes every WHERE
@pytest.mark.parametrize(
    "dialect, seed",
    [
        (d, s)
        for d in DIALECTS
        for s in (SEEDS[:10] if d == Dialects.CLICKHOUSE else SEEDS)
    ],
)
def test_volatile_concept_is_one_value(dialect: Dialects, seed: int) -> None:
    names, where, reads = _case(seed)
    t = MEDIAN[dialect]
    executor = _executor(dialect, reads)
    got = executor.execute_text(_query(names, where, t))[-1].fetchall()
    rows = [{"id": r[0], "g": r[1], "x": r[2], "v": r[3:]} for r in got]
    if where:
        assert [r for r in rows if not r["x"] > t] == []
    else:
        assert len(rows) == ROWS
    wrong = [
        (name, row)
        for row in rows
        for i, name in enumerate(names)
        if not OUTPUTS[name][1]({**row, "v": row["v"][i]}, rows, t)
    ]
    assert wrong == []
