"""Reduced shapes of a concept over `random` drawn more than once per row,
each wrong on main (`formal/Trilogy/Sharing.lean`: `select_twice_redraws`,
`where_redraws`, `twin_scan_redraws`). Each draw is random, so a shape is
checked against its own rows: 200 rows leave no chance of passing by luck."""

from collections.abc import Callable

import pytest

from trilogy import Dialects, Environment

ROWS = 200
TABLE = {
    Dialects.DUCK_DB: f"select id, id % 3 as g, nullif(id % 5, 0) as n from range({ROWS}) t(id)",
    Dialects.SQLITE: (
        "with recursive r(id) as (select 0 union all select id + 1 from r "
        f"where id < {ROWS - 1}) select id, id % 3 as g, nullif(id % 5, 0) as n from r"
    ),
}
# random(n) is a fraction on DuckDB and an integer below n on SQLite
HALF = {Dialects.DUCK_DB: 0.5, Dialects.SQLITE: 500}

Rows = list[tuple]


def _model(dialect: Dialects) -> str:
    return (
        "key id int; property id.g int; property id.n int?; "
        f"datasource d (id: id, g: g, n: ?n) grain (id) "
        f"query '''{TABLE[dialect]}'''; "
        "auto x <- random(1000) + id * 0; auto w <- random(1000) + n * 0; "
        "auto z <- random(1000) + g * 0; "
    )


def _ranked(rows: Rows) -> bool:
    return all(
        r[3] == 1 + sum(1 for q in rows if q[1] == r[1] and q[2] < r[2]) for r in rows
    )


def _of_group(rows: Rows, g: int, f: Callable[[list], float]) -> float:
    return f([r[2] for r in rows if r[1] == g])


SHAPES: dict[str, tuple[str, Callable[[Rows, float], bool]]] = {
    "beside_an_expression": (
        "select id, g, x, x * 2 as y;",
        lambda rows, t: len(rows) == ROWS and all(r[3] == 2 * r[2] for r in rows),
    ),
    "under_a_where": (
        "select id, g, x where x > {t};",
        lambda rows, t: all(r[2] > t for r in rows),
    ),
    "where_on_a_twin": (
        "auto y <- x * 2; select id, g, x, y where x > {t};",
        lambda rows, t: all(r[2] > t and r[3] == 2 * r[2] for r in rows),
    ),
    "two_aggregates": (
        "select id, g, x, sum(x) as s, max(x) as m;",
        lambda rows, t: all(r[2] == r[3] == r[4] for r in rows),
    ),
    "beside_its_group": (
        "select id, g, x, max(x) by g as m;",
        lambda rows, t: all(r[3] == _of_group(rows, r[1], max) for r in rows),
    ),
    "beside_the_total": (
        "select id, g, x, max(x) by * as m;",
        lambda rows, t: all(r[3] == max(q[2] for q in rows) for r in rows),
    ),
    "beside_its_gated_group": (
        "select id, g, x, max(x) by g as m where x > {t};",
        lambda rows, t: all(
            r[2] > t and r[3] == _of_group(rows, r[1], max) for r in rows
        ),
    ),
    "under_a_set_of_its_rows": (
        "select id, g, x where id in (id ? x > {t});",
        lambda rows, t: all(r[2] > t for r in rows),
    ),
    "ranked_under_a_set_of_its_rows": (
        (
            "select id, g, x, rank id over g order by x asc as k "
            "where id in (id ? x > {t});"
        ),
        lambda rows, t: all(r[2] > t for r in rows) and _ranked(rows),
    ),
    "ranked_by_a_group_draw_under_a_set": (
        (
            "select id, g, z, rank id over g order by z asc as k "
            "where id in (id ? z > {t});"
        ),
        lambda rows, t: all(r[2] > t for r in rows) and _ranked(rows),
    ),
    "nullable_under_a_set_of_its_rows": (
        "select id, g, w where id in (id ? w > {t});",
        lambda rows, t: all(r[2] > t for r in rows),
    ),
    "ordered_by_it": (
        "select id, g, x, x * 2 as y order by x asc;",
        lambda rows, t: [r[2] for r in rows] == sorted(r[2] for r in rows)
        and all(r[3] == 2 * r[2] for r in rows),
    ),
    "in_a_union": (
        (
            "with u as union((select id, x, x * 2 as y), "
            "(select id, x, x * 3 as y)) -> (uid, ux, uy); "
            "select u.uid, u.ux, u.uy;"
        ),
        lambda rows, t: {r[0] for r in rows} == set(range(ROWS))
        and all(r[2] in (2 * r[1], 3 * r[1]) for r in rows),
    ),
    "written_as_text": (
        "select id, g, x, cast(x as string) as s;",
        lambda rows, t: all(float(r[3]) == r[2] for r in rows),
    ),
}


@pytest.mark.parametrize("dialect", list(TABLE))
@pytest.mark.parametrize("shape", list(SHAPES))
def test_volatile_concept_drawn_once(dialect: Dialects, shape: str) -> None:
    query, holds = SHAPES[shape]
    t = HALF[dialect]
    executor = dialect.default_executor(environment=Environment())
    rows = executor.execute_text(_model(dialect) + query.format(t=t))[-1].fetchall()
    assert rows and holds(rows, t)


def test_sqlite_materializes_a_draw() -> None:
    """SQLite's flattener inlines a CTE's column into each consumer that
    names it, so a CTE drawing a value is materialized."""
    executor = Dialects.SQLITE.default_executor(environment=Environment())
    sql = executor.generate_sql(_model(Dialects.SQLITE) + "select id, x, x * 2 as y;")[
        -1
    ]
    assert "MATERIALIZED" in sql


def test_one_draw_needs_no_split() -> None:
    """A draw named once renders inline (`Sharing.inlined_once_is_drawn`)."""
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    sql = executor.generate_sql(_model(Dialects.DUCK_DB) + "select id, x;")[-1]
    assert "WITH" not in sql


def test_a_rollup_totals_its_groups_draws() -> None:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    rows = executor.execute_text(
        _model(Dialects.DUCK_DB)
        + "select *rollup((select g, max(x) as m, sum(x) as s), g);"
    )[-1].fetchall()
    total = next(r for r in rows if r[0] is None)
    groups = [r for r in rows if r[0] is not None]
    assert len(groups) == 3
    assert total[1] == max(r[1] for r in groups)
    assert abs(total[2] - sum(r[2] for r in groups)) < 1e-9
