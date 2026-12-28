"""A value selected beside rows is kept when the rows are empty: one row with
NULL keys, unless a filter rejects it (issue #1366, `trilogy.core.padding`)."""

from datetime import datetime
from pathlib import Path

import pytest

from trilogy import Dialects
from trilogy.core.models.environment.environment import Environment
from trilogy.execution.assertions import DatasourceAssertionError

THROUGH = datetime(2026, 1, 1)


def _model(rows: str) -> str:
    return f"""
key tree_id string;
property tree_id.city string;
property <*>.through datetime;
const one <- 1;

root datasource wm (through: through)
query '''select timestamp '2026-01-01' as through''';

root datasource rows (tree_id: tree_id, city: city)
grain (tree_id)
query '''select 'a' as tree_id, 'X' as city {rows}''';
"""


def _rows(query: str, rows: str = "where false") -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(_model(rows))
    return [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]


@pytest.mark.parametrize(
    "query, expected",
    [
        ("select tree_id;", []),
        ("select tree_id, one;", [(None, 1)]),
        ("select tree_id, one * 2 as two;", [(None, 2)]),
        ("select tree_id, through;", [(None, THROUGH)]),
        ("select tree_id, count(tree_id) by * as n;", [(None, 0)]),
        ("select tree_id, max(tree_id) by * as m;", [(None, None)]),
        ("select tree_id, one, count(tree_id) by * as n;", [(None, 1, 0)]),
        ("select count(tree_id) by * as n;", [(0,)]),
        ("select count(tree_id) as n;", [(0,)]),
        ("select max(tree_id) as m;", [(None,)]),
    ],
)
def test_selected_value_beside_empty_rows(query: str, expected: list[tuple]):
    assert _rows(query) == expected


@pytest.mark.parametrize(
    "query, expected",
    [
        ("select tree_id, one;", [("a", 1)]),
        ("select tree_id, through;", [("a", THROUGH)]),
        ("select tree_id, count(tree_id) by * as n;", [("a", 1)]),
    ],
)
def test_rows_present_are_not_padded(query: str, expected: list[tuple]):
    assert _rows(query, rows="") == expected


@pytest.mark.parametrize(
    "query, expected",
    [
        ("select tree_id, through where city = 'Y';", []),
        ("select tree_id, one where city = 'Y';", []),
        ("select tree_id, count(tree_id) by * as n where city = 'Y';", [(None, 0)]),
        ("select count(tree_id) as n where city = 'Y';", [(0,)]),
    ],
)
def test_filter_rejecting_rows_pads_only_beside_a_total(
    query: str, expected: list[tuple]
):
    assert _rows(query, rows="") == expected


def _refresh(tmp_path: Path, rows: str, where: str = "") -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=tmp_path)
    )
    target = (tmp_path / "out.parquet").as_posix()
    executor.parse_text(_model(rows) + f"""
datasource out (tree_id: tree_id, city: city, through: through)
grain (tree_id)
file `{target}`
{where};
""")
    executor.update_datasource(executor.environment.datasources["out"])
    return executor.execute_raw_sql(
        f"select * from read_parquet('{target}')"
    ).fetchall()


def test_refresh_refuses_a_padded_null_key(tmp_path: Path):
    with pytest.raises(DatasourceAssertionError, match="NULL on every grain key"):
        _refresh(tmp_path, "where false")
    assert not (tmp_path / "out.parquet").exists()


def test_refresh_with_a_key_filter_builds_no_row(tmp_path: Path):
    assert _refresh(tmp_path, "where false", "where tree_id is not null") == []


def test_refresh_of_present_rows_is_unchanged(tmp_path: Path):
    assert _refresh(tmp_path, "") == [("a", "X", THROUGH)]


def _build(rows: str, target: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(f"""
key id int;
property id.x int;
key z int;
property <*>.through int;
root datasource t (id: id, x: x, z: ?z) grain (id)
query '''select * from (values {rows}) as t(id, x, z)''';
root datasource w (through: through) query '''select 99 as through''';
auto total <- count(id) by *;
{target}
""")
    built = executor.execute_raw_sql("select * from out_t").fetchall()
    return sorted((tuple(r) for r in built), key=str)


@pytest.mark.parametrize("value, shown", [("total", 2), ("through", 99)])
@pytest.mark.parametrize(
    "rows, keys",
    [
        ("(1, 10, 5), (2, 20, null)", [5, None]),
        ("(1, 10, null::int), (2, 20, null)", [None]),
    ],
)
def test_a_null_group_of_real_rows_is_built(value, shown, rows, keys):
    columns = f"(z: z, {value}: {value}) grain (z)"
    built = _build(rows, f"datasource o {columns} address out_t; persist o;")
    assert built == [(k, shown) for k in keys]


def test_a_padded_key_is_refused_beside_a_total():
    with pytest.raises(DatasourceAssertionError, match="NULL on every grain key"):
        _build(
            "(1, 10, 5)",
            "persist o into out_t from where x > 1000 select z, count(id) by * as n;",
        )


@pytest.mark.parametrize(
    "target",
    [
        (
            "datasource o (z: z, total: total) grain (z) address out_t"
            " where z is not null; persist o where x > 1000;"
        ),
        (
            "persist o into out_t from where x > 1000 select z, total"
            " having z is not null;"
        ),
    ],
    ids=["datasource where", "select having"],
)
def test_the_filters_the_refusal_names_build_no_row(target):
    assert _build("(1, 10, 5)", target) == []


def test_the_refusal_says_the_selects_where_does_not_help():
    with pytest.raises(DatasourceAssertionError, match="own `where` keeps the padded"):
        _build(
            "(1, 10, 5)",
            "persist o into out_t from where x > 1000 and z is not null"
            " select z, total;",
        )


@pytest.mark.parametrize(
    "rows, expected", [("where false", [(0,)]), ("", [(1,)])], ids=["empty", "rows"]
)
def test_refresh_of_a_global_count_writes_its_one_row(
    tmp_path: Path, rows: str, expected: list[tuple]
):
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=tmp_path)
    )
    target = (tmp_path / "total.parquet").as_posix()
    executor.parse_text(_model(rows) + f"""
auto trees <- count(tree_id) by *;
datasource totals (trees: trees)
file `{target}`;
""")
    executor.update_datasource(executor.environment.datasources["totals"])
    built = executor.execute_raw_sql(f"select * from read_parquet('{target}')")
    assert built.fetchall() == expected
