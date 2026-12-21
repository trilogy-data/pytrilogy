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
