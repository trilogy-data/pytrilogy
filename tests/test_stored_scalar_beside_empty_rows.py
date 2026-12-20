"""A keyed source's rows beside a stored `<*>` property keep the source's rows
and mint none when it is empty (issue #1366)."""

from datetime import datetime

import pytest

from trilogy import Dialects
from trilogy.core.models.environment.environment import Environment

THROUGH = datetime(2026, 1, 1)
QUERY = "select tree_id, city, through;"


def _model(rows: str, watermark: str, where: str) -> str:
    return f"""
key tree_id string;
property tree_id.city string;
property <*>.through datetime;

root datasource wm (through: through)
query '''select timestamp '2026-01-01' as through {watermark}''';

root datasource rows (tree_id: tree_id, city: city)
grain (tree_id)
query '''select 'a' as tree_id, 'X' as city {rows}'''
{where};
"""


def _run(rows: str = "", watermark: str = "", where: str = ""):
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(_model(rows, watermark, where))
    sql = executor.generate_sql(QUERY)[-1]
    return sql, [tuple(r) for r in executor.execute_text(QUERY)[-1].fetchall()]


WHERES = ["", "where city = 'X'"]


@pytest.mark.parametrize("where", WHERES)
def test_empty_source_beside_stored_scalar_writes_no_row(where: str):
    sql, rows = _run(rows="where false", where=where)
    assert "FULL JOIN" not in sql, sql
    assert rows == []


@pytest.mark.parametrize("where", WHERES)
def test_empty_stored_scalar_keeps_the_source_rows(where: str):
    sql, rows = _run(watermark="where false", where=where)
    assert "FULL JOIN" not in sql, sql
    assert rows == [("a", "X", None)]


@pytest.mark.parametrize("where", WHERES)
def test_source_rows_carry_the_stored_scalar(where: str):
    _, rows = _run(where=where)
    assert rows == [("a", "X", THROUGH)]


def test_persisted_target_from_empty_source_has_no_null_key(tmp_path):
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=tmp_path)
    )
    executor.parse_text(_model("where false", "", "") + f"""
datasource out (tree_id: tree_id, city: city, through: through)
grain (tree_id)
file `{(tmp_path / "out.parquet").as_posix()}`;
""")
    executor.update_datasource(executor.environment.datasources["out"])
    written = executor.execute_raw_sql(
        f"select * from read_parquet('{(tmp_path / 'out.parquet').as_posix()}')"
    ).fetchall()
    assert written == []
