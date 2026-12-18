from collections.abc import Iterator
from typing import Any

import pytest
from pytest import raises

from trilogy import Dialects, Executor
from trilogy.constants import Rendering
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.environment.environment import Environment
from trilogy.engine import EngineConnection, ExecutionEngine, ResultProtocol


def test_error_not_provided():
    for val in [
        Dialects.PRESTO,
        Dialects.TRINO,
        Dialects.SNOWFLAKE,
        Dialects.DATABRICKS,
    ]:
        with raises(ValueError, match="Config must be provided"):
            val.default_engine()


class _MockResult(ResultProtocol):
    def fetchall(self) -> list[Any]:
        return []

    def keys(self) -> list[str]:
        return []

    def fetchone(self) -> Any | None:
        return None

    def fetchmany(self, size: int) -> list[Any]:
        return []

    def __iter__(self) -> Iterator[Any]:
        return iter([])


class _MockConnection(EngineConnection):
    def execute(self, statement, parameters=None) -> ResultProtocol:
        return _MockResult()


class _MockEngine(ExecutionEngine):
    def connect(self) -> EngineConnection:
        return _MockConnection()


GROUPING_DIALECTS = [
    Dialects.POSTGRES,
    Dialects.BIGQUERY,
    Dialects.SNOWFLAKE,
    Dialects.PRESTO,
    Dialects.TRINO,
    Dialects.CLICKHOUSE,
    Dialects.SQL_SERVER,
    Dialects.DATABRICKS,
]

_SCHEMA = """
key a int;
key b int;
property <a, b>.x int;
datasource test_data (
    a: a,
    b: b,
    x: x
)
grain (a, b)
address test_data;
"""


def _make_executor(dialect: Dialects) -> Executor:
    return Executor(
        dialect=dialect,
        engine=_MockEngine(),
        environment=Environment(),
        rendering=Rendering(parameters=False),
    )


@pytest.mark.parametrize("dialect", GROUPING_DIALECTS)
def test_aggregate_grouping_modes_render(dialect):
    executor = _make_executor(dialect)
    executor.parse_text(_SCHEMA)

    rollup_sql = executor.generate_sql(
        "select *rollup((select a, b, sum(x) as sx), a, b);"
    )[-1]
    cube_sql = executor.generate_sql(
        "select *cube((select a, b, sum(x) as sx), a, b);"
    )[-1]
    grouping_sets_sql = executor.generate_sql(
        "select *grouping_sets((select a, b, sum(x) as sx), (a, b), (a), ());"
    )[-1]

    assert "ROLLUP" in rollup_sql.upper(), rollup_sql
    assert "CUBE" in cube_sql.upper(), cube_sql
    assert "GROUPING SETS" in grouping_sets_sql.upper(), grouping_sets_sql


def test_aggregate_grouping_modes_rejected_on_sqlite():
    executor = _make_executor(Dialects.SQLITE)
    executor.parse_text(_SCHEMA)

    with raises(NotImplementedError, match="aggregate grouping mode"):
        executor.generate_sql("select *rollup((select a, b, sum(x) as sx), a, b);")


# DuckDB's QUALIFY lowering is covered e2e in test_duckdb.py (the mock engine
# can't back its python-datasource setup); these cover generate-only rendering.
QUALIFY_DIALECTS = [
    Dialects.BIGQUERY,
    Dialects.SNOWFLAKE,
    Dialects.PRESTO,
    Dialects.TRINO,
    Dialects.CLICKHOUSE,
    Dialects.DATABRICKS,
]

NO_QUALIFY_DIALECTS = [Dialects.POSTGRES, Dialects.SQLITE, Dialects.SQL_SERVER]

_WINDOW_HAVING = (
    "select a, sum(x) as sx having rank() over (order by sum(x) desc) <= 1;"
)


@pytest.mark.parametrize("dialect", QUALIFY_DIALECTS)
def test_window_in_having_renders_qualify(dialect):
    executor = _make_executor(dialect)
    executor.parse_text(_SCHEMA)

    sql = executor.generate_sql(_WINDOW_HAVING)[-1]
    assert "QUALIFY" in sql.upper(), sql
    assert "HAVING" not in sql.upper(), sql


@pytest.mark.parametrize("dialect", NO_QUALIFY_DIALECTS)
def test_window_in_having_rejected_without_qualify(dialect):
    executor = _make_executor(dialect)
    executor.parse_text(_SCHEMA)

    with raises(InvalidSyntaxException, match="Window functions are not"):
        executor.generate_sql(_WINDOW_HAVING)
