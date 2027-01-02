"""Type samples and grain checks read by hash, and miss nothing for it."""

import pytest

from trilogy import Dialects, Executor
from trilogy.core.enums import ValidationScope
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.duckdb import DuckDBDialect
from trilogy.execution.validation import datasource as checks
from trilogy.execution.validation.environment import validate_environment

WIDE = 40


def _errors(exec: Executor, text: str) -> list[str]:
    exec.parse_text(text)
    results = validate_environment(
        exec.environment, ValidationScope.DATASOURCES, exec=exec, generate_only=True
    )
    return [str(r.result) for r in results if r.result]


def _executor(monkeypatch, hashed: bool = True) -> Executor:
    if not hashed:
        monkeypatch.setattr(DuckDBDialect, "row_hash", lambda self, columns: None)
    return Dialects.DUCK_DB.default_executor()


def _keys(exec: Executor, rows: str) -> list[str]:
    return _errors(
        exec,
        "key a int; key b string; property <a, b>.v int;\n"
        "datasource t (a: ?a, b: ?b, v) grain (a, b)\n"
        f"query '''SELECT a::int AS a, b::varchar AS b, 1 AS v FROM ({rows})''';",
    )


def test_a_lone_mistyped_value_is_sampled(monkeypatch):
    errors = _errors(
        _executor(monkeypatch),
        "key id int; property id.code int;\n"
        "datasource t (id, code: ?code) grain (id)\n"
        "query '''SELECT range::int AS id, "
        "CASE WHEN range = 49999 THEN 'x' END AS code FROM range(50000)''';",
    )
    assert len(errors) == 1 and "code" in errors[0]


def test_every_column_of_a_wide_table_is_sampled(monkeypatch):
    exec = _executor(monkeypatch)
    names = [f"c{i}" for i in range(WIDE)]
    values = ", ".join(f"'x' AS {name}" for name in names)
    errors = _errors(
        exec,
        "key id int;\n"
        + "\n".join(f"property id.{name} int;" for name in names)
        + f"\ndatasource t (id, {', '.join(names)}) grain (id)\n"
        + f"query '''SELECT 1 AS id, {values}''';",
    )
    assert all(f"local.{name}" in errors[0] for name in names)


def test_nested_values_are_sampled(monkeypatch):
    assert not _errors(
        _executor(monkeypatch),
        "key id int; property id.tags list<string>;\n"
        "datasource t (id, tags: ?tags) grain (id)\n"
        "query '''SELECT range::int AS id, ['a', range::varchar] AS tags "
        "FROM range(500)''';",
    )


@pytest.mark.parametrize("hashed", [True, False])
@pytest.mark.parametrize(
    "rows,holds",
    [
        ("SELECT range AS a, 'x' AS b FROM range(1000)", True),
        ("SELECT range % 999 AS a, 'x' AS b FROM range(1000)", False),
        ("SELECT NULL AS a, 'x' AS b FROM range(2)", False),
        ("SELECT NULL AS a, range AS b FROM range(2)", True),
        ("SELECT 1 AS a, NULL AS b FROM range(2)", False),
        ("SELECT 1 AS a, 'x' AS b WHERE false", True),
    ],
)
def test_grain_check_with_and_without_a_hash(monkeypatch, hashed, rows, holds):
    errors = _keys(_executor(monkeypatch, hashed), rows)
    assert (not errors) == holds, errors
    assert all("conform to grain" in error for error in errors)


@pytest.mark.parametrize("limit", [1, 10_000])
@pytest.mark.parametrize("modulus,holds", [(1000, True), (999, False)])
def test_keys_sharing_a_hash_are_told_apart(monkeypatch, limit, modulus, holds):
    monkeypatch.setattr(checks, "SUSPECT_LIMIT", limit)
    monkeypatch.setattr(
        DuckDBDialect, "row_hash", lambda self, columns: f"(hash({columns[0]}) % 7)"
    )
    errors = _keys(
        _executor(monkeypatch),
        f"SELECT range % {modulus} AS a, 'x' AS b FROM range(1000)",
    )
    assert (not errors) == holds, errors


@pytest.mark.parametrize(
    "setup,address",
    [
        ("CREATE TABLE t (k VARCHAR COLLATE NOCASE)", "address t"),
        (
            "SET default_collation = 'nocase'; CREATE TABLE t (k VARCHAR)",
            "address t",
        ),
        (
            "CREATE TABLE t (k VARCHAR)",
            "query '''SELECT k COLLATE NOCASE AS k FROM t'''",
        ),
        (
            (
                "CREATE TABLE t (k VARCHAR); "
                "CREATE VIEW v AS SELECT k COLLATE NOCASE AS k FROM t"
            ),
            "address v",
        ),
    ],
)
def test_keys_a_collation_holds_equal_repeat(monkeypatch, setup, address):
    exec = _executor(monkeypatch)
    for statement in [*setup.split("; "), "INSERT INTO t VALUES ('a'), ('A')"]:
        exec.execute_raw_sql(statement)
    errors = _errors(exec, f"key k string; datasource src (k) grain (k) {address};")
    assert any("conform to grain" in error for error in errors)


def test_a_dialect_without_a_hash_promises_nothing():
    dialect = BaseDialect()
    assert dialect.row_hash(['"k"']) is None
    assert not dialect.hash_finds_equal_keys(None, "")
