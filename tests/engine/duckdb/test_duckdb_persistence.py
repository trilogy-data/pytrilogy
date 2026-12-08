from pathlib import Path

import duckdb
import pytest

from trilogy import Dialects, Environment
from trilogy.dialect.config import DuckDBConfig

SETUP = """
key i int;
property i.n string;
datasource raw (i:i, n:n) grain(i) address raw_t;
"""


def _executor(path: Path, working_path: Path):
    return Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=working_path),
        conf=DuckDBConfig(path=str(path)),
    )


def _tables(path: Path) -> set[str]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return {
            r[0]
            for r in con.execute("select table_name from duckdb_tables()").fetchall()
        }
    finally:
        con.close()


def _rows(path: Path, sql: str) -> list[tuple]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "persist.duckdb"


def test_persist_survives_executor_close(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec.execute_raw_sql(
        "CREATE TABLE raw_t AS SELECT 1 AS i, 'a' AS n UNION ALL SELECT 2, 'b'"
    )
    exec.execute_text(SETUP + "persist p into out_t from select i, n;")
    exec.close()

    assert {"raw_t", "out_t"} <= _tables(db_path)

    reader = _executor(db_path, tmp_path)
    assert reader.execute_raw_sql("select count(*) from out_t").fetchall() == [(2,)]
    reader.close()


def test_persist_result_readable_after_commit(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec.execute_raw_sql("CREATE TABLE raw_t AS SELECT 1 AS i, 'a' AS n")
    results = exec.execute_text(SETUP + "persist p into out_t from select i, n;")
    assert [tuple(r) for r in results[-1].fetchall()] == [(1,)]
    exec.close()


def test_raw_sql_statement_survives_close(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec.execute_text("raw_sql('''CREATE TABLE from_raw (i int)''');")
    exec.close()
    assert "from_raw" in _tables(db_path)


def test_create_statement_survives_close(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec.execute_text(SETUP + "create datasources raw;")
    exec.close()
    assert "raw_t" in _tables(db_path)


def test_sql_file_survives_close(db_path, tmp_path):
    script = tmp_path / "setup.sql"
    script.write_text("CREATE TABLE from_file (i int)")
    exec = _executor(db_path, tmp_path)
    exec.execute_file(script)
    exec.close()
    assert "from_file" in _tables(db_path)


def test_explicit_transaction_still_rolls_back(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec.connection.begin()
    exec.execute_raw_sql("CREATE TABLE scratch (i int)")
    exec.connection.rollback()
    exec.close()
    assert "scratch" not in _tables(db_path)


def test_reconnect_to_existing_db_still_persists(db_path, tmp_path):
    """A second executor against the same file must still commit its writes.

    Connect-time setup skips the guard-macro write when the macro is already
    defined, which is exactly the case on every connection after the first. That
    check is a read, and a read that leaves a transaction open makes every later
    write look caller-managed — so close() discards it while the caller is told
    the write succeeded.
    """
    first = _executor(db_path, tmp_path)
    first.execute_raw_sql("CREATE TABLE raw_t AS SELECT 1 AS i, 'a' AS n")
    first.close()

    second = _executor(db_path, tmp_path)
    assert not second.connection.in_transaction()
    second.execute_text(SETUP + "persist p into out_t from select i, n;")
    second.close()

    assert "out_t" in _tables(db_path)
    assert _rows(db_path, "select count(*) from out_t") == [(1,)]


def test_concurrent_executors_share_one_database(db_path, tmp_path):
    """Directory-wide probes build executors on a thread pool.

    Against one on-disk warehouse they all run the same connect-time setup DDL,
    and DuckDB aborts the losers of a catalog write race. In-memory databases
    never showed this: each executor owns a private catalog.
    """
    import concurrent.futures

    seed = _executor(db_path, tmp_path)
    seed.execute_raw_sql("CREATE TABLE raw_t AS SELECT 1 AS i, 'a' AS n")
    seed.close()

    def connect_and_read() -> int:
        exec = _executor(db_path, tmp_path)
        try:
            return exec.execute_raw_sql("select count(*) from raw_t").fetchall()[0][0]
        finally:
            exec.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        assert [
            f.result() for f in [pool.submit(connect_and_read) for _ in range(8)]
        ] == [1] * 8


def test_persist_commits_immediately(db_path, tmp_path):
    # duckdb locks the file while a writer is open, so durability mid-session is
    # asserted on transaction state rather than a second connection.
    exec = _executor(db_path, tmp_path)
    exec.execute_raw_sql("CREATE TABLE raw_t AS SELECT 1 AS i, 'a' AS n")
    exec.execute_text(SETUP + "persist p into out_t from select i, n;")
    assert not exec.connection.in_transaction()
    exec.close()


def test_failed_overwrite_keeps_old_rows_and_a_usable_connection(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec.execute_write_sql("CREATE TABLE out_t AS SELECT 1 AS i, 'keep' AS n")
    exec.execute_write_sql(
        "CREATE VIEW raw_t AS SELECT 2 AS i, "
        "CASE WHEN i > 0 THEN error('boom') ELSE 'x' END AS n"
    )
    with pytest.raises(Exception, match="boom"):
        exec.execute_text(SETUP + "persist p into out_t from select i, n;")
    assert not exec.connection.in_transaction()
    assert exec.execute_raw_sql("select * from out_t").fetchall() == [(1, "keep")]
    exec.close()
    assert _rows(db_path, "select * from out_t") == [(1, "keep")]


def test_failed_read_leaves_a_usable_connection(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec.execute_write_sql(
        "CREATE VIEW raw_t AS SELECT 2 AS i, "
        "CASE WHEN i > 0 THEN error('boom') ELSE 'x' END AS n"
    )
    with pytest.raises(Exception, match="boom"):
        exec.execute_raw_sql("select * from raw_t").fetchall()
    assert not exec.connection.in_transaction()
    assert exec.execute_raw_sql("select 1").fetchall() == [(1,)]
    exec.close()


def test_rollback_leaves_a_caller_owned_transaction_alone(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec.execute_write_sql("CREATE TABLE out_t AS SELECT 1 AS i, 'keep' AS n")
    exec.execute_write_sql(
        "CREATE VIEW raw_t AS SELECT 2 AS i, "
        "CASE WHEN i > 0 THEN error('boom') ELSE 'x' END AS n"
    )
    exec.connection.begin()
    with pytest.raises(Exception, match="boom"):
        exec.execute_text(SETUP + "persist p into out_t from select i, n;")
    assert exec.connection.in_transaction()
    exec.connection.rollback()
    assert exec.execute_raw_sql("select * from out_t").fetchall() == [(1, "keep")]
    exec.close()


def test_rollback_without_an_owned_transaction_is_a_no_op(db_path, tmp_path):
    exec = _executor(db_path, tmp_path)
    exec._rollback_transaction()
    assert not exec.connection.in_transaction()
    exec.close()


def test_extension_setup_is_serialized_across_executors(tmp_path):
    """INSTALL and CREATE EXTENSION REPOSITORY write shared files under
    ~/.duckdb; on a cold directory concurrent executors race on them."""
    import concurrent.futures
    import threading
    import time
    from unittest.mock import patch

    from trilogy.executor import Executor

    active = 0
    peak = 0
    guard = threading.Lock()

    def slow_setup(self, sql, *args, **kwargs):
        nonlocal active, peak
        with guard:
            active += 1
            peak = max(peak, active)
        time.sleep(0.02)
        with guard:
            active -= 1

    executors = [
        Dialects.DUCK_DB.default_executor(
            environment=Environment(working_path=tmp_path)
        )
        for _ in range(4)
    ]
    with (
        patch.object(Executor, "execute_raw_sql", slow_setup),
        concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool,
    ):
        for f in [pool.submit(e._execute_setup_ddl, "INSTALL x;") for e in executors]:
            f.result()
    for e in executors:
        e.close()
    assert peak == 1


def test_cold_vgi_setup_installs_once_and_loads_per_connection(tmp_path):
    """The installed-version check must share the write's lock, or every cold
    executor sees no build and FORCE INSTALLs it again."""
    import concurrent.futures
    import time
    from unittest.mock import patch

    from trilogy.dialect.duckdb import VGI_EXTENSION_VERSION
    from trilogy.executor import Executor

    installed: list[str] = []
    executed: list[str] = []

    def fake_installed(connection, state="loaded"):
        return installed[0] if installed else None

    def fake_setup(self, sql, *args, **kwargs):
        executed.append(sql)
        if "FORCE INSTALL" in sql:
            time.sleep(0.02)
            installed.append(VGI_EXTENSION_VERSION)

    executors = [
        Dialects.DUCK_DB.default_executor(
            environment=Environment(working_path=tmp_path)
        )
        for _ in range(4)
    ]
    for e in executors:
        e.config = DuckDBConfig(
            enable_python_datasources=True, python_datasource_transport="vgi"
        )
    with (
        patch("trilogy.dialect.duckdb.loaded_vgi_version", fake_installed),
        patch.object(Executor, "execute_raw_sql", fake_setup),
        concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool,
    ):
        for f in [pool.submit(e._setup_duckdb_python_datasources) for e in executors]:
            f.result()
    for e in executors:
        e.close()
    assert sum("FORCE INSTALL" in sql for sql in executed) == 1
    assert sum(sql.count("LOAD vgi;") for sql in executed) == 4
