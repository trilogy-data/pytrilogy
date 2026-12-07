from collections.abc import Iterator

import pytest

import trilogy.executor as executor_module
from trilogy import Dialects, Executor
from trilogy.dialect.profile import DuckDBProfiler
from trilogy.engine import EngineConnection
from trilogy.telemetry import (
    Detail,
    InMemoryExporter,
    QueryProfile,
    Span,
    render_markdown,
    summarize,
    tracing,
)
from trilogy.telemetry.model import (
    DB_SYSTEM,
    OPERATOR_TYPE,
    ROWS_AFFECTED,
    ROWS_IN,
    ROWS_OUT,
)

MODEL = """
key a int;
property a.b int;
datasource numbers (a: a, b: b)
grain (a)
query '''select range a, range % 10 b from range(1000)''';
"""

SELECT = "select b, count(a) as c order by b asc limit 5;"

PERSIST = """
auto c <- count(a);
datasource agg (b: b, c: c) grain (b) address agg_table;
persist agg;
"""


@pytest.fixture
def engine() -> Iterator[Executor]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(MODEL)
    yield executor
    executor.close()


def of(spans: list[Span], operation: str) -> list[Span]:
    return [s for s in spans if s.operation == operation]


def test_untraced_execution_emits_nothing(engine: Executor):
    exporter = InMemoryExporter()
    assert len(engine.execute_text(SELECT)[-1].fetchall()) == 5
    assert exporter.spans == []
    assert engine._pending_profile is None


def test_statement_phases_are_spans(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter):
        rows = engine.execute_text(SELECT)[-1].fetchall()
    assert len(rows) == 5
    spans = exporter.spans
    for operation in ("run", "parse", "plan", "statement", "compile", "query"):
        assert of(spans, operation), operation
    assert of(spans, "operator") == []
    (statement,) = of(spans, "statement")
    (query,) = of(spans, "query")
    (compiled,) = of(spans, "compile")
    assert query.parent_span_id == statement.span_id
    assert compiled.parent_span_id == statement.span_id
    assert query.location == "remote" and compiled.location == "local"
    assert query.attributes[DB_SYSTEM] == "duck_db"
    assert statement.duration_ns >= query.duration_ns


def test_operator_detail_reports_rows_per_operator(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter, detail=Detail.OPERATORS):
        rows = engine.execute_text(SELECT)[-1].fetchall()
    (query,) = of(exporter.spans, "query")
    assert query.attributes[ROWS_OUT] == len(rows) == 5
    assert query.attributes[ROWS_IN] == 1000
    operators = of(exporter.spans, "operator")
    ids = {s.span_id for s in operators} | {query.span_id}
    assert operators and all(o.parent_span_id in ids for o in operators)
    assert all(o.start_ns == query.start_ns for o in operators)
    aggregates = [
        o for o in operators if "GROUP_BY" in str(o.attributes[OPERATOR_TYPE])
    ]
    assert [(o.attributes[ROWS_IN], o.attributes[ROWS_OUT]) for o in aggregates] == [
        (1000, 10)
    ]


def test_profile_is_collected_before_the_next_statement(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter, detail=Detail.OPERATORS):
        first = engine.execute_text(SELECT)[-1]
        assert of(exporter.spans, "query") == [] and engine._pending_profile
        assert len(first.fetchall()) == 5
        engine.execute_text("select count(a) as total;")[-1].fetchall()
        engine.collect_query_profile()
        assert engine._pending_profile is None
    queries = of(exporter.spans, "query")
    assert [q.attributes[ROWS_OUT] for q in queries] == [5, 1]


def profiling_setting(engine: Executor) -> str:
    sql = "select value from duckdb_settings() where name = 'enable_profiling'"
    return str(engine.execute_raw_sql(sql).fetchall()[0][0])


def test_profiling_is_switched_off_once_untraced(engine: Executor):
    with tracing(InMemoryExporter(), detail=Detail.OPERATORS):
        engine.execute_text(SELECT)[-1].fetchall()
        assert engine._profiling is True
    assert profiling_setting(engine) != "no_output"
    assert engine._profiling is None
    with tracing(InMemoryExporter(), detail=Detail.OPERATORS):
        engine.execute_text(SELECT)[-1].fetchall()
        with tracing(InMemoryExporter()):
            engine.execute_text(SELECT)[-1].fetchall()
            assert engine._profiling is None


def test_persist_reports_rows_written(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter, detail=Detail.OPERATORS):
        engine.execute_text(PERSIST)
    written = [
        q.attributes[ROWS_AFFECTED]
        for q in of(exporter.spans, "query")
        if ROWS_AFFECTED in q.attributes
    ]
    assert written == [10]
    assert of(exporter.spans, "fetch")
    statement = next(s for s in summarize(exporter.spans) if s.span.name != "run")
    assert statement.rows_written == 10
    assert statement.remote_ns <= statement.total_ns


def test_failed_query_is_an_error_span(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter, detail=Detail.OPERATORS):
        with pytest.raises(Exception, match="no_such_table"):
            engine.execute_raw_sql("select * from no_such_table")
        assert engine.execute_raw_sql("select 1").fetchall() == [(1,)]
    failed, ok = of(exporter.spans, "query")
    assert failed.status.value == "error" and ok.status.value == "ok"


def test_profiling_leaves_writes_committed(tmp_path):
    from trilogy.dialect.config import DuckDBConfig

    path = str(tmp_path / "db.duckdb")
    writer = Dialects.DUCK_DB.default_executor(conf=DuckDBConfig(path=path))
    with tracing(InMemoryExporter(), detail=Detail.OPERATORS):
        writer.execute_text(MODEL + PERSIST)
    writer.close()
    reader = Dialects.DUCK_DB.default_executor(conf=DuckDBConfig(path=path))
    assert reader.execute_raw_sql("select count(*) from agg_table").fetchall() == [
        (10,)
    ]
    reader.close()


def test_engine_without_a_profiler_still_traces():
    exporter = InMemoryExporter()
    executor = Dialects.SQLITE.default_executor()
    with tracing(exporter, detail=Detail.OPERATORS):
        assert executor.execute_raw_sql("select 1").fetchall() == [(1,)]
    assert len(of(exporter.spans, "query")) == 1
    assert of(exporter.spans, "operator") == []
    assert executor._profiling is False


def test_report_renders(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter, detail=Detail.OPERATORS):
        engine.execute_text(SELECT)[-1].fetchall()
    report = render_markdown(exporter.spans, title="T")
    assert report.startswith("# T\n")
    assert "| operator | source | rows in | rows out | cpu ms |" in report
    assert "1,000" in report


class BrokenProfiler:
    def __init__(self, enables: bool) -> None:
        self.enables = enables

    def enable(self, connection: EngineConnection) -> bool:
        if not self.enables:
            raise RuntimeError("no profiles here")
        return True

    def disable(self, connection: EngineConnection) -> None:
        raise RuntimeError("cannot stop")

    def last_profile(self, connection: EngineConnection) -> QueryProfile | None:
        raise RuntimeError("profile lost")


@pytest.mark.parametrize("enables", [True, False])
def test_a_failing_profiler_never_fails_the_query(
    engine: Executor, monkeypatch: pytest.MonkeyPatch, enables: bool
):
    monkeypatch.setattr(
        executor_module, "profiler_for", lambda _: BrokenProfiler(enables)
    )
    exporter = InMemoryExporter()
    with tracing(exporter, detail=Detail.OPERATORS):
        assert len(engine.execute_text(SELECT)[-1].fetchall()) == 5
    assert engine.execute_raw_sql("select 1").fetchall() == [(1,)]
    (query,) = of(exporter.spans, "query")
    assert ROWS_OUT not in query.attributes
    assert of(exporter.spans, "operator") == []
    assert engine._profiling is (None if enables else False)


def test_unprofiled_connections():
    sqlite = Dialects.SQLITE.default_executor()
    profiler = DuckDBProfiler()
    assert profiler.enable(sqlite.connection) is False
    assert profiler.last_profile(sqlite.connection) is None
    profiler.disable(sqlite.connection)
    sqlite._profiling = True
    sqlite._stop_profiling()
    assert sqlite._profiling is None


def test_driver_row_count_is_the_fallback():
    exporter = InMemoryExporter()
    executor = Dialects.SQLITE.default_executor()
    with tracing(exporter):
        executor.execute_raw_sql("create table t (a int)")
        executor.execute_raw_sql("insert into t values (1), (2), (3)")
    assert of(exporter.spans, "query")[-1].attributes[ROWS_AFFECTED] == 3
