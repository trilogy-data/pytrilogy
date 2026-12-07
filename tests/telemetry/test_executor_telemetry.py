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
    query_operators,
    render_markdown,
    summarize,
    tracing,
)
from trilogy.telemetry.model import (
    DB_SYSTEM,
    QUERY_OPERATORS,
    ROWS_AFFECTED,
    ROWS_IN,
    ROWS_OUT,
    STATEMENT_WAIT_NS,
)
from trilogy.telemetry.summary import flatten_operators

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
    (statement,) = of(spans, "statement")
    (query,) = of(spans, "query")
    (compiled,) = of(spans, "compile")
    (plan,) = of(spans, "plan")
    assert QUERY_OPERATORS not in query.attributes
    for phase in (plan, compiled, query):
        assert phase.parent_span_id == statement.span_id
        assert statement.start_ns <= phase.start_ns
        assert phase.end_ns <= statement.end_ns
    assert statement.name == "ProcessedQuery"
    assert STATEMENT_WAIT_NS in statement.attributes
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
    assert {s.operation for s in exporter.spans} == {
        "run",
        "parse",
        "statement",
        "plan",
        "compile",
        "query",
    }
    operators = [o for _, o in flatten_operators(query_operators(query))]
    assert operators[0].rows_out == 5
    aggregates = [o for o in operators if "GROUP_BY" in o.operator_type]
    assert [(o.rows_in, o.rows_out) for o in aggregates] == [(1000, 10)]
    assert all(o.cpu_ns is not None for o in operators)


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
    (query,) = of(exporter.spans, "query")
    assert QUERY_OPERATORS not in query.attributes
    assert executor._profiling is False


def test_report_renders(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter, detail=Detail.OPERATORS):
        engine.execute_text(SELECT)[-1].fetchall()
    report = render_markdown(exporter.spans, title="T")
    assert report.startswith("# T\n")
    assert "| operator | source | rows in | rows out | cpu ms (all threads) |" in report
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
    assert QUERY_OPERATORS not in query.attributes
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


def test_statements_planned_ahead_keep_one_span_each(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter):
        first, second = engine.parse_text(SELECT + "select count(a) as total;")
        engine.execute_statement(second)
        engine.execute_statement(first)
    statements = {s.span_id: s for s in of(exporter.spans, "statement")}
    assert len(statements) == 2
    for operation in ("plan", "query"):
        parents = [s.parent_span_id for s in of(exporter.spans, operation)]
        assert sorted(parents) == sorted(statements)
    summaries = [s for s in summarize(exporter.spans) if s.span.span_id in statements]
    for summary in summaries:
        waited = summary.span.attributes[STATEMENT_WAIT_NS]
        assert 0 < waited < summary.span.duration_ns
        assert summary.total_ns == summary.span.duration_ns - waited


def test_a_statement_planned_and_never_run_is_still_exported(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter):
        engine.generate_sql(SELECT)
    (statement,) = of(exporter.spans, "statement")
    (plan,) = of(exporter.spans, "plan")
    assert plan.parent_span_id == statement.span_id
    assert of(exporter.spans, "query") == []


def test_ephemeral_statements_nest_their_query(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter):
        engine.execute_ephemeral(SELECT)
    (statement,) = of(exporter.spans, "statement")
    (query,) = of(exporter.spans, "query")
    assert query.parent_span_id == statement.span_id
