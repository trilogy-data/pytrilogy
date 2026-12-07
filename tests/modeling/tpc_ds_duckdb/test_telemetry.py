from tests.modeling.tpc_ds_duckdb.telemetry_report import (
    run_query,
    subtree,
    working_path,
)
from trilogy import Executor
from trilogy.telemetry import (
    Detail,
    InMemoryExporter,
    Operation,
    render_markdown,
    summarize,
    tracing,
)


def test_query_telemetry(engine: Executor):
    exporter = InMemoryExporter()
    with tracing(exporter, detail=Detail.OPERATORS):
        run_query(engine, working_path / "query03.preql")
        run_query(engine, working_path / "query07.preql")
    spans = exporter.spans
    files = summarize(spans, [Operation.FILE])
    assert [f.span.name for f in files] == ["query03.preql", "query07.preql"]
    for file in files:
        assert file.span.status.value == "ok"
        assert file.rows_out == file.rows_fetched and file.rows_out
        assert 0 < file.remote_ns < file.total_ns
        assert file.rows_in and file.rows_in > file.rows_out
        assert file.operators

    q3 = subtree(spans, "query03.preql")
    assert len(q3) < len(spans)
    (statement,) = summarize(q3, [Operation.STATEMENT])
    phases = {s.operation for s in q3 if s.parent_span_id == statement.span.span_id}
    assert phases == {"plan", "compile", "query", "fetch"}
    scans = {o.source.rsplit(".", 1)[-1]: o for _, o in statement.operators if o.source}
    assert set(scans) == {"store_sales", "item", "date_dim"}
    sales = scans["store_sales"]
    assert sales.rows_in and sales.rows_out and sales.rows_in > sales.rows_out
    assert "SEQ_SCAN" in render_markdown(q3)
