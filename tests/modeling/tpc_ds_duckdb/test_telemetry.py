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
from trilogy.telemetry.model import OPERATOR_SOURCE, ROWS_IN, ROWS_OUT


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
    scans = {
        str(s.attributes[OPERATOR_SOURCE]).rsplit(".", 1)[-1]: s
        for s in q3
        if OPERATOR_SOURCE in s.attributes
    }
    assert set(scans) == {"store_sales", "item", "date_dim"}
    sales = scans["store_sales"]
    assert sales.attributes[ROWS_IN] > sales.attributes[ROWS_OUT] > 0
    assert "SEQ_SCAN" in render_markdown(q3)
