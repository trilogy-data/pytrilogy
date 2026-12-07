from pathlib import Path

from trilogy.telemetry import read_spans, summarize

EXAMPLE = (
    Path(__file__).parents[2]
    / "docs"
    / "telemetry_examples"
    / "tpc_ds_query03.otlp.jsonl"
)


def test_the_example_fetches_inside_its_statement():
    spans = read_spans(EXAMPLE)
    by_id = {s.span_id: s for s in spans}
    fetches = [s for s in spans if s.operation == "fetch"]
    assert fetches
    for fetch in fetches:
        assert by_id[fetch.parent_span_id or ""].operation == "statement"
    summaries = {s.span.operation: s for s in summarize(spans)}
    assert summaries["statement"].rows_fetched == summaries["file"].rows_fetched
