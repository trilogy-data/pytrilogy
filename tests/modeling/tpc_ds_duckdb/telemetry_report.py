"""Run the TPC-DS queries under telemetry and write the example reports in
``docs/telemetry_examples``:

    python -m tests.modeling.tpc_ds_duckdb.telemetry_report

``tpc_ds.md`` has one row per query; ``tpc_ds_<query>.md`` and
``tpc_ds_<query>.otlp.jsonl`` are one query in full, as a report and as the
OTLP a collector would receive.
"""

import argparse
import re
import tempfile
from pathlib import Path

from tests.modeling.tpc_ds_duckdb.conftest import _make_engine, working_path
from trilogy import Executor
from trilogy.core.models.environment.environment import Environment
from trilogy.telemetry import (
    Detail,
    InMemoryExporter,
    Operation,
    OTLPFileExporter,
    Resource,
    Span,
    render_markdown,
    span,
    statement_span,
    traced_fetch,
    tracing,
)

OUTPUT = working_path.parents[2] / "docs" / "telemetry_examples"
QUERY_FILE = re.compile(r"^query\d\d\.preql$")
SUBDIRS = {1.0: "memory", 0.1: "memory_sf01", 0.01: "memory_sf001"}
RESOURCE = Resource({"service.name": "trilogy", "trilogy.command": "tpc-ds example"})


def query_files() -> list[Path]:
    return sorted(p for p in working_path.iterdir() if QUERY_FILE.match(p.name))


def run_query(engine: Executor, path: Path) -> None:
    """One query as ``trilogy run`` traces it: a file span holding each
    statement, every statement fetching its rows inside its own span
    (``single_execution._run_single_statement``)."""
    engine.environment = Environment(working_path=working_path)
    with span(path.name, Operation.FILE):
        for statement in engine.parse_text(path.read_text()):
            with statement_span(type(statement).__name__, statement):
                result = engine.execute_statement(statement)
                if result is not None:
                    traced_fetch(result.fetchall)
                engine.collect_query_profile()


def trace_queries(engine: Executor, paths: list[Path]) -> list[Span]:
    exporter = InMemoryExporter()
    with tracing(exporter, "tpc-ds", RESOURCE, detail=Detail.OPERATORS):
        for path in paths:
            try:
                run_query(engine, path)
            except Exception as e:
                print(f"{path.name} failed: {type(e).__name__}")
    return exporter.spans


def subtree(spans: list[Span], name: str) -> list[Span]:
    """The named span and everything under it."""
    keep = {s.span_id for s in spans if s.name == name}
    grew = True
    while grew:
        below = {s.span_id for s in spans if s.parent_span_id in keep}
        grew = not below <= keep
        keep |= below
    return [s for s in spans if s.span_id in keep]


def write_reports(
    spans: list[Span], detail_query: str, output: Path, sf: float
) -> None:
    output.mkdir(parents=True, exist_ok=True)
    (output / "tpc_ds.md").write_text(
        render_markdown(
            spans,
            title=f"TPC-DS (sf={sf:g}, DuckDB): time and rows per query",
            operations=[Operation.RUN, Operation.FILE],
            operators_for=(),
        ),
        encoding="utf-8",
    )
    detail = subtree(spans, detail_query)
    stem = f"tpc_ds_{Path(detail_query).stem}"
    (output / f"{stem}.md").write_text(
        render_markdown(detail, title=f"TPC-DS {detail_query} (sf={sf:g}, DuckDB)"),
        encoding="utf-8",
    )
    otlp = output / f"{stem}.otlp.jsonl"
    otlp.unlink(missing_ok=True)
    OTLPFileExporter(otlp).export(detail, RESOURCE)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sf", type=float, default=1.0, choices=sorted(SUBDIRS))
    parser.add_argument("--detail-query", default="query03.preql")
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as scratch:
        # no debug hook: its logging would be measured as local time
        engine = _make_engine(args.sf, SUBDIRS[args.sf], Path(scratch), debug=False)
        try:
            spans = trace_queries(engine, query_files())
        finally:
            engine.close()
    write_reports(spans, args.detail_query, args.output, args.sf)


if __name__ == "__main__":
    main()
