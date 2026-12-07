"""Read a trace back as a report: per operation, how long it took, how much
of that was the engine's, and how many rows moved."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Container, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from trilogy.telemetry.model import (
    QUERY_OPERATORS,
    ROWS_AFFECTED,
    ROWS_FETCHED,
    ROWS_IN,
    ROWS_OUT,
    STATEMENT_WAIT_NS,
    Location,
    Operation,
    OperatorStats,
    Span,
    Status,
    decode_operators,
)
from trilogy.telemetry.otlp import decode_traces

NS_PER_MS = 1_000_000


@dataclass
class OperationSummary:
    span: Span
    depth: int
    remote_ns: int = 0
    rows_in: int | None = None
    rows_out: int | None = None
    rows_written: int | None = None
    rows_fetched: int | None = None
    # each query's executed plan, flattened: (depth, operator)
    operators: list[tuple[int, OperatorStats]] = field(default_factory=list)

    @property
    def total_ns(self) -> int:
        """Time the operation was being worked on: a statement planned ahead
        of its turn does not count the time it then sat waiting."""
        waited = _int_attribute(self.span, STATEMENT_WAIT_NS) or 0
        return max(self.span.duration_ns - waited, 0)

    @property
    def local_ns(self) -> int:
        return max(self.total_ns - self.remote_ns, 0)


def read_spans(path: Path) -> list[Span]:
    """Every span in an OTLP/JSON lines file."""
    spans: list[Span] = []
    with Path(path).open(encoding="utf-8") as f:
        for line in f:
            if line.strip():
                spans.extend(decode_traces(json.loads(line)))
    return spans


def _int_attribute(span: Span, key: str) -> int | None:
    value = span.attributes.get(key)
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _children(spans: Iterable[Span]) -> dict[str | None, list[Span]]:
    children: dict[str | None, list[Span]] = defaultdict(list)
    for span in spans:
        children[span.parent_span_id].append(span)
    for siblings in children.values():
        siblings.sort(key=lambda s: s.start_ns)
    return children


def _descendants(
    span: Span, children: dict[str | None, list[Span]], depth: int = 0
) -> Iterable[tuple[int, Span]]:
    for child in children.get(span.span_id, []):
        yield depth, child
        yield from _descendants(child, children, depth + 1)


def flatten_operators(
    operators: Sequence[OperatorStats], depth: int = 0
) -> Iterable[tuple[int, OperatorStats]]:
    for operator in operators:
        yield depth, operator
        yield from flatten_operators(operator.children, depth + 1)


def query_operators(query: Span) -> list[OperatorStats]:
    """The executed plan a query span carries, if it was profiled."""
    encoded = query.attributes.get(QUERY_OPERATORS)
    return decode_operators(encoded) if isinstance(encoded, str) else []


def _sum(total: int | None, value: int | None) -> int | None:
    return total if value is None else (total or 0) + value


def _add_query_rows(summary: OperationSummary, query: Span) -> None:
    """Sources read and rows written add up across an operation's queries;
    its output is whatever the last of them produced."""
    summary.rows_in = _sum(summary.rows_in, _int_attribute(query, ROWS_IN))
    summary.rows_written = _sum(
        summary.rows_written, _int_attribute(query, ROWS_AFFECTED)
    )
    rows = _int_attribute(query, ROWS_OUT)
    summary.rows_out = rows if rows is not None else summary.rows_out
    summary.operators.extend(flatten_operators(query_operators(query)))


def _remote_ns(span: Span, children: dict[str | None, list[Span]]) -> int:
    """Time under a span that was not this process's. A remote span counts
    whole: one inside it (a script the engine ran) is part of that time."""
    if span.location == Location.REMOTE.value:
        return span.duration_ns
    return sum(_remote_ns(c, children) for c in children.get(span.span_id, []))


def summarize_span(
    span: Span, children: dict[str | None, list[Span]], depth: int
) -> OperationSummary:
    summary = OperationSummary(span=span, depth=depth)
    summary.remote_ns = _remote_ns(span, children)
    if span.operation == Operation.SOURCE.value:
        summary.rows_out = _int_attribute(span, ROWS_OUT)
    for _, child in _descendants(span, children):
        operation = child.operation
        if operation == Operation.QUERY.value:
            _add_query_rows(summary, child)
        if operation == Operation.FETCH.value:
            fetched = _int_attribute(child, ROWS_FETCHED) or 0
            summary.rows_fetched = (summary.rows_fetched or 0) + fetched
    return summary


DEFAULT_OPERATIONS = (
    Operation.RUN,
    Operation.FILE,
    Operation.ASSET,
    Operation.STATEMENT,
    Operation.SOURCE,
)


def summarize(
    spans: Sequence[Span],
    operations: Sequence[Operation] | None = None,
) -> list[OperationSummary]:
    """One summary per span of the given operations, in tree order."""
    wanted = {o.value for o in operations or DEFAULT_OPERATIONS}
    known = {s.span_id for s in spans}
    children = _children(spans)
    roots = [s for s in spans if s.parent_span_id not in known]
    roots.sort(key=lambda s: s.start_ns)
    output: list[OperationSummary] = []
    for root in roots:
        for depth, span in [(0, root), *_descendants(root, children, 1)]:
            if span.operation in wanted:
                output.append(summarize_span(span, children, depth))
    return output


def _ms(ns: int) -> str:
    return f"{ns / NS_PER_MS:,.1f}"


def _count(value: int | None) -> str:
    return "" if value is None else f"{value:,}"


def _table(headers: Sequence[str], rows: Iterable[Sequence[str]]) -> list[str]:
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines.extend("| " + " | ".join(row) + " |" for row in rows)
    return lines


def _operation_row(summary: OperationSummary) -> list[str]:
    span = summary.span
    share = summary.remote_ns / summary.total_ns if summary.total_ns else 0.0
    return [
        "&nbsp;&nbsp;" * summary.depth + span.name,
        span.operation or "",
        _ms(summary.total_ns),
        _ms(summary.remote_ns),
        _ms(summary.local_ns),
        f"{share:.0%}",
        _count(summary.rows_in),
        _count(summary.rows_out),
        _count(summary.rows_written),
        _count(summary.rows_fetched),
        "error" if span.status == Status.ERROR else "ok",
    ]


def _operator_row(depth: int, operator: OperatorStats) -> list[str]:
    return [
        "&nbsp;&nbsp;" * depth + operator.name,
        operator.source or "",
        _count(operator.rows_in),
        _count(operator.rows_out),
        "" if operator.cpu_ns is None else _ms(operator.cpu_ns),
    ]


def render_markdown(
    spans: Sequence[Span],
    title: str = "Telemetry report",
    operations: Sequence[Operation] = DEFAULT_OPERATIONS,
    operators_for: Container[str] | None = None,
) -> str:
    """One row per operation, then an operator table for each statement, or
    for each listed operation named in ``operators_for`` when that is given."""
    summaries = summarize(spans, operations)
    lines = [f"# {title}", ""]
    lines += _table(
        [
            "operation",
            "kind",
            "total ms",
            "remote ms",
            "local ms",
            "remote %",
            "rows in",
            "rows out",
            "rows written",
            "rows fetched",
            "status",
        ],
        (_operation_row(s) for s in summaries),
    )
    for summary in summaries:
        if not summary.operators or not _shows_operators(summary.span, operators_for):
            continue
        lines += ["", f"## {summary.span.name} operators", ""]
        lines += _table(
            ["operator", "source", "rows in", "rows out", "cpu ms (all threads)"],
            (_operator_row(depth, o) for depth, o in summary.operators),
        )
    return "\n".join(lines) + "\n"


def _shows_operators(span: Span, operators_for: Container[str] | None) -> bool:
    if operators_for is None:
        return span.operation == Operation.STATEMENT.value
    return span.name in operators_for
