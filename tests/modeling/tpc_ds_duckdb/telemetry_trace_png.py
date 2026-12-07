"""Draw one traced operation as a PNG: its spans on a timeline, coloured by
where the time went, over the engine's operators with their rows.

    python -m tests.modeling.tpc_ds_duckdb.telemetry_trace_png \\
        docs/telemetry_examples/tpc_ds_query03.otlp.jsonl
"""

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.axes import Axes
from matplotlib.patches import Patch

from trilogy.telemetry import Operation, Span, read_spans
from trilogy.telemetry.model import (
    OPERATOR_CPU_NS,
    OPERATOR_SOURCE,
    ROWS_IN,
    ROWS_OUT,
    Location,
)

NS_PER_MS = 1_000_000
LOCAL, REMOTE, CPU = "#257de0", "#f47230", "#84b9f3"
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"


def depths(spans: list[Span]) -> dict[str, int]:
    by_id = {s.span_id: s for s in spans}
    output: dict[str, int] = {}
    for span in spans:
        depth, parent = 0, span.parent_span_id
        while parent in by_id:
            depth, parent = depth + 1, by_id[parent].parent_span_id
        output[span.span_id] = depth
    return output


def tree_order(spans: list[Span]) -> list[Span]:
    """Parents before children, siblings by start then by export order."""
    ids = {s.span_id for s in spans}
    children: dict[str | None, list[Span]] = {}
    for span in spans:
        key = span.parent_span_id if span.parent_span_id in ids else None
        children.setdefault(key, []).append(span)
    ordered: list[Span] = []
    stack = sorted(children.get(None, []), key=lambda s: s.start_ns, reverse=True)
    while stack:
        span = stack.pop()
        ordered.append(span)
        below = children.get(span.span_id, [])
        if span.operation != Operation.QUERY.value:
            below = sorted(below, key=lambda s: s.start_ns)
        stack.extend(reversed(below))
    return ordered


def style(ax: Axes, xlabel: str) -> None:
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(axis="both", length=0, colors=MUTED, labelsize=9)
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_xlabel(xlabel, color=MUTED, fontsize=9)
    ax.invert_yaxis()


def draw_timeline(ax: Axes, spans: list[Span], depth: dict[str, int]) -> None:
    start = min(s.start_ns for s in spans)
    end = max(s.end_ns for s in spans)
    labels = []
    for row, span in enumerate(spans):
        remote = span.location == Location.REMOTE.value
        left = (span.start_ns - start) / NS_PER_MS
        width = span.duration_ns / NS_PER_MS
        ax.barh(row, width, left=left, height=0.56, color=REMOTE if remote else LOCAL)
        ax.text(
            left + width + (end - start) / NS_PER_MS * 0.008,
            row,
            f"{width:,.1f} ms",
            va="center",
            fontsize=9,
            color=TEXT,
        )
        name = "" if span.name == span.operation else f"  {span.name}"
        labels.append("   " * depth[span.span_id] + f"{span.operation}{name}")
    ax.set_yticks(range(len(spans)), labels, fontsize=9, color=TEXT, ha="left")
    ax.tick_params(axis="y", pad=190)
    ax.set_xlim(0, (end - start) / NS_PER_MS * 1.12)
    ax.legend(
        handles=[
            Patch(color=LOCAL, label="local (this process)"),
            Patch(color=REMOTE, label="remote (waiting on the engine)"),
        ],
        loc="lower left",
        bbox_to_anchor=(0, 1.0),
        ncols=2,
        frameon=False,
        fontsize=9,
    )
    style(ax, "ms since the operation started")


def rows_label(span: Span) -> str:
    rows_in, rows_out = span.attributes.get(ROWS_IN), span.attributes.get(ROWS_OUT)
    source = str(span.attributes.get(OPERATOR_SOURCE, "")).rsplit(".", 1)[-1]
    text = f"{rows_in:,} → {rows_out:,} rows"
    return f"{text}   [{source}]" if source else text


def draw_operators(ax: Axes, operators: list[Span], depth: dict[str, int]) -> None:
    base = min(depth[o.span_id] for o in operators)
    cpu = [int(o.attributes.get(OPERATOR_CPU_NS, 0)) / NS_PER_MS for o in operators]
    widest = max(cpu) or 1.0
    labels = []
    for row, (span, value) in enumerate(zip(operators, cpu)):
        ax.barh(row, value, height=0.56, color=CPU)
        ax.text(
            value + widest * 0.012,
            row,
            f"{value:,.1f} ms   {rows_label(span)}",
            va="center",
            fontsize=9,
            color=TEXT,
        )
        labels.append("   " * (depth[span.span_id] - base) + span.name)
    ax.set_yticks(range(len(operators)), labels, fontsize=9, color=TEXT, ha="left")
    ax.tick_params(axis="y", pad=190)
    ax.set_xlim(0, widest * 1.75)
    style(ax, "operator CPU ms, summed across threads (not wall time)")


def render(spans: list[Span], title: str, output: Path) -> None:
    depth = depths(spans)
    ordered = tree_order(spans)
    timeline = [s for s in ordered if s.operation != Operation.OPERATOR.value]
    operators = [s for s in ordered if s.operation == Operation.OPERATOR.value]
    heights = [len(timeline) + 1.5, len(operators) + 1.5] if operators else [1]
    fig, axes = plt.subplots(
        len(heights),
        1,
        figsize=(11, 0.34 * sum(heights) + 1.6),
        height_ratios=heights,
        squeeze=False,
    )
    fig.patch.set_facecolor("white")
    draw_timeline(axes[0][0], timeline, depth)
    axes[0][0].set_title(title, loc="left", fontsize=12, color=TEXT, pad=28)
    if operators:
        draw_operators(axes[1][0], operators, depth)
        axes[1][0].set_title(
            "Engine operators of the query span: rows in → rows out",
            loc="left",
            fontsize=10,
            color=TEXT,
        )
    fig.tight_layout()
    fig.savefig(output, dpi=160)
    plt.close(fig)


def main() -> None:
    source = Path(sys.argv[1])
    output = source.with_name(source.name.replace(".otlp.jsonl", ".png"))
    render(read_spans(source), f"Trace: {source.name}", output)
    print(output)


if __name__ == "__main__":
    main()
