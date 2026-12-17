"""The plan trace's payloads: each step's ``StepData`` (naming its phase), the
snapshots inside it (``ConceptTrace``, ``NodeTrace``, ``CteTrace``...) and the
functions that take them. Snapshots are copies taken at record time, since
the planner mutates its objects afterwards; planner dataclasses recorded
whole (group attrs, buckets, contracts) are snapshotted by ``jsonable``.
Nothing here is read back by the planner.

Loaded only while a recorder is active (``plan_trace``).
"""

from __future__ import annotations

import json
import sys
from contextvars import Token
from copy import copy
from dataclasses import InitVar, dataclass, field
from pathlib import Path
from time import perf_counter
from typing import TYPE_CHECKING, Any

from trilogy.core.processing import plan_trace
from trilogy.core.processing.plan_trace import _ORIGIN_ROOTS
from trilogy.core.processing.plan_trace_records import CteTombstone
from trilogy.core.processing.plan_trace_snapshots import jsonable
from trilogy.core.processing.plan_trace_steps import StepData

if TYPE_CHECKING:
    from trilogy.dialect.base import BaseDialect


_PACKAGE = str(Path(__file__).resolve().parents[2])


# the recorder's own frames are not a step's origin
_TRACE_FILES = frozenset({__file__, plan_trace.__file__})


TRACE_VERSION = 1


# Phase names, in pipeline order. The viewer orders its legend by this list.
PHASES: tuple[str, ...] = (
    "request",
    "concept_graph",
    "keyspace",
    "grouping",
    "group_graph",
    "source",
    "node",
    "join",
    "final",
    "strategy",
    "resolve",
    "ctes",
    "domain",
    "optimizer",
    "sql",
)


@dataclass(frozen=True)
class TraceStep:
    seq: int
    plan: str | None
    phase: str
    title: str
    data: StepData
    # the group being built when this step was recorded, or "FINAL"
    context: str | None
    # planner call path from the plan's entry point to the recording seam
    origin: list[str]
    # planner milliseconds at the step, and since the previous step when timed
    at_ms: float
    ms: float | None


@dataclass(frozen=True)
class PlanScope:
    """One `_build_from_graph` call: the statement's own plan, or a nested one
    (a rowset body)."""

    id: str
    label: str
    depth: int
    parent: str | None
    outputs: list[str]
    conditions: list[str | None]
    # what the parent plan was building when this one opened (a rowset group)
    parent_context: str | None = None


@dataclass
class PlanTrace:
    statement: str | None = None
    dialect: InitVar[BaseDialect | None] = None
    renderer: BaseDialect = field(init=False)
    steps: list[TraceStep] = field(default_factory=list)
    plans: list[PlanScope] = field(default_factory=list)
    _stack: list[str] = field(default_factory=list)
    # one build context per open plan scope (the statement's is the first)
    _contexts: list[str | None] = field(default_factory=lambda: [None])
    # id(QueryDatasource) -> group, noted when the statement's tree resolves
    # holds the datasource so its id is not reused, as `_sourced` does
    _qds_groups: dict[int, tuple[Any, str]] = field(default_factory=dict)
    # id(node) -> (node, context) for every `plan_source` result; the node is
    # held so its id is not reused
    _sourced: dict[int, tuple[Any, str | None]] = field(default_factory=dict)
    # the traced statement's first and last line within `statement`, when
    # `statement` is a whole source file
    statement_lines: tuple[int, int] | None = None
    _removed_ctes: list[CteTombstone] = field(default_factory=list)
    _t0: float = field(default_factory=perf_counter)
    # seconds spent in the recorder, and when the current off-clock span began
    _overhead: float = 0.0
    _off_since: float | None = None
    _last_ms: float = 0.0
    total_ms: float | None = None
    # restores the trace this one was started inside, if any
    _token: Token[PlanTrace | None] | None = None

    def __post_init__(self, dialect: BaseDialect | None) -> None:
        self.renderer = _display_renderer(dialect)

    def clock(self) -> float:
        now = perf_counter() if self._off_since is None else self._off_since
        return (now - self._t0 - self._overhead) * 1000

    @property
    def current_plan(self) -> str | None:
        return self._stack[-1] if self._stack else None

    def push_plan(
        self, label: str, depth: int, outputs: list[str], conditions: list[str | None]
    ) -> str:
        plan_id = f"p{len(self.plans)}"
        self.plans.append(
            PlanScope(
                plan_id,
                label,
                depth,
                self.current_plan,
                outputs,
                conditions,
                self._contexts[-1],
            )
        )
        self._stack.append(plan_id)
        self._contexts.append(None)
        return plan_id

    def pop_plan(self) -> None:
        self._stack.pop()
        self._contexts.pop()

    def record(self, title: str, data: StepData) -> None:
        at = self.clock()
        ms = at - self._last_ms if data.TIMED else None
        self._last_ms = at
        self.steps.append(
            TraceStep(
                len(self.steps) + 1,
                self.current_plan,
                data.PHASE,
                title,
                data,
                self._contexts[-1],
                _origin(),
                round(at, 3),
                None if ms is None else round(ms, 3),
            )
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": TRACE_VERSION,
            "statement": self.statement,
            "statement_lines": self.statement_lines,
            "total_ms": self.total_ms,
            "phases": list(PHASES),
            "plans": jsonable(self.plans),
            "steps": jsonable(self.steps),
        }

    def write(self, path: str | Path) -> Path:
        out = Path(path)
        out.write_text(
            json.dumps(self.to_dict(), ensure_ascii=False, indent=1), encoding="utf-8"
        )
        return out


def _origin() -> list[str]:
    path: list[str] = []
    frame = sys._getframe(2)
    while frame is not None:
        code = frame.f_code
        if code.co_name in _ORIGIN_ROOTS:
            break
        if (
            code.co_filename.startswith(_PACKAGE)
            and code.co_filename not in _TRACE_FILES
            and not code.co_name.startswith(("_trace", "trace_"))
        ):
            path.append(code.co_name)
        frame = frame.f_back  # type: ignore[assignment]
    return path[::-1]


def _display_renderer(renderer: BaseDialect | None) -> BaseDialect:
    """A renderer for expressions outside any CTE. Without a CTE, `render_expr`
    renders an aggregate collapsed over one row (`count` as a 0/1 flag); a
    lineage reads as the grouped aggregate, so this instance renders that."""
    if renderer is None:
        from trilogy.dialect.duckdb import DuckDBDialect

        renderer = DuckDBDialect()
    display = copy(renderer)
    display.FUNCTION_GRAIN_MATCH_MAP = display.FUNCTION_MAP  # type: ignore[misc]
    return display
