"""Score an agent run: parse the JSONL trace into harness metrics, and check
each generated query against the benchmark's reference query (``PRAGMA
<extension>(n)``, where ``<extension>`` is supplied by the BenchmarkSpec)."""

from __future__ import annotations

import json
import time
from collections import Counter
from dataclasses import dataclass, field
from itertools import pairwise
from pathlib import Path

# Row comparison lives in the trilogy package so the eval harness and the
# `validate ... matches` agent-validation loop grade with identical semantics.
# The move also fixed the asymmetric exact-integer carve-out that false-failed
# whole-dollar sums >= 1e6 (q66): numeric cells now compare with the same
# relative tolerance on both sides.
from trilogy.execution.validation.rows import rows_equal_tolerant as _results_equal

# Markers a truncated tool result carries: ``truncate_middle`` on the Trilogy
# toolset, the SQL toolset's row cap. Counted per tool_result body.
_TRUNCATION_MARKERS = ("...[truncated ", "<hidden ")

# Messy-warehouse pre-aggregated tables are named ``fact_agg_*`` by
# convention (see tpcds_agent/warehouse/aggregates.sql). Benchmarks without
# such tables simply never match.
AGGREGATE_TABLE_MARKER = "fact_agg_"


@dataclass
class ToolOutputStats:
    """Distribution of tool-result body sizes per tool name."""

    count: int = 0
    truncated: int = 0
    total_chars: int = 0
    max_chars: int = 0

    @property
    def avg_chars(self) -> float:
        return self.total_chars / self.count if self.count else 0.0

    @property
    def truncation_rate(self) -> float:
        return self.truncated / self.count if self.count else 0.0


@dataclass
class AgentMetrics:
    iterations: int = 0
    tool_calls_total: int = 0
    tool_calls_by_name: dict[str, int] = field(default_factory=dict)
    trilogy_subcommands: dict[str, int] = field(default_factory=dict)
    tool_results_total: int = 0
    tool_errors: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    # Prompt tokens the provider served from its prompt cache (subset of
    # prompt_tokens; 0 when the provider/agent didn't report it). Cached
    # input is billed at ~1/10 the miss price, so raw totals overstate the
    # cost of paths dominated by re-billed stable context.
    cached_prompt_tokens: int = 0
    # Submit-reviewer activity. `reviewer_kickbacks` (NOT_DONE verdicts) should
    # stay low — each one is a forced re-loop; a high count signals the reviewer
    # is over-firing (false positives) and burning agent budget.
    reviewer_verdicts: int = 0
    reviewer_kickbacks: int = 0
    farewell: str = ""
    # Per-tool response-size distribution. The dominant exploration cost
    # signal is "how often did the response come back truncated, forcing the
    # agent to re-issue a similar call".
    tool_output_stats: dict[str, ToolOutputStats] = field(default_factory=dict)
    # Per-tool count of calls whose arguments matched a prior call in the same
    # query (signal: the agent is looping on the same exploration step).
    repeated_calls_by_name: dict[str, int] = field(default_factory=dict)
    # Maximal runs of consecutive `trilogy agent-info ...` calls. Each item is
    # the routed topic (`index`, `query`, `authoring`, `syntax example ...`).
    # This exposes whether an agent followed the root directory into a useful
    # drilldown before doing unrelated work.
    agent_info_sequences: list[list[str]] = field(default_factory=list)
    agent_info_transitions: dict[str, int] = field(default_factory=dict)
    agent_info_directory_calls: int = 0
    agent_info_directory_followups: int = 0

    @property
    def tool_success_rate(self) -> float:
        if self.tool_results_total == 0:
            return 1.0
        return 1.0 - self.tool_errors / self.tool_results_total


@dataclass
class QueryResult:
    id: int
    # pass      — candidate result set matches the TPC-DS reference
    # fail      — query ran cleanly but the result set differs
    # error     — engine threw (parse / generate_sql / execute / reference)
    # missing   — no query file produced (agent never wrote one)
    # timeout   — agent subprocess hit its wall-clock limit; overrides
    #             fail/error/missing, but not `pass`
    # exhausted — agent gave up after its --max-iterations budget (CLI
    #             exits with EXIT_ITERATION_EXHAUSTED=2). A "the model
    #             couldn't get there in N turns" signal, distinct from a
    #             real crash; overrides fail/error/missing.
    # crashed   — agent subprocess exited non-zero without timing out and
    #             without the exhaustion exit code (provider transport
    #             failure, unhandled exception, OOM, ...); overrides
    #             fail/error/missing, but not `pass` or `timeout`. Distinct
    #             from `error` so the report tells the operator "agent
    #             died" vs "scoring engine threw".
    status: str
    ref_rows: int = 0
    cand_rows: int = 0
    generated_sql_len: int = 0
    detail: str = ""
    # Wall-clock of executing the candidate / reference SQL during scoring
    # (fetchall included). The performance half of the eval: a candidate that
    # resolved to a pre-aggregated table should beat the raw-fact reference.
    cand_ms: int = 0
    ref_ms: int = 0
    # Executed candidate SQL referenced a pre-aggregated warehouse table
    # (AGGREGATE_TABLE_MARKER). For Trilogy candidates this reflects compiled
    # datasource *selection*, which the agent never sees.
    used_aggregate: bool = False


def _is_error_result(name: str, result: str) -> bool:
    """Classify a tool_result string as a failure."""
    if name == "trilogy":
        first = result.splitlines()[0].strip() if result.strip() else ""
        return first != "exit_code: 0"
    low = result.lower()
    return (
        "error:" in low
        or result.startswith("Unknown tool")
        or "refused:" in result
        or " raised " in result
    )


def _call_signature(name: str, args: dict) -> str:
    """Stable, JSON-serialisable signature for a tool call (name + arguments).
    For `trilogy`, we key on the args list specifically — that's what determines
    whether two calls are the same exploration step. Other tools key on the
    full args dict."""
    if name == "trilogy":
        return json.dumps({"name": name, "args": args.get("args")}, sort_keys=True)
    return json.dumps({"name": name, "args": args}, sort_keys=True, default=str)


def _agent_info_topic(name: str, args: dict) -> str | None:
    if name != "trilogy":
        return None
    cli_args = args.get("args") or []
    if not isinstance(cli_args, list) or not cli_args or cli_args[0] != "agent-info":
        return None
    parts = [str(part).strip() for part in cli_args[1:] if str(part).strip()]
    return " ".join(parts) if parts else "index"


def parse_agent_log(log_path: Path) -> AgentMetrics:
    """Aggregate the agent's ``--log-file`` JSONL trace into harness metrics."""
    m = AgentMetrics()
    by_name: Counter[str] = Counter()
    subcommands: Counter[str] = Counter()
    stats: dict[str, ToolOutputStats] = {}
    repeated: Counter[str] = Counter()
    seen_signatures: dict[str, str] = {}
    pending_call_name: list[tuple[str, str]] = []  # (name, signature) queue
    agent_info_chain: list[str] = []

    def flush_agent_info_chain() -> None:
        if not agent_info_chain:
            return
        m.agent_info_sequences.append(list(agent_info_chain))
        agent_info_chain.clear()

    if not log_path.exists():
        return m

    for line in log_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue

        etype = event.get("type")
        if etype == "llm_response":
            m.iterations += 1
            usage = event.get("usage") or {}
            m.prompt_tokens += usage.get("prompt_tokens") or 0
            m.completion_tokens += usage.get("completion_tokens") or 0
            m.total_tokens += usage.get("total_tokens") or 0
            m.cached_prompt_tokens += usage.get("cached_prompt_tokens") or 0
        elif etype == "tool_call":
            name = str(event.get("name", "?"))
            by_name[name] += 1
            m.tool_calls_total += 1
            args = event.get("arguments") or {}
            safe_args = args if isinstance(args, dict) else {}
            topic = _agent_info_topic(name, safe_args)
            if topic is None:
                flush_agent_info_chain()
            else:
                agent_info_chain.append(topic)
            sig = _call_signature(name, safe_args)
            if sig in seen_signatures.values():
                repeated[name] += 1
            seen_signatures[f"{name}#{m.tool_calls_total}"] = sig
            pending_call_name.append((name, sig))
            if name == "trilogy":
                cli_args = safe_args.get("args") or []
                if isinstance(cli_args, list) and cli_args:
                    subcommands[str(cli_args[0])] += 1
            elif name == "return_control_to_user":
                msg = safe_args.get("message")
                if isinstance(msg, str):
                    m.farewell = msg
        elif etype == "reviewer_verdict":
            m.reviewer_verdicts += 1
            if not event.get("is_done"):
                m.reviewer_kickbacks += 1
        elif etype == "tool_result":
            m.tool_results_total += 1
            name = str(event.get("name", "?"))
            result = str(event.get("result") or "")
            if _is_error_result(name, result):
                m.tool_errors += 1
            bucket = stats.setdefault(name, ToolOutputStats())
            bucket.count += 1
            bucket.total_chars += len(result)
            bucket.max_chars = max(bucket.max_chars, len(result))
            if any(marker in result for marker in _TRUNCATION_MARKERS):
                bucket.truncated += 1
            # Drain matching pending call (FIFO) — pairing isn't strictly
            # necessary for the aggregates we record, but keeps queue bounded.
            if pending_call_name:
                pending_call_name.pop(0)

    flush_agent_info_chain()
    transitions: Counter[str] = Counter()
    for sequence in m.agent_info_sequences:
        for source, destination in pairwise(sequence):
            transitions[f"{source} -> {destination}"] += 1
        m.agent_info_directory_calls += sequence.count("index")
        m.agent_info_directory_followups += sum(
            source == "index" and destination != "index"
            for source, destination in pairwise(sequence)
        )
    m.agent_info_transitions = dict(transitions)
    m.tool_calls_by_name = dict(by_name)
    m.trilogy_subcommands = dict(subcommands)
    m.tool_output_stats = stats
    m.repeated_calls_by_name = dict(repeated)
    return m


def aggregate_metrics(metrics_list: list[AgentMetrics]) -> AgentMetrics:
    """Sum per-query AgentMetrics into one — for the per-query (chunked) eval
    where each query is a fresh agent invocation. The last non-empty farewell
    wins (arbitrary but stable)."""
    agg = AgentMetrics()
    by_name: Counter[str] = Counter()
    subcmds: Counter[str] = Counter()
    repeated: Counter[str] = Counter()
    output_stats: dict[str, ToolOutputStats] = {}
    for m in metrics_list:
        agg.iterations += m.iterations
        agg.tool_calls_total += m.tool_calls_total
        agg.tool_results_total += m.tool_results_total
        agg.tool_errors += m.tool_errors
        agg.prompt_tokens += m.prompt_tokens
        agg.completion_tokens += m.completion_tokens
        agg.total_tokens += m.total_tokens
        agg.cached_prompt_tokens += m.cached_prompt_tokens
        agg.reviewer_verdicts += m.reviewer_verdicts
        agg.reviewer_kickbacks += m.reviewer_kickbacks
        by_name.update(m.tool_calls_by_name)
        subcmds.update(m.trilogy_subcommands)
        repeated.update(m.repeated_calls_by_name)
        agg.agent_info_sequences.extend(m.agent_info_sequences)
        agg.agent_info_directory_calls += m.agent_info_directory_calls
        agg.agent_info_directory_followups += m.agent_info_directory_followups
        for tool, s in m.tool_output_stats.items():
            bucket = output_stats.setdefault(tool, ToolOutputStats())
            bucket.count += s.count
            bucket.truncated += s.truncated
            bucket.total_chars += s.total_chars
            bucket.max_chars = max(bucket.max_chars, s.max_chars)
        if m.farewell:
            agg.farewell = m.farewell
    agg.tool_calls_by_name = dict(by_name)
    agg.trilogy_subcommands = dict(subcmds)
    agg.repeated_calls_by_name = dict(repeated)
    info_transitions: Counter[str] = Counter()
    for m in metrics_list:
        info_transitions.update(m.agent_info_transitions)
    agg.agent_info_transitions = dict(info_transitions)
    agg.tool_output_stats = output_stats
    return agg


def metrics_to_dict(m: AgentMetrics) -> dict:
    """Serialize per-query AgentMetrics for storage in report.json, so a later
    spliced run can re-aggregate the full benchmark without re-parsing logs."""
    return {
        "iterations": m.iterations,
        "tool_calls_total": m.tool_calls_total,
        "tool_calls_by_name": dict(m.tool_calls_by_name),
        "trilogy_subcommands": dict(m.trilogy_subcommands),
        "tool_results_total": m.tool_results_total,
        "tool_errors": m.tool_errors,
        "prompt_tokens": m.prompt_tokens,
        "completion_tokens": m.completion_tokens,
        "total_tokens": m.total_tokens,
        "cached_prompt_tokens": m.cached_prompt_tokens,
        "reviewer_verdicts": m.reviewer_verdicts,
        "reviewer_kickbacks": m.reviewer_kickbacks,
        "farewell": m.farewell,
        "repeated_calls_by_name": dict(m.repeated_calls_by_name),
        "agent_info_sequences": [list(sequence) for sequence in m.agent_info_sequences],
        "agent_info_transitions": dict(m.agent_info_transitions),
        "agent_info_directory_calls": m.agent_info_directory_calls,
        "agent_info_directory_followups": m.agent_info_directory_followups,
        "tool_output_stats": {
            tool: {
                "count": s.count,
                "truncated": s.truncated,
                "total_chars": s.total_chars,
                "max_chars": s.max_chars,
            }
            for tool, s in m.tool_output_stats.items()
        },
    }


def metrics_from_dict(d: dict) -> AgentMetrics:
    """Inverse of :func:`metrics_to_dict`."""
    return AgentMetrics(
        iterations=d.get("iterations", 0),
        tool_calls_total=d.get("tool_calls_total", 0),
        tool_calls_by_name=dict(d.get("tool_calls_by_name", {})),
        trilogy_subcommands=dict(d.get("trilogy_subcommands", {})),
        tool_results_total=d.get("tool_results_total", 0),
        tool_errors=d.get("tool_errors", 0),
        prompt_tokens=d.get("prompt_tokens", 0),
        completion_tokens=d.get("completion_tokens", 0),
        total_tokens=d.get("total_tokens", 0),
        cached_prompt_tokens=d.get("cached_prompt_tokens", 0),
        reviewer_verdicts=d.get("reviewer_verdicts", 0),
        reviewer_kickbacks=d.get("reviewer_kickbacks", 0),
        farewell=d.get("farewell", ""),
        repeated_calls_by_name=dict(d.get("repeated_calls_by_name", {})),
        agent_info_sequences=[
            list(sequence) for sequence in d.get("agent_info_sequences", [])
        ],
        agent_info_transitions=dict(d.get("agent_info_transitions", {})),
        agent_info_directory_calls=d.get("agent_info_directory_calls", 0),
        agent_info_directory_followups=d.get("agent_info_directory_followups", 0),
        tool_output_stats={
            tool: ToolOutputStats(
                count=s.get("count", 0),
                truncated=s.get("truncated", 0),
                total_chars=s.get("total_chars", 0),
                max_chars=s.get("max_chars", 0),
            )
            for tool, s in d.get("tool_output_stats", {}).items()
        },
    )


def _find_query_file(workspace: Path, idx: int) -> Path | None:
    # `.preql` (Trilogy categories) is checked before `.sql` (no-Trilogy SQL
    # baselines); a given run only produces one of them, so order is moot in
    # practice and just makes a stray file deterministic.
    for name in (
        f"query{idx:02d}.preql",
        f"query{idx}.preql",
        f"query{idx:02d}.sql",
        f"query{idx}.sql",
    ):
        candidate = workspace / name
        if candidate.exists():
            return candidate
    return None


def _last_sql_statement(text: str) -> str:
    """Last non-empty ``;``-delimited statement. Agent SQL answers are a single
    statement; this mirrors ``generate_sql``'s ``statements[-1]`` for the rare
    multi-statement file. Naive split (no string-literal awareness) is fine for
    benchmark answers, which don't embed ``;`` in literals."""
    parts = [s.strip() for s in text.split(";")]
    nonempty = [s for s in parts if s]
    return nonempty[-1] if nonempty else ""


def make_scoring_engine(
    db_path: Path,
    workspace: Path,
    extension: str,
    enable_python_datasources: bool = False,
):
    """Build a Trilogy executor on the workspace's duckdb, with the benchmark's
    extension loaded. Reusable across per-query scoring calls so we don't pay
    engine setup + extension load on every query.

    Ordinary benchmark scoring opens read-only. Python datasources need a
    writable connection to install DuckDB's ``uv_run`` macro, so script suites
    opt into a writable scorer; the caller already serialises scoring."""
    from trilogy import Dialects
    from trilogy.core.models.environment.environment import Environment
    from trilogy.dialect.config import DuckDBConfig

    engine = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=workspace),
        conf=DuckDBConfig(
            path=str(db_path),
            read_only=not enable_python_datasources,
            enable_python_datasources=enable_python_datasources,
        ),
    )
    if extension:
        engine.execute_raw_sql(f"INSTALL {extension}; LOAD {extension};")
    return engine


def score_query(
    engine,
    workspace: Path,
    idx: int,
    extension: str,
    params: dict | None = None,
    custom_refs_dir: Path | None = None,
) -> QueryResult:
    """Score a single query — for live dashboard updates that don't want to
    wait for the whole run to finish before grading. ``params`` is the same
    shape as the prompt JSON's ``params`` field (``{name: {type, value}}``)
    and is injected into the executor's environment before generation."""
    return _score_one(
        engine,
        workspace,
        idx,
        extension,
        params=params,
        custom_refs_dir=custom_refs_dir,
    )


def _score_subprocess_target(
    db_path: str,
    reference_db_path: str | None,
    workspace: str,
    idx: int,
    extension: str,
    params: dict | None,
    custom_refs_dir: str | None,
    enable_python_datasources: bool,
    conn,
) -> None:
    """Run in a spawned child: build a fresh engine and score one query. Sends
    ``("ok", QueryResult)`` or ``("err", message)`` back over the pipe. Isolating
    scoring in a killable process is what lets the parent bound a hung
    `generate_sql` loop or a runaway DuckDB query with a hard timeout."""
    try:
        engine = make_scoring_engine(
            Path(db_path),
            Path(workspace),
            extension,
            enable_python_datasources=enable_python_datasources,
        )
        reference_engine = (
            make_scoring_engine(
                Path(reference_db_path),
                Path(custom_refs_dir) if custom_refs_dir else Path(workspace),
                extension,
            )
            if reference_db_path
            else None
        )
        result = _score_one(
            engine,
            Path(workspace),
            idx,
            extension,
            params=params,
            custom_refs_dir=Path(custom_refs_dir) if custom_refs_dir else None,
            reference_engine=reference_engine,
        )
        conn.send(("ok", result))
    except Exception as exc:  # pragma: no cover - serialised back to parent
        conn.send(("err", f"{type(exc).__name__}: {exc}"))
    finally:
        conn.close()


def score_query_timed(
    db_path: Path,
    workspace: Path,
    idx: int,
    extension: str,
    timeout: float,
    params: dict | None = None,
    custom_refs_dir: Path | None = None,
    enable_python_datasources: bool = False,
    reference_db_path: Path | None = None,
) -> QueryResult:
    """Score one query in a child process bounded by ``timeout`` seconds. A
    hang in `generate_sql` (planner loop) or DuckDB execution can no longer
    block the worker (and, under the shared scoring lock, the whole run) — on
    timeout the child is killed and the query is graded ``error``."""
    import multiprocessing as mp

    ctx = mp.get_context("spawn")
    parent_conn, child_conn = ctx.Pipe(duplex=False)
    proc = ctx.Process(
        target=_score_subprocess_target,
        args=(
            str(db_path),
            str(reference_db_path) if reference_db_path else None,
            str(workspace),
            idx,
            extension,
            params,
            str(custom_refs_dir) if custom_refs_dir else None,
            enable_python_datasources,
            child_conn,
        ),
        daemon=True,
    )
    proc.start()
    child_conn.close()  # only the child writes
    try:
        if parent_conn.poll(timeout):
            kind, payload = parent_conn.recv()
            proc.join(5)
            if kind == "ok":
                return payload
            return QueryResult(id=idx, status="error", detail=f"score: {payload}")
        # Timed out — kill the child so its DB connection / lock is released.
        proc.terminate()
        proc.join(5)
        if proc.is_alive():
            proc.kill()
            proc.join(5)
        return QueryResult(
            id=idx,
            status="error",
            detail=f"scoring timed out after {timeout:g}s (likely planner loop "
            "or runaway query)",
        )
    finally:
        parent_conn.close()


def apply_timeout(result: QueryResult, timed_out: bool) -> QueryResult:
    """Promote a non-passing result to ``status='timeout'`` when the agent
    subprocess hit its wall-clock limit. A passing query is left alone — the
    agent happened to produce a correct file before being killed."""
    if not timed_out or result.status == "pass":
        return result
    detail = result.detail or "agent timed out"
    if "timed out" not in detail.lower():
        detail = f"agent timed out (was: {result.status}) — {detail}"
    result.status = "timeout"
    result.detail = detail
    return result


def apply_exhausted(
    result: QueryResult, exit_code: int, timed_out: bool
) -> QueryResult:
    """Promote a non-passing, non-timeout result to ``status='exhausted'`` when
    the agent CLI gave up after its --max-iterations budget (signalled by
    exit code ``EXIT_ITERATION_EXHAUSTED``, currently 2). Distinct from
    ``crashed`` — the process exited cleanly, the model just didn't get
    there in N turns."""
    from trilogy.scripts.agent import EXIT_ITERATION_EXHAUSTED

    if timed_out or exit_code != EXIT_ITERATION_EXHAUSTED or result.status == "pass":
        return result
    detail = result.detail or "agent exhausted iteration budget"
    if "exhausted" not in detail.lower():
        detail = f"agent exhausted iterations (was: {result.status}) — {detail}"
    result.status = "exhausted"
    result.detail = detail
    return result


def apply_crash(result: QueryResult, exit_code: int, timed_out: bool) -> QueryResult:
    """Promote a non-passing, non-timeout, non-exhausted result to
    ``status='crashed'`` when the agent subprocess exited non-zero. Timeout
    takes precedence (it's how we kill the subprocess in the first place),
    iteration exhaustion is handled separately by :func:`apply_exhausted`,
    and ``pass`` wins — a correct query file written before the crash is
    still a correct answer."""
    from trilogy.scripts.agent import EXIT_ITERATION_EXHAUSTED

    if (
        timed_out
        or exit_code == 0
        or exit_code == EXIT_ITERATION_EXHAUSTED
        or result.status == "pass"
    ):
        return result
    detail = result.detail or "agent exited non-zero"
    if "agent crashed" not in detail.lower():
        detail = f"agent crashed (exit {exit_code}, was: {result.status}) — {detail}"
    result.status = "crashed"
    result.detail = detail
    return result


def score_queries(
    db_path: Path,
    workspace: Path,
    ids: list[int],
    extension: str,
    custom_refs_dir: Path | None = None,
) -> list[QueryResult]:
    """Run each agent-produced query against ``db_path`` and compare results to
    the benchmark's reference for that query id (``query<id>.preql`` vs
    ``PRAGMA <extension>(<id>)``, or a custom ``.sql`` file from
    ``custom_refs_dir`` when present)."""
    engine = make_scoring_engine(db_path, workspace, extension)
    return [
        _score_one(engine, workspace, idx, extension, custom_refs_dir=custom_refs_dir)
        for idx in ids
    ]


def _load_reference(
    engine, idx: int, extension: str, custom_refs_dir: Path | None
) -> list:
    """Reference rows for query ``idx``. Prefers ``<custom_refs_dir>/query<NN>.sql``
    (raw SQL against the source tables) when present — used to override the
    built-in PRAGMA template for prompts whose default filter values yield
    empty results at our scale factor. Falls back to ``PRAGMA <extension>(<idx>)``."""
    if custom_refs_dir is not None:
        for name in (f"query{idx:02d}.sql", f"query{idx}.sql"):
            sql_path = custom_refs_dir / name
            if sql_path.exists():
                sql = sql_path.read_text(encoding="utf-8")
                return list(engine.execute_raw_sql(sql).fetchall())
        for name in (f"query{idx:02d}.preql", f"query{idx}.preql"):
            query_path = custom_refs_dir / name
            if query_path.exists():
                from trilogy.core.models.environment.environment import Environment

                engine.environment = Environment(working_path=custom_refs_dir)
                statements = engine.generate_sql(query_path.read_text(encoding="utf-8"))
                if not statements:
                    raise ValueError(f"{query_path.name} produced no SQL")
                return list(engine.execute_raw_sql(statements[-1]).fetchall())
    return list(engine.execute_raw_sql(f"PRAGMA {extension}({idx});").fetchall())


def _score_one(
    engine,
    workspace: Path,
    idx: int,
    extension: str,
    params: dict | None = None,
    custom_refs_dir: Path | None = None,
    reference_engine=None,
) -> QueryResult:
    from trilogy.core.models.environment.environment import Environment

    query_file = _find_query_file(workspace, idx)
    if query_file is None:
        return QueryResult(id=idx, status="missing", detail="no query file produced")

    text = query_file.read_text(encoding="utf-8")
    if query_file.suffix == ".sql":
        # No-Trilogy baseline: the candidate IS SQL — execute it directly,
        # skipping the Trilogy transpile step.
        sql = _last_sql_statement(text)
        if not sql:
            return QueryResult(id=idx, status="error", detail="query file is empty")
    else:
        try:
            engine.environment = Environment(working_path=workspace)
            if params:
                engine.environment.set_parameters(
                    **{name: spec.get("value") for name, spec in params.items()}
                )
            statements = engine.generate_sql(text)
        except Exception as exc:
            return QueryResult(
                id=idx,
                status="error",
                detail=f"generate_sql: {type(exc).__name__}: {exc}",
            )
        if not statements:
            return QueryResult(
                id=idx,
                status="error",
                detail="query file produced no executable statement (empty?)",
            )
        sql = statements[-1]

    used_aggregate = AGGREGATE_TABLE_MARKER in sql
    try:
        cand_start = time.perf_counter()
        candidate = list(engine.execute_raw_sql(sql).fetchall())
        cand_ms = round((time.perf_counter() - cand_start) * 1000)
    except Exception as exc:
        return QueryResult(
            id=idx,
            status="error",
            generated_sql_len=len(sql),
            used_aggregate=used_aggregate,
            detail=f"execute: {type(exc).__name__}: {exc}",
        )

    try:
        ref_start = time.perf_counter()
        reference = _load_reference(
            reference_engine or engine, idx, extension, custom_refs_dir
        )
        ref_ms = round((time.perf_counter() - ref_start) * 1000)
    except Exception as exc:
        return QueryResult(
            id=idx,
            status="error",
            generated_sql_len=len(sql),
            cand_ms=cand_ms,
            used_aggregate=used_aggregate,
            detail=f"reference load failed: {exc}",
        )

    passed = _results_equal(candidate, reference)
    return QueryResult(
        id=idx,
        status="pass" if passed else "fail",
        ref_rows=len(reference),
        cand_rows=len(candidate),
        generated_sql_len=len(sql),
        cand_ms=cand_ms,
        ref_ms=ref_ms,
        used_aggregate=used_aggregate,
        detail="" if passed else "result set differs from reference",
    )
