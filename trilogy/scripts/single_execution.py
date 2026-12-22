from datetime import datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from trilogy import Executor
from trilogy.core.statements.execute import (
    PROCESSED_STATEMENT_TYPES,
    ProcessedQuery,
    ProcessedValidateStatement,
)
from trilogy.dialect.results import ChartResult
from trilogy.execution.outputs import collected_outputs, reset_outputs
from trilogy.execution.report import (
    emit_asset_refresh,
    emit_asset_refresh_query,
    emit_refresh_plan,
    emit_report,
    emit_statement_end,
)
from trilogy.execution.state import RefreshPlan
from trilogy.execution.state import RefreshResult as StateRefreshResult
from trilogy.scripts.common import (
    CompiledQuery,
    ExecutionStats,
    compile_queries,
    require_a_source_of_truth,
    validate_refresh_policy,
)
from trilogy.scripts.dependency import ScriptNode
from trilogy.scripts.display import (
    FETCH_LIMIT,
    RICH_AVAILABLE,
    ResultSet,
    create_progress_context,
    is_agent_mode,
    is_json_mode,
    print_chart_terminal,
    print_info,
    print_results_table,
    print_success,
    print_warning,
    show_asset_assertions,
    show_asset_status_summary,
    show_compiled_queries,
    show_derived_value_scopes,
    show_dry_run_summary,
    show_execution_start,
    show_execution_summary,
    show_root_probe_breakdown,
    show_run_outputs,
    show_statement_result,
    show_statement_type,
    show_watermarks,
    summarize_definitions,
)
from trilogy.telemetry.tracer import statement_span, traced_fetch
from trilogy.utility import safe_open

if TYPE_CHECKING:
    from trilogy.execution.state import ColumnStatsCache, RefreshPolicy, StateStore


def get_statement_type(statement: PROCESSED_STATEMENT_TYPES) -> str:
    """Get the type/class name of a statement."""
    return type(statement).__name__


def execute_single_statement(
    exec: Executor,
    query: PROCESSED_STATEMENT_TYPES,
    idx: int,
    total_queries: int,
    use_progress=False,
    row_limit: int | None = None,
) -> tuple[bool, ResultSet | ChartResult | None, Any, Exception | None]:
    """Execute a single statement and handle results/errors consistently.

    ``row_limit`` caps how many rows are fetched from the cursor for display.
    The query itself executes fully on the dialect engine — this only affects
    the size of the buffered, displayed result set. ``None`` falls back to the
    global ``FETCH_LIMIT``."""
    # Log the statement type before execution
    statement_type = get_statement_type(query)
    if not use_progress:  # Only show type when not using progress bar
        show_statement_type(idx, total_queries, statement_type)

    start_time = datetime.now()
    # ``cap`` is the displayed-rows ceiling — the user-visible truncation
    # point. We *fetch* up to ``DISPLAY_FETCH_CEILING`` rows regardless, so
    # the renderer can both (a) report the actual total and (b) middle-truncate
    # by drawing the tail. Larger result sets are still bounded so a runaway
    # SELECT doesn't stream millions of rows into the agent's context.
    from trilogy.scripts.display_core import DISPLAY_FETCH_CEILING

    cap = FETCH_LIMIT - 1 if row_limit is None else row_limit
    fetch_size = max(cap + 1, DISPLAY_FETCH_CEILING)

    try:
        raw_results = _run_single_statement(exec, query, fetch_size)

        # Handle chart results specially
        if isinstance(raw_results, ChartResult):
            duration = datetime.now() - start_time
            if not use_progress:
                show_statement_result(idx, total_queries, duration, True)
            emit_statement_end(
                idx, total_queries, statement_type, duration.total_seconds(), True
            )
            return True, raw_results, duration, None

        results = raw_results
        if results is not None and isinstance(query, ProcessedQuery):
            results.derived_value_scopes = query.derived_value_scopes
            results.plan_warnings = query.plan_warnings
        # When the result hit its own LIMIT (a biased prefix) and the dialect
        # supports it, ask the dialect to summarize the FULL un-limited result so
        # the stats block is trustworthy. Best-effort: failures fall back silently.
        if (
            results is not None
            and is_json_mode()
            and exec.generator.SUPPORTS_RESULT_SUMMARY
            and isinstance(query, ProcessedQuery)
            and query.limit is not None
            and len(results.rows) >= query.limit
        ):
            try:
                full = exec.generator.summarize_result(query, exec.execute_raw_sql)
            except Exception:
                full = None
            if full is not None:
                results.full_column_stats, results.full_row_count = full

        duration = datetime.now() - start_time

        if not use_progress:
            show_statement_result(idx, total_queries, duration, bool(results))

        emit_statement_end(
            idx, total_queries, statement_type, duration.total_seconds(), True
        )
        return True, results, duration, None

    except Exception as e:
        duration = datetime.now() - start_time

        if not use_progress:
            show_statement_result(idx, total_queries, duration, False, str(e), type(e))

        emit_statement_end(
            idx,
            total_queries,
            statement_type,
            duration.total_seconds(),
            False,
            error=e,
        )
        return False, None, duration, e


def _run_single_statement(
    exec: Executor,
    query: PROCESSED_STATEMENT_TYPES,
    fetch_size: int,
) -> ResultSet | ChartResult | None:
    """Execute and fetch one statement inside its telemetry span."""
    with statement_span(get_statement_type(query), query):
        raw_results = exec.execute_statement(query)
        if isinstance(raw_results, ChartResult):
            return raw_results
        if not raw_results:
            return None
        rows = traced_fetch(partial(raw_results.fetchmany, fetch_size))
        exec.collect_query_profile()
        return ResultSet(rows=list(rows), columns=raw_results.keys())


def _statement_limit(query: PROCESSED_STATEMENT_TYPES) -> int | None:
    """The statement's own ``LIMIT`` (only ``ProcessedQuery`` carries one), so
    the JSON result event can flag a LIMIT-bounded prefix."""
    return query.limit if isinstance(query, ProcessedQuery) else None


def execute_queries_with_progress(
    exec: Executor,
    queries: list[PROCESSED_STATEMENT_TYPES],
    row_limit: int | None = None,
    show_scopes: bool = False,
) -> tuple[Exception | None, int]:
    """Execute queries with a Rich progress bar. Returns ``(exception, total
    result rows)`` — the row total feeds the JSON summary's ``rows`` field."""
    progress = create_progress_context()
    results_to_print = []
    exception = None
    total_rows = 0

    with progress:
        task = progress.add_task("Executing statements...", total=len(queries))

        for idx, query in enumerate(queries):
            statement_type = get_statement_type(query)
            progress.update(
                task, description=f"Statement {idx+1}/{len(queries)} ({statement_type})"
            )

            success, results, duration, error = execute_single_statement(
                exec,
                query,
                idx,
                len(queries),
                use_progress=True,
                row_limit=row_limit,
            )

            if not success:
                exception = error

            # Store results for printing after progress is done
            results_to_print.append(
                (
                    idx,
                    len(queries),
                    duration,
                    success,
                    results,
                    error,
                    _statement_limit(query),
                )
            )
            progress.advance(task)
            if exception:
                break

    # Print all results after progress bar is finished
    for (
        idx,
        total_queries,
        duration,
        success,
        results,
        error,
        q_limit,
    ) in results_to_print:
        if error:
            show_statement_result(
                idx, total_queries, duration, False, str(error), type(error)
            )
        else:
            show_statement_result(idx, total_queries, duration, bool(results))
            if results and not error:
                if isinstance(results, ChartResult):
                    print_chart_terminal(results.data, results.statement)
                else:
                    print_results_table(
                        results, row_limit=row_limit, query_limit=q_limit
                    )
                    if show_scopes:
                        show_derived_value_scopes(results)
                    total_rows += len(results.rows)

    return exception, total_rows


def execute_queries_simple(
    exec: Executor,
    queries: list[PROCESSED_STATEMENT_TYPES],
    row_limit: int | None = None,
    show_scopes: bool = False,
) -> tuple[Exception | None, int]:
    """Execute queries with simple output. Returns ``(exception, total result
    rows)`` — the row total feeds the JSON summary's ``rows`` field."""
    exception = None
    total_rows = 0

    for idx, query in enumerate(queries):
        if len(queries) > 1:
            print_info(f"Executing statement {idx+1} of {len(queries)}...")

        success, results, _duration, error = execute_single_statement(
            exec,
            query,
            idx,
            len(queries),
            use_progress=False,
            row_limit=row_limit,
        )

        if not success:
            exception = error

        if results and not error:
            if isinstance(results, ChartResult):
                print_chart_terminal(results.data, results.statement)
            else:
                print_results_table(
                    results, row_limit=row_limit, query_limit=_statement_limit(query)
                )
                if show_scopes:
                    show_derived_value_scopes(results)
                total_rows += len(results.rows)

    return exception, total_rows


def _no_executable_statements_message(definitions: list[Any]) -> str:
    parsed = (
        f"parsed {len(definitions)} definition statement(s) "
        f"({summarize_definitions(definitions)}) but none produce output"
        if definitions
        else "the script contains no statements"
    )
    return (
        f"Nothing was executed: {parsed}. Did you mean to include a SELECT "
        "statement, or run a refresh on datasources instead?"
    )


def _report_no_executable_statements(definitions: list[Any], start: datetime) -> None:
    """A run that produced no output-producing statement did nothing, whatever
    parsed on the way: definitions (rowset/with/concept/...) register into the
    environment but do nothing on their own, and an import-only or empty body
    does not even do that. All of them report `{ok: true, rows: 0}` — a success
    indistinguishable from a real one.

    Humans get a warning and their exit code: running a declarations file to
    check it parses is a legitimate thing to do, and the run itself did nothing
    wrong. In agent mode it is a hard failure — a warning nobody reads cannot
    stop the retry churn a passing no-op causes."""
    message = _no_executable_statements_message(definitions)
    if not is_agent_mode():
        print_warning(message)
        return

    from trilogy.core.exceptions import NothingExecutedException

    # Emit the failing summary so consumers keyed on it see ok:false rather
    # than the misleading ok:true, rows:0.
    show_execution_summary(0, datetime.now() - start, False, 0)
    raise NothingExecutedException(message)


def execute_run_mode(
    exec: Executor,
    queries: list[PROCESSED_STATEMENT_TYPES],
    row_limit: int | None = None,
    definitions: list[Any] | None = None,
    show_scopes: bool = False,
    dry_run: bool = False,
) -> None:
    """Execute queries in run mode with progress tracking. Under ``dry_run``
    the same statements are compiled and printed, and none of them run."""
    start = datetime.now()
    reset_outputs()
    show_execution_start(len(queries), dry_run=dry_run)

    # Zero executable statements is the whole trigger: an import-only or empty
    # body is as much a no-op as a declarations-only file, and drawing the line
    # between them only made the failure inconsistent. A dry run is held to the
    # same bar -- it compiled nothing, which is the no-op an agent must see.
    if not queries:
        _report_no_executable_statements(definitions or [], start)

    if dry_run:
        compiled = compile_queries(exec, queries)
        show_compiled_queries(compiled)
        show_dry_run_summary(len(compiled), datetime.now() - start)
        return

    # The rich progress bar is chrome that would corrupt the NDJSON stream, so
    # JSON mode always takes the simple (no-progress) execution path.
    progress = (
        create_progress_context()
        if len(queries) > 1 and RICH_AVAILABLE and not is_json_mode()
        else None
    )

    if progress:
        exception, total_rows = execute_queries_with_progress(
            exec, queries, row_limit=row_limit, show_scopes=show_scopes
        )
    else:
        exception, total_rows = execute_queries_simple(
            exec, queries, row_limit=row_limit, show_scopes=show_scopes
        )

    total_duration = datetime.now() - start
    show_execution_summary(len(queries), total_duration, exception is None, total_rows)
    show_run_outputs(collected_outputs())

    if exception:
        raise exception


def execute_integration_mode(exec: Executor) -> None:
    """Execute integration tests (validate environment without mocking)."""
    from trilogy.scripts.common import validate_environment

    validate_environment(exec, mock=False, quiet=False)
    print_success("Integration tests passed successfully!")


def execute_unit_mode(exec: Executor) -> None:
    """Execute unit tests (validate environment with mocked datasources)."""
    from trilogy.scripts.common import validate_environment

    validate_environment(exec, mock=True, quiet=False)
    print_success("Unit tests passed successfully!")


def _plan_and_execute_refresh(
    exec: Executor,
    plan: RefreshPlan,
    quiet: bool,
    dry_run: bool,
    interactive: bool,
    print_watermarks: bool,
    addr_map: dict[str, str],
    name: str,
    stats: ExecutionStats | None = None,
    state_store: "StateStore | None" = None,
) -> StateRefreshResult:
    from trilogy.execution.state import execute_refresh_plan

    emit_refresh_plan(
        scope=name or None,
        assets=plan.refresh_assets,
        addr_lookup=addr_map.get,
        stale_count=len(plan.stale_assets),
        forced_count=len(plan.forced_assets),
        root_assets=plan.root_assets,
        all_assets=plan.all_assets,
    )

    if plan.stale_count == 0 and not quiet:
        suffix = f" in {name}" if name else ""
        print_info(
            f"No stale assets found{suffix} ({plan.root_assets}/{plan.all_assets} root assets)"
        )
    elif not quiet:
        label = "Would refresh" if dry_run else "Found"
        suffix = f" in {name}" if name else ""
        print_warning(f"{label} {plan.stale_count} stale asset(s){suffix}")

    if plan.out_of_scope:
        # Never silent: this run judged them stale and chose not to build them.
        # The report record is what an orchestrator sees — to it, a run that
        # built nothing of its own exits 2 and reads as "up to date".
        stale = sorted(a.datasource_id for a in plan.out_of_scope)
        message = (
            f"{len(stale)} stale imported asset(s) not built: {', '.join(stale)}."
            " Refresh the file that declares them, or pass --include-imports."
        )
        emit_report(
            "warning",
            code="stale_imports_not_built",
            message=message,
            datasources=stale,
        )
        if not quiet:
            print_warning(message)

    if plan.concept_max_watermarks and not quiet:
        show_root_probe_breakdown(plan.root_watermarks, plan.concept_max_watermarks)

    if plan.refresh_assets and not quiet:
        env_max = plan.concept_max_watermarks if print_watermarks else None
        show_asset_status_summary(
            plan.watermarks, addr_map, plan.refresh_assets, env_max=env_max
        )
    elif print_watermarks and not quiet:
        show_watermarks(plan.watermarks, plan.concept_max_watermarks)

    approved = True
    if interactive and plan.refresh_assets:
        import click

        approved = click.confirm("\nProceed with refresh?", default=True)

    if not approved:
        result = StateRefreshResult(
            stale_count=plan.stale_count,
            refreshed_count=0,
            root_assets=plan.root_assets,
            all_assets=plan.all_assets,
        )
    else:

        def on_refresh(asset_id: str, reason: str) -> None:
            emit_asset_refresh(asset_id, addr_map.get(asset_id), reason, dry_run)
            if not quiet:
                label = "Would refresh" if dry_run else "Refreshing"
                print_info(f"  {label} {asset_id}: {reason}")
            show_asset_assertions(
                exec.environment.datasources.get(asset_id),
                asset_id in plan.skip_assertions,
                dry_run,
                quiet,
            )

        def on_refresh_query(ds_id: str, sql: str) -> None:
            emit_asset_refresh_query(ds_id, sql, dry_run)
            if stats is not None:
                stats.compiled_queries.append(CompiledQuery(label=ds_id, sql=sql))
            if dry_run and not quiet:
                print_info(f"\n-- {ds_id}\n{sql}")

        result = execute_refresh_plan(
            exec,
            plan,
            on_refresh=on_refresh,
            on_refresh_query=on_refresh_query,
            dry_run=dry_run,
            state_store=state_store,
        )

    if result.had_stale and not quiet:
        suffix = f" in {name}" if name else ""
        if dry_run:
            print_info(
                f"Dry run: {result.refreshed_count} asset(s) would be refreshed{suffix}"
            )
        elif result.refreshed_count > 0:
            print_success(f"Refreshed {result.refreshed_count} asset(s){suffix}")
        else:
            print_info(f"Refresh skipped by user{' for ' + name if name else ''}")

    return result


def _plan_refresh(
    exec: Executor,
    policy: "RefreshPolicy",
    script: Path | None,
    cache: "ColumnStatsCache | None" = None,
) -> "tuple[RefreshPlan, StateStore | None]":
    """Plan one script, plus the store the plan was read through, for the build
    and the post-run snapshot to continue with."""
    from trilogy.execution.state import (
        RefreshKind,
        create_refresh_plan,
        get_run_stores,
        new_state_store,
    )

    store = new_state_store(cache=cache)
    plan = create_refresh_plan(exec, policy=policy, state_store=store)
    # A refresh script can write anything, so nothing read before one is kept.
    if any(asset.kind == RefreshKind.SCRIPT for asset in plan.refresh_assets):
        return plan, None
    stores = get_run_stores()
    if stores is not None and script is not None:
        stores.keep(script, store)
    return plan, store


def plan_script_refresh(
    exec: Executor,
    policy: "RefreshPolicy",
    script: Path | None,
    cache: "ColumnStatsCache | None" = None,
) -> "tuple[RefreshPlan, StateStore | None]":
    """What refreshing an already-parsed script would build. An empty plan is
    ``trilogy refresh`` exiting 2, so anything answering "does this have work?"
    asks here."""
    validate_refresh_policy(policy, exec.environment)
    plan, store = _plan_refresh(exec, policy, script, cache)
    if not plan.refresh_assets:
        require_a_source_of_truth(
            exec.environment.datasources.values(), plan.watermarks
        )
    return plan, store


def execute_script_for_refresh(
    exec: Executor,
    node: ScriptNode,
    quiet: bool = False,
    print_watermarks: bool = False,
    policy: "RefreshPolicy | None" = None,
    interactive: bool = False,
    dry_run: bool = False,
) -> ExecutionStats:
    """Refresh stale assets in a single script file."""
    from trilogy.execution.state import RefreshPolicy

    policy = policy if policy is not None else RefreshPolicy()
    validation = []
    with safe_open(node.path) as f:
        statements = exec.parse_text(f.read(), root=node.path)
    for x in statements:
        if isinstance(x, ProcessedValidateStatement):
            validation.append(x)

    plan, store = plan_script_refresh(exec, policy, node.path)
    addr_map = {
        ds_id: ds.safe_address for ds_id, ds in exec.environment.datasources.items()
    }
    stats = ExecutionStats(dry_run=dry_run)
    result = _plan_and_execute_refresh(
        exec,
        plan,
        quiet,
        dry_run,
        interactive,
        print_watermarks,
        addr_map,
        node.path.name,
        stats,
        state_store=store,
    )
    stats.update_count = result.refreshed_count

    if not dry_run:
        for x in validation:
            exec.execute_statement(x)

    return stats


def execute_refresh_mode(
    exec: Executor,
    policy: "RefreshPolicy | None" = None,
    print_watermarks: bool = False,
    dry_run: bool = False,
    interactive: bool = False,
    script: Path | None = None,
) -> StateRefreshResult:
    """Execute refresh mode on an already-parsed executor.

    What this builds is scoped by ``policy.build_scope``, which the caller sets
    from the entrypoint (``RefreshParams.policy``) — the entrypoint is not passed
    separately, so there is one place a narrowing can go missing."""
    from trilogy.execution.state import RefreshPolicy

    policy = policy if policy is not None else RefreshPolicy()
    plan, store = plan_script_refresh(exec, policy, script)
    addr_map = {
        ds_id: ds.safe_address for ds_id, ds in exec.environment.datasources.items()
    }
    return _plan_and_execute_refresh(
        exec,
        plan,
        quiet=False,
        dry_run=dry_run,
        interactive=interactive,
        print_watermarks=print_watermarks,
        addr_map=addr_map,
        name="",
        state_store=store,
    )
