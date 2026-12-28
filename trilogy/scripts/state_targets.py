"""``trilogy state --targets``: would refreshing each of these build anything?

One process tree answers for thousands of (entrypoint, params) targets, which is
what an orchestrator needs to skip the runs that would only report "up to date".
The verdict is ``refresh``'s own plan, never a second opinion: a file is planned
by ``plan_script_refresh`` and a directory by ``probe_directory_state``, both
through one ``SharedReadings`` per process, so no source or asset is read twice for
the same params. Also shared are DuckDB connections with their extensions loaded,
and python datasource scripts (``dialect/script_pool.py``).

A verdict of ``unknown``, or no line at all, means "run it".
"""

from __future__ import annotations

import json
import multiprocessing
import os
import tempfile
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field, replace
from enum import Enum
from functools import partial
from multiprocessing.queues import Queue
from pathlib import Path
from queue import Empty
from threading import local
from typing import TYPE_CHECKING, Any

from trilogy.execution.state.readings import SharedReadings
from trilogy.scripts.common import (
    CLIRuntimeParams,
    RefreshParams,
    create_environment,
    create_executor_for_script,
    merge_runtime_config,
    resolve_input_information,
)
from trilogy.scripts.dependency import ScriptNode

if TYPE_CHECKING:
    from trilogy import Executor
    from trilogy.dialect.enums import Dialects
    from trilogy.dialect.script_pool import ScriptPool
    from trilogy.execution.config import RuntimeConfig
    from trilogy.execution.envs import EnvActivation

# Probes wait on the network far more than they compute.
THREADS_PER_PROCESS = 8
MAX_REASON = 500


class Verdict(str, Enum):
    FRESH = "fresh"
    STALE = "stale"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class Target:
    key: str
    entrypoint: str
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class TargetVerdict:
    key: str
    verdict: Verdict
    reason: str | None = None

    def to_line(self) -> str:
        return json.dumps({**asdict(self), "verdict": self.verdict.value}) + "\n"


def read_targets(path: Path) -> list[Target]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError(f"{path} must hold a JSON list of targets")  # noqa: TRY004
    targets = [Target(**entry) for entry in raw]
    repeated = len(targets) - len({t.key for t in targets})
    if repeated:
        raise ValueError(f"{path} repeats {repeated} target key(s)")
    return targets


class TargetProber:
    """Judges targets on the threads of one process, a warm executor each."""

    def __init__(
        self,
        cli_params: CLIRuntimeParams,
        config: RuntimeConfig,
        edialect: Dialects,
        pool: ScriptPool | None,
    ):
        self.cli_params = cli_params
        self.config = config
        self.edialect = edialect
        self.pool = pool
        self.readings = SharedReadings()
        self._local = local()

    def _open(self, path: Path, params: tuple[str, ...]) -> Executor:
        from trilogy.dialect.duckdb import DuckDBDialect

        executor = create_executor_for_script(
            ScriptNode(path=path),
            params,
            self.cli_params.conn_args,
            self.edialect,
            self.cli_params.debug,
            self.config,
            self.cli_params.debug_file,
        )
        if isinstance(executor.generator, DuckDBDialect):
            executor.generator.script_pool = self.pool
        return executor

    def _executor(self, path: Path, params: tuple[str, ...]) -> Executor:
        """This thread's connection, looking at a new environment."""
        from trilogy.execution.envs import datasource_transform_from_active
        from trilogy.scripts.environment import parse_env_params

        warm: Executor | None = self._local.__dict__.get("executor")
        # A startup script defines concepts in the environment it runs in, so
        # each target needs its own run of it.
        if warm is None or self.config.startup_trilogy:
            self.discard()
            warm = self._local.executor = self._open(path, params)
            return warm
        warm.environment = create_environment(
            path.parent, parse_env_params(params), self.config
        )
        warm.datasource_transform = datasource_transform_from_active(path.parent)
        return warm

    def discard(self) -> None:
        executor = self._local.__dict__.pop("executor", None)
        if executor is not None:
            executor.close()

    def _is_fresh(self, target: Target, path: Path) -> tuple[bool, str | None]:
        from trilogy.scripts.single_execution import plan_script_refresh
        from trilogy.utility import safe_open

        params = (
            *self.cli_params.param,
            *(f"{name}={value}" for name, value in target.params.items()),
        )
        if path.is_dir():
            from trilogy.scripts.refresh import probe_directory_state

            probe = probe_directory_state(
                replace(self.cli_params, param=params), path, self.readings
            )
            assets = probe.refresh_assets
            if not assets:
                probe.require_a_source_of_truth()
        else:
            executor = self._executor(path, params)
            with safe_open(path) as handle:
                executor.parse_text(handle.read(), root=path)
            plan, _ = plan_script_refresh(
                executor, RefreshParams().policy(path), path, cache=self.readings
            )
            assets = plan.refresh_assets
        return not assets, (
            f"{assets[0].datasource_id}: {assets[0].reason}" if assets else None
        )

    def judge(self, target: Target) -> TargetVerdict:
        from click.exceptions import Exit

        try:
            fresh, reason = self._is_fresh(target, Path(target.entrypoint).resolve())
            verdict = Verdict.FRESH if fresh else Verdict.STALE
        except (Exception, Exit) as e:
            # One target's failure is that target's run to report.
            verdict, reason = Verdict.UNKNOWN, f"{type(e).__name__}: {e}"
            self.discard()
        return TargetVerdict(
            target.key, verdict, reason[:MAX_REASON] if reason else None
        )

    def run(
        self,
        take: Callable[[], Target | None],
        emit: Callable[[TargetVerdict], None],
        threads: int,
        deadline: float | None,
    ) -> None:
        """Judge what ``take`` hands out until it runs dry or time does."""
        with ThreadPoolExecutor(threads) as workers:
            for done in [
                workers.submit(self._work, take, emit, deadline) for _ in range(threads)
            ]:
                done.result()

    def _work(
        self,
        take: Callable[[], Target | None],
        emit: Callable[[TargetVerdict], None],
        deadline: float | None,
    ) -> None:
        try:
            while deadline is None or time.time() < deadline:
                target = take()
                if target is None:
                    return
                emit(self.judge(target))
        finally:
            self.discard()


def _take_from(queue: Queue[Target]) -> Target | None:
    try:
        # Filled before any reader starts; the wait covers a process's feeder
        # thread still flushing.
        return queue.get(timeout=0.2)
    except Empty:
        return None


def _probe(
    cli_params: CLIRuntimeParams,
    queue: Queue[Target],
    emit: Callable[[TargetVerdict], None],
    threads: int,
    deadline: float | None,
) -> None:
    from trilogy.dialect.script_pool import ScriptPool
    from trilogy.scripts.environment import parse_env_vars

    _, _, _, _, config = resolve_input_information(
        cli_params.input,
        cli_params.config_path,
        extra_env=parse_env_vars(cli_params.env) or None,
    )
    edialect, _ = merge_runtime_config(cli_params, config)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
        pool = ScriptPool(Path(directory), max(1, threads // 3))
        try:
            TargetProber(cli_params, config, edialect, pool).run(
                partial(_take_from, queue), emit, threads, deadline
            )
        finally:
            pool.close()


def _probe_process(
    cli_params: CLIRuntimeParams,
    activation: EnvActivation | None,
    queue: Queue[Target],
    results: Queue[TargetVerdict | None],
    threads: int,
    deadline: float | None,
) -> None:
    from trilogy.execution.envs import env_activation_scope

    # Per-target chatter from thousands of targets is noise.
    os.dup2(os.open(os.devnull, os.O_WRONLY), 1)
    with env_activation_scope(activation):
        _probe(cli_params, queue, results.put, threads, deadline)
    results.put(None)


def process_count(parallelism: int, targets: int) -> int:
    wanted = -(-min(parallelism, targets) // THREADS_PER_PROCESS)
    return max(1, min(wanted, os.cpu_count() or 1))


def probe_targets(
    targets: list[Target],
    cli_params: CLIRuntimeParams,
    activation: EnvActivation | None,
    emit: Callable[[TargetVerdict], None],
    parallelism: int | None = None,
    time_limit: float | None = None,
) -> None:
    """Judge ``targets``, emitting each verdict as it is reached.

    Targets still waiting when ``time_limit`` seconds are up get no verdict, as
    do the ones a crashed process was holding."""
    deadline = time.time() + time_limit if time_limit is not None else None
    parallelism = parallelism or THREADS_PER_PROCESS * (os.cpu_count() or 1)
    processes = process_count(parallelism, len(targets))
    threads = max(1, min(parallelism, len(targets)) // processes)
    # Spawned, not forked: the parent has loaded engines that do not survive one.
    context = multiprocessing.get_context("spawn")
    queue: Queue[Target] = context.Queue()
    results: Queue[TargetVerdict | None] = context.Queue()
    for target in targets:
        queue.put(target)
    workers = [
        context.Process(
            target=_probe_process,
            args=(cli_params, activation, queue, results, threads, deadline),
            daemon=True,
        )
        for _ in range(processes)
    ]
    for worker in workers:
        worker.start()
    finished = 0
    while finished < processes:
        try:
            verdict = results.get(timeout=1)
        except Empty:
            if not any(worker.is_alive() for worker in workers):
                break
            continue
        if verdict is None:
            finished += 1
        else:
            emit(verdict)
    # Undecided targets left behind must not hold this process open.
    queue.cancel_join_thread()
