from collections.abc import Callable
from typing import Any

from trilogy import Environment
from trilogy.core.env_processor import generate_graph
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.factory.factory import Factory
from trilogy.core.models.build.scope import get_canonical_pseudonyms
from trilogy.core.processing import plan_trace
from trilogy.core.processing.concept_strategies_v4 import V4History
from trilogy.core.processing.concept_strategies_v4 import (
    search_concepts as search_concepts_v4,
)
from trilogy.core.processing.v4_helper import group_build
from trilogy.core.processing.v4_helper.models import BuildInfo, ExtentOwnership
from trilogy.executor import Executor
from trilogy.parser import parse_text


def plan(
    model: str, query: str, arm: bool = False
) -> tuple[BuildInfo, BuildEnvironment]:
    """The v4 planner's build info for `query`'s SELECT, without its WHERE.
    With `arm`, for the select a spread grouping call wraps instead."""
    env = Environment()
    env, _ = env.parse(model)
    _, parsed = parse_text(query, env)
    statement = parsed[-1]
    if arm:
        statement = statement.source.select.selects[0]
    history = V4History(base_environment=env)
    history.build_caches.pseudonym_map = get_canonical_pseudonyms(env)
    factory = Factory(
        environment=env,
        canonical_build_cache=history.build_caches.canonical_build_cache,
        grain_build_cache=history.build_caches.grain_build_cache,
        pseudonym_map=history.build_caches.pseudonym_map,
    )
    built = factory.build(statement.as_lineage(env))
    build_env = env.materialize_for_select(
        built.local_concepts,
        pseudonym_map=factory.pseudonym_map,
        grain_build_cache=factory.grain_build_cache,
        canonical_build_cache=history.build_caches.canonical_build_cache,
        datasource_build_cache=history.build_caches.datasource_build_cache,
    )
    info = search_concepts_v4(
        list(built.output_components),
        V4History(base_environment=env, build_caches=history.build_caches),
        build_env,
        0,
        generate_graph(build_env),
        conditions=[],
    )
    return info, build_env


def recorded(executor: Executor, query: str) -> plan_trace.PlanTrace:
    with plan_trace.recording(query) as trace:
        executor.generate_sql(query)
    return trace


def built_groups(
    trace: plan_trace.PlanTrace, derivation: str | None = None
) -> list[str]:
    return [
        s.data.group
        for s in trace.steps
        if s.phase == "node" and derivation in (None, s.data.derivation)
    ]


class Spy:
    """Calls `wrapped`, recording `record(result, *args, **kwargs)` per call
    (the result itself by default)."""

    def __init__(
        self, wrapped: Callable[..., Any], record: Callable[..., Any] | None = None
    ) -> None:
        self.wrapped = wrapped
        self.record = record
        self.seen: list[Any] = []

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        result = self.wrapped(*args, **kwargs)
        if self.record is None:
            self.seen.append(result)
        else:
            self.seen.append(self.record(result, *args, **kwargs))
        return result


class GroupScopes(Spy):
    """The scope each group of a plan is built under, read off the planner
    (`group_build._group_span_scope`): what it holds is what no parent
    it is built from reads the holder of."""

    def __init__(self) -> None:
        super().__init__(
            group_build._group_span_scope,
            lambda scope, _, ownership, gid, *args: (ownership, gid, scope),
        )

    def held(self, ownership: ExtentOwnership, span: str) -> set[str]:
        """Every group of `ownership`'s plan holding `span`."""
        return {
            gid for o, gid, scope in self.seen if o == ownership and span in scope.held
        }

    def unextending(self, span: str) -> set[str]:
        """Every group making no row of `span`'s regions."""
        return {gid for _, gid, scope in self.seen if span in scope.unextended}

    def reads(self, ownership: ExtentOwnership, span: str) -> set[str]:
        """Every group of `ownership`'s plan extending `span` with its holder's
        rows."""
        return {
            gid
            for o, gid, scope in self.seen
            if o == ownership and span not in scope.held
        }


def group_scopes(monkeypatch: Any) -> GroupScopes:
    spy = GroupScopes()
    monkeypatch.setattr(group_build, "_group_span_scope", spy)
    return spy
