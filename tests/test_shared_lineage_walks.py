"""Lineage is a DAG: a walk that expands a shared argument once per path that
reaches it is exponential in the depth of the chain (issue 1335)."""

import sys
from collections.abc import Iterator
from contextlib import contextmanager
from types import FrameType

import pytest

from trilogy import Dialects, Environment
from trilogy.core.models.author.select_grain import reads_bare_aggregate
from trilogy.core.models.build.condition_utility import (
    gather_windows,
    is_scalar_condition,
)
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.v4_helper.final_parts import _reads_aggregate
from trilogy.core.processing.v4_helper.group_demand import _merge_origin_intermediates
from trilogy.core.processing.v4_helper.network_nulls import null_sensitive
from trilogy.dialect.base_concepts import ConceptRenderer

DEPTH = 60
# 2**DEPTH paths reach the bottom; a linear walk makes a few calls per level
BUDGET = 20_000


ROWSET_QUERY = (
    "with r as select id, g, x{n} -> xx, rank id over g order by x{m} desc -> rk;"
    " select r.g, sum(r.xx) -> s where r.rk < 3;"
)


class CallBudget:
    def __init__(self, limit: int):
        self.limit = limit
        self.calls = 0

    def __call__(self, frame: FrameType, event: str, arg: object) -> None:
        if event != "call":
            return
        self.calls += 1
        if self.calls > self.limit:
            sys.setprofile(None)
            raise AssertionError(f"more than {self.limit} calls: not one per concept")


@contextmanager
def call_budget(limit: int = BUDGET) -> Iterator[CallBudget]:
    budget = CallBudget(limit)
    sys.setprofile(budget)
    try:
        yield budget
    finally:
        sys.setprofile(None)


def diamond(depth: int, bottom: str = "v + 1") -> str:
    lines = [
        "key id int;",
        "property id.v float;",
        "property id.g int;",
        "datasource t (id: id, v: v, g: g) grain (id) address t;",
        f"auto x0 <- {bottom};",
    ]
    lines += [f"auto x{i} <- x{i - 1} + x{i - 1} * 2;" for i in range(1, depth + 1)]
    return "\n".join(lines)


def authored(bottom: str = "v + 1") -> Environment:
    env = Environment()
    env.parse(diamond(DEPTH, bottom))
    return env


def built(bottom: str = "v + 1") -> BuildEnvironment:
    return authored(bottom).materialize_for_select()


def test_gather_windows_walks_a_shared_concept_once():
    top = built("rank id over g order by v desc").concepts[f"local.x{DEPTH}"]
    with call_budget():
        windows = gather_windows(top)
    assert len(windows) == 1


def test_gather_windows_shares_a_walk_across_columns():
    env = built("rank id over g order by v desc")
    seen: set[str] = set()
    with call_budget():
        found = [
            gather_windows(env.concepts[f"local.x{i}"], None, seen)
            for i in (DEPTH, DEPTH - 1)
        ]
    assert [len(windows) for windows in found] == [1, 0]


def test_is_scalar_condition_walks_a_shared_concept_once():
    plain = built().concepts[f"local.x{DEPTH}"]
    with call_budget():
        assert is_scalar_condition(plain)
    aggregate = built("sum(v) by g").concepts[f"local.x{DEPTH}"]
    with call_budget():
        assert not is_scalar_condition(aggregate)


def test_null_sensitive_walks_a_shared_concept_once():
    plain = built().concepts[f"local.x{DEPTH}"]
    with call_budget():
        assert not null_sensitive(plain)
    coalesced = built("coalesce(v, 0)").concepts[f"local.x{DEPTH}"]
    with call_budget():
        assert null_sensitive(coalesced)


def test_reads_aggregate_walks_a_shared_concept_once():
    plain = built().concepts[f"local.x{DEPTH}"]
    with call_budget():
        assert not _reads_aggregate(plain)
    aggregate = built("sum(v)").concepts[f"local.x{DEPTH}"]
    with call_budget():
        assert _reads_aggregate(aggregate)


def test_reads_bare_aggregate_walks_a_shared_concept_once():
    env = authored()
    with call_budget():
        assert not reads_bare_aggregate(env.concepts[f"local.x{DEPTH}"], env)
    env = authored("sum(v)")
    with call_budget():
        assert reads_bare_aggregate(env.concepts[f"local.x{DEPTH}"], env)


def test_merge_origin_intermediates_walks_a_shared_concept_once():
    env = built()
    primary = {f"local.x{i}" for i in range(DEPTH + 1)}
    with call_budget():
        found = _merge_origin_intermediates(
            [env.concepts[f"local.x{DEPTH}"]], primary, env
        )
    assert found == []


@pytest.mark.parametrize(
    "query",
    [
        "select id, x{n};",
        "where x{n} > 3 select g, sum(x{n}) -> s, max(x{m}) -> top;",
        "select id, x{n}, rank id over g order by x{n} desc -> r;",
        ROWSET_QUERY,
    ],
)
def test_generation_renders_a_shared_concept_once(query: str, monkeypatch):
    depth = 12
    renders: list[str] = []
    render = ConceptRenderer._render_concept_candidates

    def counted(self, c, cte, alias, raise_invalid):
        renders.append(c.address)
        return render(self, c, cte, alias, raise_invalid)

    monkeypatch.setattr(ConceptRenderer, "_render_concept_candidates", counted)
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    text = diamond(depth) + "\n" + query.format(n=depth, m=depth - 1)
    with call_budget(1_500_000):
        sql = executor.generate_sql(text)[-1]
    assert sql
    # each CTE that computes the chain renders each level a handful of times
    assert len(renders) < 100 * depth


@pytest.mark.parametrize(
    "bottom,sensitive",
    [
        ("(v + 1)", False),
        ("case when v > 1 and g > 2 then v end", False),
        ("case when (v between 1 and 2) then 1 else 0 end", True),
        ("case g when 1 then v end", False),
        ("case when v is null then 1 end", True),
    ],
)
def test_expression_shapes_are_walked_once(bottom: str, sensitive: bool):
    top = built(bottom).concepts[f"local.x{DEPTH}"]
    with call_budget():
        assert null_sensitive(top) is sensitive
        assert is_scalar_condition(top)
        assert gather_windows(top) == []


def test_a_windowless_lineage_is_not_walked_twice():
    top = built().concepts[f"local.x{DEPTH}"]
    assert not top.reads_window
    with call_budget(50):
        assert gather_windows(top) == []
        assert gather_windows(top.lineage, {"local.unrelated"}) == []


def test_a_window_under_a_materialized_column_is_not_gathered():
    env = built("rank id over g order by v desc")
    top = env.concepts[f"local.x{DEPTH}"]
    assert top.reads_window
    assert gather_windows(top, {"local.x0"}) == []
    assert len(gather_windows(top, {"local.unrelated"})) == 1
