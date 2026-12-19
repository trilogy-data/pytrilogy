"""What the optimizer learns about a CTE without rendering it: `may_read`
bounds the render probe, and a render derives its FROM scope once."""

from collections.abc import Iterator

import pytest

from trilogy import Dialects, Environment
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.optimizations import inline_datasource, render_probe
from trilogy.core.optimizations.render_probe import (
    _check_rendered_column,
    consumed_parent_column,
    cte_used_map,
    may_read,
)

MODEL = """
key order_id int;
key store_id int;
property order_id.amount float;
property order_id.label string;
property store_id.region string;

datasource orders (
    id: order_id,
    store: store_id,
    amt: amount,
    raw('''upper(note)'''): label,
) grain (order_id) address orders_table;

datasource stores (id: store_id, region: region)
grain (store_id) address stores_table;
"""

UNREAD = MODEL + "select region, sum(amount) as total;"
READ = MODEL + "select region, label, sum(amount) as total;"


@pytest.fixture
def probes(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[CTE | UnionCTE]]:
    seen: list[CTE | UnionCTE] = []

    def record(cte: CTE | UnionCTE) -> dict[str, set[str]]:
        seen.append(cte)
        used = cte_used_map(cte)
        if isinstance(cte, CTE):
            for parent in cte.parent_ctes:
                bound = may_read(cte, parent)
                assert bound is None or used.get(parent.name, set()) <= bound
        return used

    monkeypatch.setattr(inline_datasource, "cte_used_map", record)
    yield seen


def generate(text: str) -> str:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    return executor.generate_sql(text)[-1]


def raw_checks(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    answers: list[bool] = []
    check = inline_datasource._raw_columns_inline_safely

    def record(*args, **kwargs) -> bool:
        answers.append(check(*args, **kwargs))
        return answers[-1]

    monkeypatch.setattr(inline_datasource, "_raw_columns_inline_safely", record)
    return answers


def test_an_unread_raw_column_is_cleared_without_a_render(
    probes: list[CTE | UnionCTE], monkeypatch: pytest.MonkeyPatch
):
    answers = raw_checks(monkeypatch)
    sql = generate(UNREAD)
    assert "upper(note)" not in sql
    assert answers and all(answers)
    assert not probes


def test_a_read_raw_column_still_renders(
    probes: list[CTE | UnionCTE], monkeypatch: pytest.MonkeyPatch
):
    answers = raw_checks(monkeypatch)
    assert "upper(note)" in generate(READ)
    assert answers and probes


def test_a_probe_outside_its_bound_fails(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(render_probe, "may_read", lambda cte, parent: set())
    with pytest.raises(RuntimeError, match="outside may_read's bound"):
        generate(READ)


def test_a_render_holds_its_from_scope(monkeypatch: pytest.MonkeyPatch):
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    render = executor.generator._render_select_cte
    rendered: list[CTE] = []

    def held(cte: CTE, auto_sort: bool):
        rendered.append(cte)
        assert cte.from_scope_aliases() is cte.from_scope_aliases()
        assert cte.inlined_alias_map is cte.inlined_alias_map
        return render(cte, auto_sort)

    monkeypatch.setattr(executor.generator, "_render_select_cte", held)
    executor.generate_sql(READ)
    assert rendered
    cte = rendered[0]
    assert cte.from_scope_aliases() is not cte.from_scope_aliases()
    with cte.frozen_scope():
        first = cte.from_scope_aliases()
        with cte.frozen_scope():
            assert cte.from_scope_aliases() is first
        assert cte.from_scope_aliases() is first
    assert cte.from_scope_aliases() is not first


def test_a_bare_column_the_render_disagrees_with_fails():
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    cte = next(c for c in executor.parse_text(UNREAD)[-1].ctes if isinstance(c, CTE))
    column = cte.output_columns[0]
    assert consumed_parent_column(column, cte, cte) is None
    with pytest.raises(AssertionError, match="bare column"):
        _check_rendered_column(column, cte, cte, column)
