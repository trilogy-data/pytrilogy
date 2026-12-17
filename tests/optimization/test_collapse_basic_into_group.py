"""Unit + e2e coverage for the BASIC-into-GROUP fold gate in
``CollapseSingleParent`` (`basic_fold_into_group_is_safe`).

A scalar row projection over a GROUP parent (e.g. `sum(a)/sum(b)`) folds into the
GROUP's SELECT list -- valid SQL, and it gives a single-CTE shape. The
gate restricts that to the row-preserving subset: every output the child derives
*locally* must be a scalar, while aggregate/window columns merely passed through
from the GROUP parent are fine."""

from types import SimpleNamespace
from unittest.mock import Mock

from trilogy import Dialects, Environment
from trilogy.core.enums import Derivation
from trilogy.core.models.build.lineage import BuildRowsetItem
from trilogy.core.models.execute.cte import CTE
from trilogy.core.optimization import _optimization_visit_order
from trilogy.core.optimizations.collapse_single_parent import (
    CollapseSingleParent,
    MergeMode,
    basic_fold_into_group_is_safe,
    produces_unbound_rowset,
    unbound_rowset_blocks_merge,
)


def _col(address: str, derivation: Derivation, lineage=None) -> SimpleNamespace:
    return SimpleNamespace(
        address=address, derivation=derivation, lineage=lineage, concept_arguments=[]
    )


def _parent(output_lcl: set[str]) -> SimpleNamespace:
    return SimpleNamespace(
        output_lcl=output_lcl, output_columns=[], source_map={}, rollup_concepts=[]
    )


def _child(*columns: SimpleNamespace) -> SimpleNamespace:
    return SimpleNamespace(output_columns=list(columns))


def test_gate_allows_scalar_over_group():
    parent = _parent({"local.week", "local.agg_a", "local.agg_b"})
    child = _child(
        _col("local.week", Derivation.ROOT),
        _col("local.agg_a", Derivation.AGGREGATE),  # passthrough
        _col("local.agg_b", Derivation.AGGREGATE),  # passthrough
        _col("local.ratio", Derivation.BASIC),  # new scalar over the aggregates
    )
    assert basic_fold_into_group_is_safe(parent, child)


def test_gate_allows_dimension_join_passthrough_aggregates():
    parent = _parent({"local.key", "local.total"})
    child = _child(
        _col("local.key", Derivation.ROOT),
        _col("local.total", Derivation.AGGREGATE),  # passthrough
        _col("local.label", Derivation.BASIC),  # joined-on dimension label
    )
    assert basic_fold_into_group_is_safe(parent, child)


def test_gate_blocks_new_aggregate():
    parent = _parent({"local.key"})
    child = _child(
        _col("local.key", Derivation.ROOT),
        _col("local.new_agg", Derivation.AGGREGATE),  # NOT in parent -> derived anew
    )
    assert not basic_fold_into_group_is_safe(parent, child)


def test_gate_blocks_new_window_and_unnest():
    parent = _parent({"local.key"})
    for unsafe in (Derivation.WINDOW, Derivation.UNNEST, Derivation.RECURSIVE):
        child = _child(
            _col("local.key", Derivation.ROOT),
            _col("local.derived", unsafe),
        )
        assert not basic_fold_into_group_is_safe(parent, child)


# --- collapse of a rowset rename into an unbound merge key ------------------
# A rowset output backing an unbound merge/scoped canonical key (no datasource
# binding, renderable only through the rename) must not be folded away by
# CollapseSingleParent -- the key would strand (INVALID_REFERENCE_BUG). A rowset
# output that is unaliased, or backs a BOUND key, folds normally (zero cost).


class _FakeGraph:
    def __init__(self, bound):
        self._bound = bound

    def binding_sources(self, address):
        return {"ds"} if address in self._bound else set()


def _rowset_cte(*columns):
    # force lineage to real BuildRowsetItem instances for isinstance checks
    cols = []
    for address, pseudonyms in columns:
        c = SimpleNamespace(address=address, pseudonyms=set(pseudonyms))
        c.lineage = BuildRowsetItem.__new__(BuildRowsetItem)
        cols.append(c)
    return SimpleNamespace(output_columns=cols)


def test_unbound_rowset_gate_blocks_unbound_key_backing():
    cte = _rowset_cte(("stages.stage", {"local.step"}))
    graph = _FakeGraph(bound=set())  # local.step has no binding
    assert produces_unbound_rowset(cte, graph)


def test_unbound_rowset_gate_allows_bound_key_backing():
    cte = _rowset_cte(("agg.item_sk", {"ss.item.id"}))
    graph = _FakeGraph(bound={"ss.item.id"})
    assert not produces_unbound_rowset(cte, graph)


def test_unbound_rowset_gate_allows_unaliased_output():
    cte = _rowset_cte(("rs.plain_col", set()))
    graph = _FakeGraph(bound=set())
    assert not produces_unbound_rowset(cte, graph)


def test_unbound_rowset_gate_conservative_without_graph():
    cte = _rowset_cte(("stages.stage", {"local.step"}))
    assert produces_unbound_rowset(cte, None)


def test_grouped_passthrough_can_absorb_unbound_rowset_rename():
    cte = _rowset_cte(("grouped.item", {"local.item"}))
    parent = SimpleNamespace(
        group_to_grain=True,
        source=SimpleNamespace(source_type=None),
        output_lcl={"local.item"},
    )
    graph = _FakeGraph(bound=set())
    assert not unbound_rowset_blocks_merge(cte, parent, MergeMode.PASSTHROUGH, graph)
    # BASIC child ADDING a new unbound rename address still blocks.
    assert unbound_rowset_blocks_merge(cte, parent, MergeMode.BASIC, graph)


def test_identity_fold_exempt_from_unbound_rowset_gate():
    """A child whose every output address the parent already outputs removes no
    rename when folded -- unbound keys stay renderable through the parent's own
    columns (q77's TVF union-arm `SELECT x as x` layers, which classify BASIC).
    A child adding any new address keeps the block."""
    cte = _rowset_cte(("arm.u_id", {"local.u_id"}))
    graph = _FakeGraph(bound=set())
    identity_parent = SimpleNamespace(
        group_to_grain=False,
        source=SimpleNamespace(source_type=None),
        output_lcl={"arm.u_id", "arm.u_sales"},
    )
    for mode in (MergeMode.PASSTHROUGH, MergeMode.BASIC):
        assert not unbound_rowset_blocks_merge(cte, identity_parent, mode, graph)
    renaming_parent = SimpleNamespace(
        group_to_grain=False,
        source=SimpleNamespace(source_type=None),
        output_lcl={"arm.u_sales"},
    )
    for mode in (MergeMode.PASSTHROUGH, MergeMode.BASIC):
        assert unbound_rowset_blocks_merge(cte, renaming_parent, mode, graph)


def test_collapse_visits_grouped_unbound_passthrough_last(monkeypatch):
    regular = Mock(spec=CTE)
    delayed = Mock(spec=CTE)
    monkeypatch.setattr(
        "trilogy.core.optimization.grouped_unbound_passthrough_should_wait",
        lambda cte, _graph: cte is delayed,
    )
    ordered = _optimization_visit_order(CollapseSingleParent(), [delayed, regular])
    assert ordered == [regular, delayed]


FUNNEL_MERGE_MODEL = """
key step int;
property step.name <- CASE WHEN step = 1 THEN 'one' WHEN step = 2 THEN 'two' END;
key actor int;
key event_id int;
property event_id.event_name string;

datasource events (id: event_id, ename: event_name)
grain (event_id)
query '''select 1 id, 'a' as ename union all select 2 id, 'a' as ename
         union all select 3 id, 'b' as ename''';

with stages as
SELECT
    CASE WHEN event_name = 'a' THEN 1 ELSE 2 END -> stage,
    event_id
;
merge stages.stage into step;
merge stages.event_id into actor;
"""


def _funnel_executor():
    env = Environment()
    env, _ = env.parse(FUNNEL_MERGE_MODEL)
    return env, Dialects.DUCK_DB.default_executor(environment=env)


def test_funnel_count_over_unbound_merge_key_executes():
    # `count(actor)` grouped by the unbound merge key `step` (via its rowset
    # rename): guard-1 keeps the rename boundary so the key resolves. Regression
    # for the funnel-remap CI failure.
    env, executor = _funnel_executor()
    _, statements = env.parse(
        "SELECT --step,\n name, count(actor) -> event_count ORDER BY step asc;"
    )
    sql = executor.generate_sql(statements[-1])[-1]
    assert "INVALID_REFERENCE_BUG" not in sql
    rows = [tuple(r) for r in executor.execute_query(statements[-1]).fetchall()]
    assert rows == [("one", 2), ("two", 1)]


def test_bare_unbound_merge_key_property_only_select():
    # Selecting ONLY an unbound merge key's derived property (no aggregate or
    # other anchor) fully collapses the rowset boundary. The collapse guard
    # keeps the rowset node (its rename backs the unbound key `step`) so the
    # key still renders. A bound-key rowset would still fold (see the q64-shape
    # test below), so this stays a zero-cost fix.
    env, executor = _funnel_executor()
    _, statements = env.parse("SELECT name ORDER BY name asc;")
    sql = executor.generate_sql(statements[-1])[-1]
    assert "INVALID_REFERENCE_BUG" not in sql
    rows = [tuple(r) for r in executor.execute_query(statements[-1]).fetchall()]
    assert rows == [("one",), ("two",)]


def test_downstream_used_merge_key_alias_stays_collapsed():
    # An unbound merge key whose rowset alias IS consumed downstream (here a
    # semijoin membership) renders and executes normally -- exercising the
    # merge+rowset+downstream path end-to-end.
    model = """
key oid int;
property oid.label string;
key item int;

datasource orders (o: oid, i: item, lbl: label)
grain (oid)
query '''select 1 o, 10 i, 'x' as lbl union all select 2 o, 20 i, 'y' as lbl''';

with picked as
SELECT item as ritem, oid
;
merge picked.ritem into item;

SELECT label
WHERE item in picked.ritem
ORDER BY label asc;
"""
    env = Environment()
    env, statements = env.parse(model)
    executor = Dialects.DUCK_DB.default_executor(environment=env)
    sql = executor.generate_sql(statements[-1])[-1]
    assert "INVALID_REFERENCE_BUG" not in sql
    rows = [tuple(r) for r in executor.execute_query(statements[-1]).fetchall()]
    assert rows == [("x",), ("y",)]


def test_basic_ratio_over_group_renders_single_group_cte():
    query = """
key id int;
property id.amount float;
key bucket string;

datasource facts (
    id: id,
    amount: amount,
    bucket: bucket
)
grain (id)
address facts_table;

select
    bucket,
    sum(amount ? bucket = 'a') / sum(amount ? bucket = 'b') as ratio
;
"""
    env = Environment()
    env, statements = env.parse(query)
    executor = Dialects.DUCK_DB.default_executor(environment=env)
    sql = executor.generate_sql(statements[-1])[-1]
    # The division folds into the grouped SELECT -- no trailing projection CTE.
    assert sql.count("GROUP BY") == 1, sql
    assert "/ " in sql or "/" in sql


def test_fold_never_renders_a_rewritten_count_two_ways(monkeypatch):
    """`count(id ? home)` counts over a stream that repeats ids, so the planner
    renders it COUNT(DISTINCT). A ratio over it folded into the same SELECT
    re-derives the count there, and must render it DISTINCT too."""
    from dataclasses import replace
    from pathlib import Path

    from trilogy.core import optimization

    original = optimization.build_optimization_rule_plan

    def plan(*args, **kwargs):
        phases = original(*args, **kwargs)
        (collapse,) = [p for p in phases if p.name == "collapse_single_parent"]
        return phases + [
            replace(collapse, name="collapse_again", depends_on=(), refires_after=())
        ]

    monkeypatch.setattr(optimization, "build_optimization_rule_plan", plan)
    ncaa = Path(__file__).parent.parent / "modeling" / "ncaa"
    sql = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=ncaa)
    ).generate_sql((ncaa / "adhoc03.preql").read_text())[-1]
    assert "count(distinct" in sql.lower()
    assert "/ count(CASE" not in sql
