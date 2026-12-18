"""Shape matrix for scoped joins between two rowsets on a DERIVED-expression key.

Sweeps join type x which-side-the-derived-expr-is-on x projection. The CONTRACT
(what this guards) is that every shape is SAFE: ``generate_sql`` either returns
valid SQL (no ``INVALID_REFERENCE_BUG`` sentinel) or raises a clean trilogy error
— NEVER a ``RecursionError`` or an uncaught exception. The derived-rowset-join +
left-anchor fixes are easy to make brittle here; this flushes regressions.

Cells that currently resolve are also checked for CORRECTNESS (exact rows, correct
join type) on a fixed dataset. Cells that clean-error are KNOWN build-level
limitations (e.g. both keys derived, or union on a one-sided derived key): the
scoped-merge collapse substitutes one rowset's key into the other's derivation, so
the collapsed side can't be materialized locally. A clean error is acceptable; a
recursion/sentinel/wrong-result is not. See
evals/tpcds_agent/bug_left_derived_rowset_join_recursion.md and
bug_derived_rowset_join_key_reaggregate_disconnect.md.
"""

import sys
import tempfile
from pathlib import Path

import pytest

from trilogy import Dialects
from trilogy.core.exceptions import (
    DisconnectedConceptsException,
    InvalidSyntaxException,
    UndefinedConceptException,
    UnresolvableQueryException,
)
from trilogy.core.models.environment.environment import Environment

CLEAN = (
    DisconnectedConceptsException,
    UnresolvableQueryException,
    InvalidSyntaxException,
    UndefinedConceptException,
)

SALES = """key sid int;
property sid.period int;
property sid.region int;
property sid.amt float;
datasource sales (sid: sid, p: period, r: region, a: amt) grain (sid)
query '''
select 1 sid, 1 p, 10 r, 100.0 a union all
select 2 sid, 1 p, 10 r, 50.0 a union all
select 3 sid, 54 p, 10 r, 30.0 a union all
select 4 sid, 54 p, 10 r, 7.0 a union all
select 5 sid, 2 p, 10 r, 20.0 a''';
"""
BASE1 = """import sales as s;
rowset agg <- select s.period, sum(s.amt) as tot;
rowset fut <- select s.period, sum(s.amt) as tot;
"""
BASE2 = """import sales as s;
rowset agg <- select s.period, s.region, sum(s.amt) as tot;
rowset fut <- select s.period, s.region, sum(s.amt) as tot;
"""

PROJ = {
    "reagg_both": "select agg.period, sum(agg.tot) / sum(fut.tot) as r {join};",
    "plain": "select agg.period, agg.tot, fut.tot {join};",
    "reagg_other": "select agg.period, agg.tot, sum(fut.tot) as ft {join};",
}
SINGLE_KEYS = {
    "plainEq": "agg.period = fut.period",
    "deriv_anchor": "agg.period + 53 = fut.period",
    "deriv_other": "agg.period = fut.period + 53",
    "deriv_both": "agg.period + 1 = fut.period + 2",
    "mult_anchor": "agg.period * 2 = fut.period",
}
COMPOSITE_KEYS = {
    "comp_mixed": "agg.period + 53 = fut.period and agg.region = fut.region",
    "comp_deriv": "agg.period + 53 = fut.period and agg.region + 1 = fut.region",
}
JOINS = ["subset", "union"]


def _swap(expr: str) -> str:
    """Reverse each `=` group in place (authored `left join a = b` renders as
    `subset join b = a`); `and` groups keep their order."""
    parts = []
    for group in expr.split(" and "):
        lhs, rhs = group.split(" = ")
        parts.append(f"{rhs} = {lhs}")
    return " and ".join(parts)


def _join_clause(jt: str, expr: str) -> str:
    return f"subset join {_swap(expr)}" if jt == "subset" else f"union join {expr}"


def _build_sql(base: str, tail: str) -> str:
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d / "sales.preql").write_text(SALES)
        eng = Dialects.DUCK_DB.default_executor(environment=Environment(working_path=d))
        return eng.generate_sql(base + tail)[-1]


def _cases():
    out = []
    for base, keys in ((BASE1, SINGLE_KEYS), (BASE2, COMPOSITE_KEYS)):
        for proj, tmpl in PROJ.items():
            for key, expr in keys.items():
                for jt in JOINS:
                    tail = tmpl.format(join=_join_clause(jt, expr))
                    out.append(pytest.param(base, tail, id=f"{proj}-{key}-{jt}"))
    return out


@pytest.mark.parametrize("base,tail", _cases())
def test_scoped_derived_rowset_join_is_safe(base: str, tail: str):
    """Never a RecursionError, an uncaught exception, or a sentinel — only valid
    SQL or a clean trilogy error."""
    prev = sys.getrecursionlimit()
    sys.setrecursionlimit(3000)
    try:
        sql = _build_sql(base, tail)
    except RecursionError:
        pytest.fail(f"RecursionError (unguarded planner cycle) on: {tail}")
    except CLEAN:
        return
    except Exception as exc:
        pytest.fail(f"uncaught {type(exc).__name__} on {tail}: {exc}")
    finally:
        sys.setrecursionlimit(prev)
    assert "INVALID_REFERENCE_BUG" not in sql, f"sentinel leaked on: {tail}"


def _rows(base: str, tail: str):
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d / "sales.preql").write_text(SALES)
        eng = Dialects.DUCK_DB.default_executor(environment=Environment(working_path=d))
        sql = eng.generate_sql(base + tail)[-1]
        jt = (
            "FULL"
            if "FULL JOIN" in sql
            else (
                "LEFT"
                if "LEFT OUTER JOIN" in sql
                else "INNER" if "INNER JOIN" in sql else "?"
            )
        )
        rows = sorted(
            (tuple(r) for r in eng.execute_text(base + tail)[0].fetchall()),
            key=lambda x: (x[0] is None, x[0]),
        )
        return jt, rows


# agg/fut by period = {1: 150, 2: 20, 54: 37}
@pytest.mark.parametrize(
    "key,jt,exp_join,exp_rows",
    [
        # derived on the anchor: fut.period = agg.period + 53
        (
            "agg.period + 53 = fut.period",
            "subset",
            "LEFT",
            [(1, 150 / 37), (2, None), (54, None)],
        ),
        # derived on the looked-up side: agg.period = fut.period + 53
        (
            "agg.period = fut.period + 53",
            "subset",
            "LEFT",
            [(1, None), (2, None), (54, 37 / 150)],
        ),
        # multiplicative: fut.period = agg.period * 2
        (
            "agg.period * 2 = fut.period",
            "subset",
            "LEFT",
            [(1, 150 / 20), (2, None), (54, None)],
        ),
    ],
)
def test_scoped_derived_rowset_join_correct(key, jt, exp_join, exp_rows):
    got_join, rows = _rows(
        BASE1,
        f"select agg.period, sum(agg.tot) / sum(fut.tot) as r {_join_clause(jt, key)};",
    )
    assert got_join == exp_join
    assert rows == exp_rows


def test_composite_both_plain_subset_join_stays_left():
    """Control: a both-plain composite subset key never widens past LEFT. Both
    sides are the SAME unfiltered rollup (structural ≡ per key by
    construction), so the zip is row-identical under INNER — the twin-rollup
    upgrade — and the contract is row-based: exact rows, join no wider than
    the authored subset."""
    got_join, rows = _rows(
        BASE2,
        "select agg.period, sum(agg.tot) / sum(fut.tot) as r "
        "subset join fut.period = agg.period and fut.region = agg.region;",
    )
    assert got_join in ("LEFT", "INNER")
    assert rows == [(1, 1.0), (2, 1.0), (54, 1.0)]


def test_composite_mixed_key_subset_join_should_not_widen():
    # A MIXED derived+plain composite subset: the relation itself renders
    # preserving and narrows back to LEFT (the unfiltered agg side proves the
    # subset), so no spurious right-only rows appear. A residual same-grain
    # zip may legitimately render FULL — it is row-identical — so the
    # contract is row-based, not SQL-shape-based.
    _, rows = _rows(
        BASE2,
        "select agg.period, sum(agg.tot) / sum(fut.tot) as r "
        "subset join fut.period = agg.period + 53 and fut.region = agg.region;",
    )
    assert all(r[0] is not None for r in rows)
    assert rows == [(1, 150 / 37), (2, None), (54, None)]


# --- shared-canonical composite (plain-eq co-key + derived key) --------------
# q59 shape: a parent rowset (weekly_store) with two year-filtered CHILD rowsets
# (this_year / next_year), both projecting the parent key (store_id). The two
# child store_id concepts collapse to ONE canonical (via the parent pseudonym),
# so when the scoped join carries a DERIVED co-key, the planner treats store_id
# as "already unified", builds the this_year branch WITHOUT store_id, and the
# inferred join keys on the derived week key ALONE -> cross-store fan-out.
# NOTE: a bare `property row_id.k` synthetic model of this shape RecursionErrors
# (a separate failure, see bug_left_derived_rowset_join_recursion.md), so this
# guard is built against a grain-keyed / conformed-dimension model.
CONFORMED = """key rid int;
property rid.store int;
property rid.week_seq int;
property rid.year int;
property rid.sales_price float;
datasource sales (rid: rid, s: store, w: week_seq, y: year, sp: sales_price) grain (rid)
query '''
select 1 rid, 1 s, 1 w, 2001 y, 100.0 sp union all
select 2 rid, 1 s, 1 w, 2001 y, 50.0 sp union all
select 3 rid, 2 s, 1 w, 2001 y, 30.0 sp union all
select 4 rid, 1 s, 53 w, 2002 y, 7.0 sp union all
select 5 rid, 2 s, 53 w, 2002 y, 20.0 sp union all
select 6 rid, 1 s, 2 w, 2001 y, 200.0 sp union all
select 7 rid, 1 s, 54 w, 2002 y, 40.0 sp''';
"""
Q59 = """import sales as ss;
with weekly_store as
where ss.year = 2001 or ss.year = 2002
select ss.store as store_id, ss.week_seq as week_seq, ss.year as year,
       sum(ss.sales_price) as tot ;
with this_year as
where weekly_store.year = 2001
select weekly_store.store_id, weekly_store.week_seq, weekly_store.tot ;
with next_year as
where weekly_store.year = 2002
select weekly_store.store_id, weekly_store.week_seq, weekly_store.tot ;
subset join next_year.store_id = this_year.store_id
  and this_year.week_seq + 52 = next_year.week_seq
select this_year.store_id, this_year.week_seq,
       this_year.tot / next_year.tot as ratio
order by this_year.store_id, this_year.week_seq;
"""


def _q59_rows():
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d / "sales.preql").write_text(CONFORMED)
        eng = Dialects.DUCK_DB.default_executor(environment=Environment(working_path=d))
        prev = sys.getrecursionlimit()
        sys.setrecursionlimit(4000)
        try:
            return [tuple(r) for r in eng.execute_text(Q59)[0].fetchall()]
        finally:
            sys.setrecursionlimit(prev)


# --- q66: derived expression OVER a rowset OUTPUT column (not the join key) ----
# Two rowsets cross-joined on a constant key; the projection wraps a RAW rowset
# output column in arithmetic (``wh.reg * 2``). This once raised
# DisconnectedConceptsException: the derived ``local.*`` concept did not inherit
# the source rowset's grain in the connectivity graph, so it formed its own
# component and couldn't relate to the other rowset. Selecting ``expr(col)`` must
# work wherever selecting ``col`` works.
# See evals/tpcds_agent/q66_derived_over_rowset_disconnected_bug.md
Q66 = """import sales as s;
rowset wh <- where s.region > 0 select s.region as reg, 1 as jk;
rowset mon <- select s.period as period, 1 as jk;
select wh.reg * 2 as r, mon.period {join};
"""


@pytest.mark.parametrize(
    "join_clause",
    [
        "union join wh.jk = mon.jk",
        "subset join mon.jk = wh.jk",
        "subset join wh.jk = mon.jk",
    ],
)
def test_q66_derived_over_rowset_output_connects(join_clause: str):
    tail = Q66.format(join=join_clause)
    # Resolves (no DisconnectedConceptsException) exactly like the raw-column form.
    _build_sql("", tail)
    _, raw_rows = _rows(
        "",
        Q66.format(join=join_clause).replace("wh.reg * 2 as r", "wh.reg as r"),
    )
    _, der_rows = _rows("", tail)
    # Sorted: neither query has an ORDER BY, and the two plans legitimately
    # differ — `wh.reg` covers its own row identity where `wh.reg * 2` cannot,
    # so only the raw form sheds the FINAL merge's GROUP BY.
    assert sorted(der_rows) == sorted((r * 2, p) for (r, p) in raw_rows)


def test_q59_shared_canonical_composite_subset_join_no_fanout():
    # KNOWN-BROKEN: shared-canonical composite scoped subset join (plain-eq co-key
    # whose two sides collapse to ONE canonical via a common parent rowset, + a
    # derived key) drops the equality co-key -- the this_year branch is built
    # without store_id so the inferred join carries only the derived week key ->
    # cross-store fan-out. See
    # evals/tpcds_agent/bug_q59_composite_derived_left_join_drops_equality_key_fanout.md
    rows = _q59_rows()
    # store_id, week_seq, ratio. Correct = one row per (store, week_seq), no
    # cross-store fan-out: (1,1,150/7), (2,1,30/20), (1,2,200/40).
    keys = [(r[0], r[1]) for r in rows]
    assert len(keys) == len(set(keys)), f"cross-store fan-out: {rows}"
    assert sorted(keys) == [(1, 1), (1, 2), (2, 1)]
