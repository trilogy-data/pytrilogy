"""`formal/Trilogy/Rowsets.lean` (`rowset_over_rowset_reads_its_rows`): an
eighth family of random selects against the raw-row oracle, a rowset over a
rowset. The `rowsets` family's read of `r` (the select of one of the four
earlier families) is itself named, as `s`, and an outer select reads `s`
back: its columns projected, grouped, aggregated, ranked, filtered by a WHERE,
a WHERE aggregate or a HAVING; or tests `s`'s column against `r`'s
(`s.city in r.city`); or a base select tests a key against an `s` column.
Each rowset is written `with r as` or `rowset r <-` at random.

Semantics are the `rowsets` family's, applied twice: a rowset holds exactly
the rows its select returns (after its WHERE, HAVING, `order by` and
`limit`), and a select over it reads those rows as a table. A column of `s`
that passes through a key of `r` is still that key, so `count(s.city)`
counts its distinct non-null values."""

import random
from copy import deepcopy
from functools import cache

import pytest

from tests.discovery.test_oracle_rowsets_laws import (
    MODEL_KEYS,
    inner,
    kind,
    member_select,
    read_select,
)
from tests.discovery.test_oracle_sweep_laws import REJECTED, same_rows
from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects, Environment
from trilogy.executor import Executor


def named(rng: random.Random, name: str, select: str) -> str:
    if rng.random() < 0.3:
        return f"rowset {name} <- {select};"
    return f"with {name} as {select};"


def shared_member(rng, names, rows, mid_names, mid_rows):
    """`s.c in r.c` (or `not in`) for a string column both rowsets show."""
    shared = [
        n
        for n in mid_names
        if n in names and kind(n, mid_rows, mid_names) == "str" and n not in ("fc",)
    ]
    if not shared:
        return None
    column = rng.choice(shared)
    values = {r[names.index(column)] for r in rows}
    return (column, values, rng.random() < 0.3, f"r.{column}")


def shape8(seed: int) -> tuple[str, list[tuple]]:
    rng = random.Random(seed * 11 + 3)
    body, keys, names, rows = inner(seed)
    head = named(rng, "r", body)
    middle, mid_names, mid_rows = read_select(rng, keys, names, rows)
    head += "\n" + named(rng, "s", middle)
    mid_keys = [n for n in mid_names if n in keys and n in MODEL_KEYS]
    roll = rng.random()
    if roll < 0.2:
        made = member_select(rng, mid_keys, mid_names, mid_rows, prefix="s")
        if made:
            return f"{head}\n{made[0].replace(' as o0 ', ' as p0 ')};", made[1]
    member = None
    if roll < 0.45:
        member = shared_member(rng, names, rows, mid_names, mid_rows)
    text, _, out = read_select(
        rng, mid_keys, mid_names, mid_rows, prefix="s", member=member, label="p"
    )
    return f"{head}\n{text};", out


SEEDS = 400
MODELS = ("base", "summary")
# 0.3.563: a column of `s`'s identity was keyed by its siblings, a group by a
# `by *` column of `r` read as a grand total, a one-row body claimed its rank's
# grain (each on main)
FOUND_SEEDS: list[int] = [
    *(455, 585, 620, 809, 889, 1018, 1060, 1061, 1204),
    *(8713, 9770, 27267, 27926, 32981, 37350, 37649, 37768),
    # two merged copies of a CTE joined its base twice (on main)
    1210,
    # an avg over an avg column: the oracle's avg is exact until compared
    38152,
    # #1366: a body resolved under its reader pads on its own verdict; a gate
    # inside a body reaches the total beside it
    *(712, 1117),
    # beside an empty population (#1374)
    132,
    1167,
    1860,
    1024,
    1100,
    1581,
    1604,
    1797,
    1976,
]
OPEN: dict[tuple[int, str], str | None] = {}


def cases():
    for seed in dict.fromkeys((*range(SEEDS), *FOUND_SEEDS, *(s for s, _ in OPEN))):
        for model in MODELS:
            marks = [pytest.mark.xfail(strict=True)] if (seed, model) in OPEN else []
            yield pytest.param(seed, model, marks=marks)


@cache
def fresh(model: str) -> tuple[Executor, Environment]:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    return exec, deepcopy(exec.environment)


@pytest.mark.parametrize("seed, model", list(cases()))
def test_nested_rowset_matches_raw_row_oracle(seed: int, model: str):
    """Each case plans on a copy of the parsed model, as the sweep does."""
    query, expected = shape8(seed)
    exec, pristine = fresh(model)
    exec.environment = deepcopy(pristine)
    try:
        sql = exec.generate_sql(query)[-1]
        rows = exec.execute_raw_sql(sql).fetchall()
    except Exception as e:
        if REJECTED in str(e):
            return
        if (reason := OPEN.get((seed, model))) is not None and reason not in str(e):
            pytest.fail(f"{query}\n{e}", pytrace=False)
        raise
    assert same_rows(rows, expected), f"{query}\n{sql}"
