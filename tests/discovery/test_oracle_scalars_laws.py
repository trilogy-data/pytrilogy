"""`formal/Trilogy/Population.lean` (`completed`, `storage_independence`): a
tenth family of random selects against the raw-row oracle, one-row values
beside rows. Two sources store `<*>` scalars (`fun` and the NULL `gone`,
`other`); a select shows them, constants, totals of them and expressions over
them beside keys and aggregates, and its WHERE tests them alone, against each
other, a total or a row, and totals of them, beside the first family's atoms. A
WHERE may name a total the select shows. A quarter of the seeds read `void_*`,
the same model over no records, and a fifth are read back through a rowset.

Semantics are the first family's, and `completed`'s: a select no key of which
is kept is one padded row beside a total, or beside a scalar where the WHERE
is true of a row (over no records, of the row holding none). A total the WHERE
names reads the rows before it, the one shown those after."""

import random
import re
from copy import deepcopy
from functools import cache

import pytest

from tests.discovery.test_oracle_sweep_laws import (
    ARG,
    GATE_AGGS,
    KEYSETS,
    ROW_ATOMS,
    ROWS,
    THRESHOLDS,
    aggregate,
    both,
    by_value,
    compare,
    first,
    gate,
    grouped,
    same_rows,
    target,
)
from tests.discovery.test_oracle_sweep_laws import cond_eval as base_eval
from tests.discovery.test_oracle_sweep_laws import cond_text as base_text
from tests.discovery.test_oracle_sweep_laws import target_eval as base_target_eval
from tests.discovery.test_oracle_sweep_laws import target_text as base_target_text
from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects, Environment
from trilogy.executor import Executor

SCALARS = {"fun": 47, "gone": None, "other": 3}
NAMES = re.compile(
    r"\b(tree_id|city|species|height|tag|tall|tree_form|trees|enrichment)\b"
)


def void(text: str) -> str:
    return NAMES.sub(r"void_\1", text)


EXTRA = """
property <*>.fun int;
property <*>.gone int;
property <*>.other int;
root datasource scalars (fun: fun, gone: ?gone)
query '''select 47 as fun, cast(null as int) as gone''';
root datasource others (other: other) query '''select 3 as other''';
""" + re.sub(
    r"'''(.*?)'''",
    r"'''select * from (\1) where false'''",
    void(BASE),
    flags=re.DOTALL,
)
SCALAR_ATOMS = [
    ("scalar", "fun", ">", 40),
    ("scalar", "fun", ">", 50),
    ("scalar", "other", "<", 5),
    ("scalar", "other", "=", 9),
    ("scalar", "gone", "=", 1),
    ("scalar", "fun", ">", "other"),
    ("scalar", "other", ">", "fun"),
    ("scalar", "fun", ">", "gone"),
    ("scalar_null", "gone", True),
    ("scalar_null", "fun", True),
]
# columns that are a scalar whatever the row, by the scalars they read
VALUES = {
    "1": lambda s: 1,
    "fun": lambda s: s["fun"],
    "other": lambda s: s["other"],
    "gone": lambda s: s["gone"],
    "fun + 1": lambda s: s["fun"] + 1,
    "fun - other": lambda s: s["fun"] - s["other"],
    "coalesce(gone, other)": lambda s: s["other"],
}


ONE_ROW = ("scalar", "scalar_null", "scalar_total")


def cond_text(c, top: bool = False) -> str:
    kind = c[0]
    if kind == "scalar":
        return f"{c[1]} {c[2]} {c[3]}"
    if kind == "scalar_null":
        return f"{c[1]} is {'' if c[2] else 'not '}null"
    if kind == "against_total":
        return f"{c[1]} {c[2]} {c[3]}({ARG[c[3]]}) by *"
    if kind == "against_row":
        return f"{c[1]} {c[2]} height"
    if kind == "scalar_total":
        return f"{c[1]}({c[2]}) by * {c[3]} {c[4]}"
    if kind == "named":
        return f"v{c[1]} {c[3]} {c[4]}"
    if kind == "not":
        return f"not ({cond_text(c[1])})"
    if kind in ("and", "or"):
        text = f"{cond_text(c[1])} {kind} {cond_text(c[2])}"
        return text if top else f"({text})"
    return base_text(c)


def cond_eval(c, row: dict, scope: list[dict]):
    kind = c[0]
    if kind == "scalar":
        return compare(c[2], SCALARS[c[1]], SCALARS.get(c[3], c[3]))
    if kind == "scalar_null":
        return (SCALARS[c[1]] is None) == c[2]
    if kind == "against_total":
        return compare(c[2], SCALARS[c[1]], by_value(scope, c[3], [], row))
    if kind == "against_row":
        return compare(c[2], SCALARS[c[1]], row["height"])
    if kind == "scalar_total":
        return compare(c[3], aggregate(c[1], [VALUES[c[2]](SCALARS)]), c[4])
    if kind == "named":
        total = c[2]
        if total[0] == "of_scalar":
            return cond_eval(("scalar_total", *total[1:], *c[3:]), row, scope)
        return compare(c[3], by_value(scope, total[1], [], row), c[4])
    if kind == "not":
        return cond_eval(c[1], row, scope) is not True
    if kind in ("and", "or"):
        return both(kind, cond_eval(c[1], row, scope), cond_eval(c[2], row, scope))
    return base_eval(c, row, scope)


def one_row(c) -> bool:
    return c[0] in (*ONE_ROW, "against_total", "named") or (
        c[0].startswith("gate") and not c[2]
    )


def no_record_eval(c, negated: bool = False):
    """The WHERE of the row that holds no record (`Pred.eval`): a test of a
    record is unknown there, and so is its `not`."""
    kind = c[0]
    if kind == "not":
        return no_record_eval(c[1], not negated)
    if kind in ("and", "or"):
        flipped = {"and": "or", "or": "and"}[kind] if negated else kind
        return both(flipped, *(no_record_eval(x, negated) for x in c[1:]))
    if not one_row(c):
        return None
    value = cond_eval(c, {}, [])
    return value is not True if negated else value


def target_text(t) -> str:
    kind = t[0]
    if kind == "value":
        return t[1]
    if kind == "of_scalar":
        return f"{t[1]}({t[2]}) by *"
    if kind == "plus":
        return f"{base_target_text(t[1])} + {t[2]}"
    return base_target_text(t)


def target_eval(t, group: list[dict], kept: list[dict], row: dict, any_row: bool):
    kind = t[0]
    if kind == "value":
        return VALUES[t[1]](SCALARS)
    if kind == "of_scalar":
        return aggregate(t[1], [VALUES[t[2]](SCALARS)] if any_row else [])
    if kind == "plus":
        value = base_target_eval(t[1], group, kept, row)
        return None if value is None else value + SCALARS[t[2]]
    return base_target_eval(t, group, kept, row)


def is_total(t) -> bool:
    if t[0] == "plus":
        return is_total(t[1])
    return t[0] == "of_scalar" or (t[0] == "by" and not t[2])


def oracle(keys, targets, where, having, rows: list[dict]) -> list[tuple]:
    kept = [r for r in rows if where is None or cond_eval(where, r, rows) is True]
    any_row = bool(kept) or (
        not rows and (where is None or no_record_eval(where) is True)
    )
    padded = any(map(is_total, targets)) or (
        any_row and any(t[0] == "value" for t in targets)
    )
    if not keys:
        padded = padded or any(t[0] != "value" for t in targets)
    groups = grouped(kept, keys) if kept else {}
    if not groups and padded:
        groups = {(None,) * len(keys): []}
    out = []
    for key, group in groups.items():
        row = first(group)
        values = [target_eval(t, group, kept, row, any_row) for t in targets]
        if having and compare(having[1], values[having[0]], having[2]) is not True:
            continue
        out.append(key + tuple(values))
    return out


def atom(rng: random.Random, targets: list):
    # `targets` is empty for a keyless select, which may not name its own total
    named = [i for i, t in enumerate(targets) if t[0] != "plus" and is_total(t)]
    roll = rng.random()
    if named and roll < 0.35:
        i = rng.choice(named)
        return ("named", i, targets[i], rng.choice("<>="), rng.choice(THRESHOLDS))
    if roll < 0.4:
        agg, name = rng.choice(["count", "sum", "max"]), rng.choice(["fun", "gone"])
        op, threshold = rng.choice("<>="), rng.choice(THRESHOLDS)
        return ("scalar_total", agg, name, op, threshold)
    if roll < 0.6:
        return rng.choice(SCALAR_ATOMS)
    if roll < 0.68:
        name, agg = rng.choice(["fun", "other"]), rng.choice(GATE_AGGS)
        return ("against_total", name, rng.choice("<>"), agg)
    if roll < 0.74:
        return ("against_row", rng.choice(["fun", "other"]), rng.choice("<>"))
    return rng.choice(ROW_ATOMS) if roll < 0.9 else gate(rng)


def condition(rng: random.Random, targets: list, depth: int):
    roll = rng.random()
    if depth and roll < 0.55:
        sides = (condition(rng, targets, depth - 1) for _ in range(2))
        return (rng.choice(["and", "and", "or"]), *sides)
    if depth and roll < 0.62:
        return ("not", condition(rng, targets, depth - 1))
    return atom(rng, targets)


def column(rng: random.Random, keys: list[str]):
    roll = rng.random()
    if roll < 0.35:
        return ("value", rng.choice(list(VALUES)))
    if roll < 0.55:
        return ("by", rng.choice(GATE_AGGS), [])
    if roll < 0.65:
        agg = rng.choice(["count", "sum", "max"])
        return ("of_scalar", agg, rng.choice(["1", "fun", "gone"]))
    if roll < 0.8:
        counted = rng.choice(
            [("agg", "count"), ("by", rng.choice(["count", "sum"]), [])]
        )
        return ("plus", counted, rng.choice(["fun", "other"]))
    return target(rng, keys)


def shape10(seed: int) -> tuple[str, list[tuple]]:
    rng = random.Random(seed * 13 + 5)
    keys = rng.choice(KEYSETS)
    targets = [column(rng, keys) for _ in range(rng.choice([1, 2, 2, 3]))]
    where = (
        condition(rng, targets if keys else [], rng.choice([0, 1, 2]))
        if rng.random() < 0.9
        else None
    )
    numeric = [
        i
        for i, t in enumerate(targets)
        if not (t[0] == "agg" and t[1].startswith("bool"))
    ]
    hv = None
    if numeric and rng.random() < 0.15:
        hv = (rng.choice(numeric), rng.choice("<>"), rng.choice(THRESHOLDS))
    empty = rng.random() < 0.25
    names = [*keys, *(f"v{i}" for i in range(len(targets)))]
    columns = [*keys, *(f"{target_text(t)} as v{i}" for i, t in enumerate(targets))]
    query = "select " + ", ".join(columns)
    if where:
        query += " where " + cond_text(where, top=seed % 2 == 1)
    if hv:
        query += f" having v{hv[0]} {hv[1]} {hv[2]}"
    if rng.random() < 0.2:
        query = f"with r as {query}; select " + ", ".join(f"r.{n}" for n in names)
    if empty:
        query = void(query)
    return query + ";", oracle(keys, targets, where, hv, [] if empty else ROWS)


SEEDS = 600
MODELS = ("base", "summary")
# past SEEDS, those the planner failed when the family was written
FOUND_SEEDS = [
    601,
    613,
    615,
    627,
    637,
    663,
    664,
    665,
    671,
    690,
    692,
    693,
    694,
    698,
    702,
    707,
    720,
    729,
    739,
    750,
    760,
    762,
    769,
    776,
    790,
    799,
    807,
    822,
    827,
    829,
    832,
    835,
    842,
    850,
    851,
    857,
    859,
    868,
    875,
    876,
    880,
    883,
    891,
    896,
    900,
    901,
    914,
    928,
    933,
    950,
    963,
    966,
    989,
    995,
    2145,
    2376,
    3119,
    3938,
    4484,
]


@cache
def fresh(model: str) -> tuple[Executor, Environment]:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else "") + EXTRA)
    return exec, deepcopy(exec.environment)


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("seed", [*range(SEEDS), *FOUND_SEEDS])
def test_scalar_select_matches_raw_row_oracle(seed: int, model: str):
    """Each case plans on a copy of the parsed model, as the sweep does."""
    query, expected = shape10(seed)
    exec, pristine = fresh(model)
    exec.environment = deepcopy(pristine)
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert same_rows(rows, expected), f"{query}\n{sql}"


@pytest.mark.parametrize(
    "query",
    [
        "select city, min(height) as v where fun > 40 or count(fun) by * > 3",
        (
            "select city, tree_form, min(height ? tree_form = 'linden') as v"
            " where fun > 40 or count(fun) by * > 3"
        ),
        "select city, species where count(tree_id) by tree_form = 1 or fun > 40",
        "select city, species where count(tree_id) by tree_form = 1 or gone = 1",
        "select city, species where count(tree_id) by tree_form = other - 2",
    ],
)
def test_a_scalar_in_a_gate_keeps_the_summary_read(query: str):
    rows = {}
    for model in MODELS:
        exec, pristine = fresh(model)
        exec.environment = deepcopy(pristine)
        sql = exec.generate_sql(f"{query};")[-1]
        rows[model] = exec.execute_raw_sql(sql).fetchall()
    assert 'as "trees"' not in sql, sql
    assert rows["base"] and same_rows(rows["summary"], [tuple(r) for r in rows["base"]])
