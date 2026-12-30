"""`formal/Trilogy/SelectGrain.lean`: an eleventh family of random selects
against the raw-row oracle, whose WHERE names what the select shows. A name is
two values: the WHERE tests the one every row makes, the select shows the one
the rows the WHERE kept make (`where v0 > 5 select sum(height) as v0`). Named
are the first family's targets, expressions over them, ranks, and aggregates the
model declares; beside them stand the first family's atoms. A fifth of the
seeds are read back through a rowset. A quarter name a value of each row beside
an aggregate or a rank (`max(height) by city - height`), at the row's own grain
or as the distinct values of coarser keys. An eighth aggregate a value the model
names, of a species or of a tree, each species or tree read once."""

import random
from copy import deepcopy
from functools import cache

import pytest

from tests.discovery.test_oracle_sweep_laws import (
    ARG,
    KEYSETS,
    REJECTED,
    ROW_ATOMS,
    ROWS,
    THRESHOLDS,
    aggregate,
    both,
    by_value,
    closure,
    compare,
    first,
    gate,
    grouped,
    same_rows,
    target,
)
from tests.discovery.test_oracle_sweep_laws import cond_eval as base_eval
from tests.discovery.test_oracle_sweep_laws import cond_text as base_text
from tests.discovery.test_oracle_sweep_laws import condition as base_condition
from tests.discovery.test_oracle_sweep_laws import target_eval as base_target_eval
from tests.discovery.test_oracle_sweep_laws import target_text as base_target_text
from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects, Environment
from trilogy.executor import Executor

DECLARED = {
    "city_height": ("sum", ["city"]),
    "form_top": ("max", ["tree_form"]),
    "species_count": ("count", ["species"]),
    "all_count": ("count", []),
}
# a value the model names: its text, its key and what a row makes of it
VALUES = {
    "form_score": (
        "case when tree_form = 'broadleaf' then 3 else 1 end",
        "species",
        lambda r: 3 if r["tree_form"] == "broadleaf" else 1,
    ),
    "form_more": (
        "form_score + 4",
        "species",
        lambda r: 7 if r["tree_form"] == "broadleaf" else 5,
    ),
    "form_size": (
        "len(tree_form)",
        "species",
        lambda r: r["tree_form"] and len(r["tree_form"]),
    ),
    "linden_score": (
        "filter form_score where tree_form = 'linden'",
        "species",
        lambda r: 1 if r["tree_form"] == "linden" else None,
    ),
    "twice": (
        "height * 2",
        "tree_id",
        lambda r: None if r["height"] is None else r["height"] * 2,
    ),
}
EXTRA = "".join(
    f"auto {name} <- {agg}({ARG[agg]}) by {', '.join(by) or '*'};\n"
    for name, (agg, by) in DECLARED.items()
) + "".join(f"auto {name} <- {text};\n" for name, (text, *_) in VALUES.items())
TREE_KEYS = [["tree_id"], ["tree_id", "city"]]
ROW_VALUES = {"less", "above", "rank"}
ROW_KEYSETS = TREE_KEYS + [["city"], ["species"], ["city", "species"]]


def target_text(t) -> str:
    if t[0] == "declared":
        return t[1]
    if t[0] == "plus":
        return f"{target_text(t[1])} + 1"
    if t[0] == "above":
        return f"({target_text(t[1])}) + 1"
    if t[0] == "less":
        return f"({t[1]}(height) by {', '.join(t[2]) or '*'}) - height"
    if t[0] == "rank":
        over = f" over {t[1]}" if t[1] else ""
        return f"rank tree_id{over} order by tree_id {t[2]}"
    return base_target_text(t)


def value(t, keys: list[str], row: dict, rows: list[dict]):
    """`t` on the row of `row`'s group, made of `rows`."""
    if t[0] == "declared":
        agg, by = DECLARED[t[1]]
        return by_value(rows, agg, by, row)
    if t[0] in ("plus", "above"):
        inner = value(t[1], keys, row, rows)
        return None if inner is None else inner + 1
    if t[0] == "less":
        if row["height"] is None:
            return None
        return by_value(rows, t[1], t[2], row) - row["height"]
    if t[0] == "rank":
        peers = [r["tree_id"] for r in rows if not t[1] or r[t[1]] == row[t[1]]]
        ahead = [p for p in peers if (p < row["tree_id"]) == (t[2] == "asc")]
        return 1 + len([p for p in ahead if p != row["tree_id"]])
    group = [r for r in rows if all(r[k] == row[k] for k in keys)]
    return base_target_eval(t, group, rows, row)


def cond_text(c, top: bool = False) -> str:
    if c[0] == "named":
        return f"{c[1]} {c[3]} {c[4]}"
    if c[0] == "not":
        return f"not ({cond_text(c[1])})"
    if c[0] in ("and", "or"):
        text = f"{cond_text(c[1])} {c[0]} {cond_text(c[2])}"
        return text if top else f"({text})"
    return base_text(c)


def cond_eval(c, keys: list[str], row: dict):
    if c[0] == "named":
        return compare(c[3], value(c[2], keys, row, ROWS), c[4])
    if c[0] == "not":
        return cond_eval(c[1], keys, row) is not True
    if c[0] in ("and", "or"):
        return both(c[0], cond_eval(c[1], keys, row), cond_eval(c[2], keys, row))
    return base_eval(c, row, ROWS)


def is_total(t) -> bool:
    if t[0] == "plus":
        return is_total(t[1])
    if t[0] == "declared":
        return not DECLARED[t[1]][1]
    return t[0] == "by" and not t[2]


def oracle(keys, targets, where) -> list[tuple]:
    kept = [r for r in ROWS if cond_eval(where, keys, r) is True]
    if not kept:
        if not any(map(is_total, targets)):
            return []
        # `padded_survives_beside_total`
        empty = [aggregate_of_nothing(t) for t in targets]
        return [(None,) * len(keys) + tuple(empty)]
    return [
        key + tuple(value(t, keys, first(group), kept) for t in targets)
        for key, group in grouped(kept, keys).items()
    ]


def aggregate_of_nothing(t):
    if t[0] == "declared":
        return aggregate(DECLARED[t[1]][0], [])
    if t[0] == "plus":
        inner = aggregate_of_nothing(t[1])
        return None if inner is None else inner + 1
    return None if t[0] == "rank" else aggregate(t[1], [])


def column(rng: random.Random, keys: list[str]):
    roll = rng.random()
    if "tree_id" in keys and roll < 0.5:
        return ("rank", rng.choice([None, "city"]), rng.choice(["asc", "desc"]))
    if roll < 0.2:
        names = [n for n, (_, by) in DECLARED.items() if set(by) <= closure(keys)]
        return ("declared", rng.choice(names))
    if "tree_id" in keys:
        return ("by", rng.choice(["count", "sum", "max"]), rng.choice([[], ["city"]]))
    picked = target(rng, keys)
    if picked[1].startswith("bool"):
        picked = ("agg", "sum")
    return ("plus", picked) if roll > 0.85 else picked


def condition(rng: random.Random, targets: list, depth: int):
    roll = rng.random()
    if depth and roll < 0.55:
        sides = (condition(rng, targets, depth - 1) for _ in range(2))
        return (rng.choice(["and", "and", "or"]), *sides)
    if depth and roll < 0.62:
        return ("not", condition(rng, targets, depth - 1))
    roll = rng.random()
    if roll < 0.6:
        i = rng.randrange(len(targets))
        shown = targets[i]
        name = shown[1] if shown[0] == "declared" else f"v{i}"
        bounds = range(4) if shown[0] in ROW_VALUES else THRESHOLDS
        return ("named", name, shown, rng.choice("<>="), rng.choice(bounds))
    return rng.choice(ROW_ATOMS) if roll < 0.85 else gate(rng)


def row_column(rng: random.Random):
    roll = rng.random()
    if roll < 0.65:
        by = rng.choice([[], ["city"], ["species"], ["city", "species"]])
        agg = rng.choice(["min", "max", "sum"])
        return ("less", agg, by)
    rank = ("rank", rng.choice([None, "city"]), rng.choice(["asc", "desc"]))
    return ("above", rank) if roll < 0.9 else rank


def row_oracle(keys, targets, where) -> list[tuple]:
    kept = [r for r in ROWS if cond_eval(where, keys, r) is True]
    shown = (
        tuple(r[k] for k in keys) + tuple(value(t, keys, r, kept) for t in targets)
        for r in kept
    )
    return list(dict.fromkeys(shown))


def row_shape(seed: int) -> tuple[str, list[tuple]]:
    rng = random.Random(seed * 23 + 5)
    keys = rng.choice(ROW_KEYSETS)
    targets = [row_column(rng) for _ in range(rng.choice([1, 1, 2]))]
    where = condition(rng, targets, rng.choice([0, 0, 1, 2]))
    columns = [*keys, *(f"{target_text(t)} as v{i}" for i, t in enumerate(targets))]
    query = f"select {', '.join(columns)} where {cond_text(where)};"
    return query, row_oracle(keys, targets, where)


def over_value(agg: str, name: str, group: list[dict]):
    _, key, of = VALUES[name]
    return aggregate(agg, list({r[key]: of(r) for r in group}.values()))


def value_shape(seed: int) -> tuple[str, list[tuple]]:
    """Aggregates over named values, under a WHERE of the first family's."""
    rng = random.Random(seed * 29 + 7)
    keys = rng.choice(KEYSETS)
    aggs = ["sum", "sum", "count", "avg", "max"]
    targets = [
        (rng.choice(aggs), rng.choice(list(VALUES)))
        for _ in range(rng.choice([1, 1, 2]))
    ]
    where = base_condition(rng, rng.choice([0, 0, 1]))
    columns = [*keys, *(f"{agg}({v}) as v{i}" for i, (agg, v) in enumerate(targets))]
    kept = [r for r in ROWS if base_eval(where, r, ROWS) is True]
    return f"select {', '.join(columns)} where {base_text(where)};", [
        key + tuple(over_value(agg, v, group) for agg, v in targets)
        for key, group in grouped(kept, keys).items()
    ]


def shape11(seed: int) -> tuple[str, list[tuple]]:
    if seed % 8 == 5:
        return value_shape(seed)
    if seed % 4 == 3:
        return row_shape(seed)
    rng = random.Random(seed * 17 + 3)
    keys = rng.choice(KEYSETS[1:] + TREE_KEYS)
    targets = [column(rng, keys) for _ in range(rng.choice([1, 1, 2]))]
    where = condition(rng, targets, rng.choice([0, 1, 1, 2]))
    names = [*keys]
    columns = [*keys]
    for i, t in enumerate(targets):
        names.append(t[1] if t[0] == "declared" else f"v{i}")
        columns.append(t[1] if t[0] == "declared" else f"{target_text(t)} as v{i}")
    if len(set(names)) < len(names):
        targets, names, columns = targets[:1], names[:-1], columns[:-1]
    query = f"select {', '.join(columns)} where {cond_text(where, seed % 2 == 1)}"
    if rng.random() < 0.2:
        query = f"with r as {query}; select " + ", ".join(f"r.{n}" for n in names)
    return query + ";", oracle(keys, targets, where)


SEEDS = 600
MODELS = ("base", "summary")


@cache
def fresh(model: str) -> tuple[Executor, Environment]:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else "") + EXTRA)
    return exec, deepcopy(exec.environment)


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("seed", range(SEEDS))
def test_named_gate_matches_raw_row_oracle(seed: int, model: str):
    query, expected = shape11(seed)
    exec, pristine = fresh(model)
    exec.environment = deepcopy(pristine)
    try:
        sql = exec.generate_sql(query)[-1]
    except Exception as e:
        if REJECTED in str(e):
            return
        raise
    rows = exec.execute_raw_sql(sql).fetchall()
    assert same_rows(rows, expected), f"{query}\n{sql}"
