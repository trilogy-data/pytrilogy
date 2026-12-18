"""`formal/Trilogy/Filters.lean` (`filtered_total_is_per_row`): a total
(`by *`) is one value for the statement, but `t ? c` is a value of each row,
`t` where `c` holds and NULL elsewhere, like its constant twin `1 ? c`. Shown
keys, a filtered total and a companion, crossed: each row is a tree's, read
off the raw rows in Python."""

from itertools import product

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, ROWS, SUMMARY, same_rows
from trilogy import Dialects

TREES = ROWS
HEIGHTS = [t["height"] for t in TREES if t["height"] is not None]

KEYSETS = [
    [],
    ["city"],
    ["species"],
    ["tag"],
    ["city", "species"],
    ["tree_id"],
]

TOTALS = {
    "max(height) by *": max(HEIGHTS),
    "min(height) by *": min(HEIGHTS),
    "sum(height) by *": sum(HEIGHTS),
    "count(tree_id) by *": len(TREES),
    "(sum(height) by *) + 1": sum(HEIGHTS) + 1,
}


def tag_max(t: dict):
    return max(
        o["height"] for o in TREES if o["tag"] == t["tag"] and o["height"] is not None
    )


CONDITIONS = {
    "tag = 'x'": lambda t: t["tag"] == "x",
    "city = 'A'": lambda t: t["city"] == "A",
    "species = 'Acer'": lambda t: t["species"] == "Acer",
    "height > 2": lambda t: t["height"] is not None and t["height"] > 2,
    "max(height) by tag > 5": lambda t: tag_max(t) > 5,
}

# what one value of `t ? c` stands for, as for `1 ? c`: a key the condition
# reads, else the row
VALUE_GRAIN = {
    "city = 'A'": "city",
    "species = 'Acer'": "species",
}

COMPANIONS = [None, "count(tree_id) as n"]


def filtered(total: str, condition: str, t: dict):
    return TOTALS[total] if CONDITIONS[condition](t) else None


def expected(keys: list[str], total: str, condition: str, companion) -> list[tuple]:
    rows = TREES
    if not keys and companion is None:
        # a select of filter values alone keeps the rows its condition keeps
        rows = [t for t in TREES if CONDITIONS[condition](t)]
    groups: dict[tuple, int] = {}
    for t in rows:
        group = (*(t[k] for k in keys), filtered(total, condition, t))
        groups[group] = groups.get(group, 0) + 1
    if companion is None:
        return list(groups)
    return [(*group, n) for group, n in groups.items()]


def run(model: str, query: str):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    return exec.execute_raw_sql(sql).fetchall(), sql


SHOWN = [
    pytest.param(
        keys,
        total,
        condition,
        companion,
        model,
        id=f"{keys}|{total}|{condition}|{companion}|{model}",
    )
    for keys, total, condition, companion, model in product(
        KEYSETS, TOTALS, CONDITIONS, COMPANIONS, ("base", "summary")
    )
]


@pytest.mark.parametrize("keys, total, condition, companion, model", SHOWN)
def test_filtered_total_is_a_row_value(
    keys: list[str], total: str, condition: str, companion, model: str
):
    targets = [
        *keys,
        f"({total}) ? {condition} as f",
        *([companion] if companion else []),
    ]
    query = f"select {', '.join(targets)};"
    rows, sql = run(model, query)
    assert same_rows(
        rows, expected(keys, total, condition, companion)
    ), f"{query}\n{sql}"


AGGREGATED = [
    pytest.param(
        keys,
        total,
        condition,
        agg,
        model,
        id=f"{keys}|{total}|{condition}|{agg}|{model}",
    )
    for keys, total, condition, agg, model in product(
        KEYSETS[:4], TOTALS, CONDITIONS, ("sum", "count"), ("base", "summary")
    )
]


@pytest.mark.parametrize("keys, total, condition, agg, model", AGGREGATED)
def test_aggregate_of_filtered_total_reads_each_row(
    keys: list[str], total: str, condition: str, agg: str, model: str
):
    query = f"select {', '.join([*keys, f'{agg}(({total}) ? {condition}) as s'])};"
    rows, sql = run(model, query)
    grain = VALUE_GRAIN.get(condition, "tree_id")
    groups: dict[tuple, dict] = {}
    for t in TREES:
        values = groups.setdefault(tuple(t[k] for k in keys), {})
        if (value := filtered(total, condition, t)) is not None:
            values[t[grain]] = value
    want = [
        (*group, (sum(vs.values()) if vs else None) if agg == "sum" else len(vs))
        for group, vs in groups.items()
    ]
    assert same_rows(rows, want), f"{query}\n{sql}"
