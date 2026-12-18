"""`formal/Trilogy/Filters.lean` (`filter_over_groups_keys_them`): a filtered
column whose condition reads only aggregates is a value of the select's rows
like any other, whatever groups it was computed over. A shown key, one such
filter and a value by the key, crossed: each row is a tree's, read off the
raw rows in Python."""

from itertools import product

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, ROWS, SUMMARY, same_rows
from trilogy import Dialects

TREES = ROWS


def big(t: dict):
    return None if t["height"] is None else t["height"] > 2


def fc(t: dict):
    return "b" if t["tree_form"] == "broadleaf" else "o"


KEYS = {
    "height > 2 as k": big,
    "case when tree_form = 'broadleaf' then 'b' else 'o' end as k": fc,
    "coalesce(tree_form, 'none') as k": lambda t: t["tree_form"] or "none",
    "tall as k": lambda t: t["tall"],
    "tag as k": lambda t: t["tag"],
    "city as k": lambda t: t["city"],
}

AGGS = {
    "min": lambda xs: min(xs) if xs else None,
    "sum": lambda xs: sum(xs) if xs else None,
    "count": len,
}


def by(agg: str, column: str, t: dict):
    values = [o["height"] for o in TREES if column == "*" or o[column] == t[column]]
    return AGGS[agg]([v for v in values if v is not None])


def holds(agg: str, column: str, op: str, bound: int, t: dict) -> bool:
    value = by(agg, column, t)
    if value is None:
        return False
    return value != bound if op == "!=" else value > bound


FILTERS = [
    ("tree_form", "min", "tree_form", "!=", 1),
    ("tree_form", "sum", "tree_form", ">", 2),
    ("species", "count", "species", ">", 1),
    ("species", "min", "tree_form", "!=", 2),
    ("city", "sum", "city", ">", 8),
    ("tree_form", "count", "*", ">", 2),
    ("tag", "sum", "city", ">", 8),
]

VALUES = {
    None: None,
    "sum(height) by k": "sum",
    "count(height) by k": "count",
}


def filter_text(f: tuple) -> str:
    column, agg, grain, op, bound = f
    return f"{column} ? {agg}(height) by {grain} {op} {bound} as v0"


def expected(key, f: tuple, value: str | None) -> list[tuple]:
    rows = []
    for t in TREES:
        row = [key(t), t[f[0]] if holds(*f[1:], t) else None]
        if value is not None:
            peers = [o["height"] for o in TREES if key(o) == key(t)]
            row.append(AGGS[VALUES[value]]([v for v in peers if v is not None]))
        rows.append(tuple(row))
    return list(dict.fromkeys(rows))


CASES = [
    pytest.param(key, f, value, model, id=f"{key}|{filter_text(f)}|{value}|{model}")
    for key, f, value, model in product(KEYS, FILTERS, VALUES, ("base", "summary"))
]


@pytest.mark.parametrize("key, f, value, model", CASES)
def test_filter_over_groups_is_a_row_value(key: str, f: tuple, value, model: str):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    targets = [key, filter_text(f), *([f"{value} as v1"] if value else [])]
    query = f"select {', '.join(targets)};"
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert same_rows(rows, expected(KEYS[key], f, value)), f"{query}\n{sql}"
