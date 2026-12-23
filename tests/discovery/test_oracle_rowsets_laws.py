"""`formal/Trilogy/Rowsets.lean` (`rowset_reads_its_rows`,
`rowset_membership_is_identity`): a seventh family of random selects against
the raw-row oracle of `test_oracle_sweep_laws.py`, in what no earlier family
writes: a rowset. The select of one of the four earlier generated families
(`shape3` to `shape6`) is named `with r as ...`, and an outer select reads it
back: its columns projected and grouped, aggregated beside a WHERE, a WHERE
aggregate and a HAVING over them, ranked; or a base select tests a key against
a rowset column (`species in r.species`).

Semantics: a rowset holds exactly the rows its select returns, after its
WHERE, HAVING, `order by` and `limit`, and nothing outside it filters them.
An outer select reads those rows as any select reads a table: a select of
columns is their distinct tuples, an aggregate reads one value per rowset row
(`count(r.k)` of a key the inner select grouped by counts its distinct
non-null values), a WHERE keeps rows before grouping and a WHERE aggregate
reads every row, as in the earlier families. A membership `x in r.c` matches
by identity (a NULL is in a set holding NULL) against the column's values."""

import random
from collections import defaultdict
from copy import deepcopy
from fractions import Fraction
from functools import cache

import pytest

from tests.discovery.test_oracle_compositions_laws import shape4
from tests.discovery.test_oracle_expressions_laws import (
    KEYSETS3,
    ROWS3,
    ordered,
    shape3,
)
from tests.discovery.test_oracle_filters_laws import shape6
from tests.discovery.test_oracle_spellings_laws import OPS, compare
from tests.discovery.test_oracle_sweep_laws import (
    REJECTED,
    THRESHOLDS,
    aggregate,
    both,
    lit,
    reads_total,
    same_rows,
)
from tests.discovery.test_oracle_windows_laws import shape5
from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects, Environment
from trilogy.executor import Executor

INNER = (shape3, shape4, shape5, shape6)
# keys of the model: `count` of one counts its distinct values
MODEL_KEYS = {"tree_id", "city", "species"}
# a base column a membership tests, and the rowset columns of its type
MEMBER_KEYS = ["city", "species", "tree_form", "tag", "tree_id"]
NUM_AGGS = ["sum", "max", "min", "avg"]


def inner(seed: int) -> tuple[str, list[str], list[str], list[tuple]]:
    """The inner select's text, its key names, all its output names and rows."""
    query, rows = INNER[seed % len(INNER)](seed)
    keys = list(random.Random(seed).choice(KEYSETS3))
    body = query.rstrip(";")
    values = sum(1 for i in range(8) if f" as v{i}" in body)
    names = keys + [f"v{i}" for i in range(values)]
    if rows and len(rows[0]) != len(names):
        # a select of one filtered value alone returns no keys
        names = names[len(names) - len(rows[0]) :]
        keys = [k for k in keys if k in names]
    return body, keys, names, rows


def kind(name: str, rows: list[tuple], names: list[str]):
    """`num`, `bool`, `str`, or None where the rows decide no type."""
    if name in ("tall", "big"):
        return "bool"
    if name in ("tree_id", "city", "species", "tree_form", "tag", "fc", "form0"):
        return "str"
    present = [r[names.index(name)] for r in rows if r[names.index(name)] is not None]
    if not present:
        return None
    if all(isinstance(v, bool) for v in present):
        return "bool"
    if all(isinstance(v, str) for v in present):
        return "str"
    if all(isinstance(v, (int, float, Fraction)) for v in present):
        return "num"
    return None


def shown(v):
    """An exact average as the query writes it: six decimals."""
    return round(float(v), 6) if isinstance(v, Fraction) else v


def value_lits(name: str, rows: list[tuple], names: list[str], rng: random.Random):
    seen = sorted({shown(r[names.index(name)]) for r in rows} - {None}, key=repr)
    return seen + ["zz"] if seen else ["zz"]


def atom(rng: random.Random, names: list[str], kinds: dict, rows: list[tuple]):
    name = rng.choice(names)
    k = kinds[name]
    roll = rng.random()
    if roll < 0.25 or k is None:
        return ("null", name, rng.random() < 0.5)
    if k == "num":
        return ("cmp", name, rng.choice(OPS), rng.choice(THRESHOLDS))
    if k == "bool":
        return ("bool", name, rng.random() < 0.5)
    return ("eq", name, rng.choice(value_lits(name, rows, names, rng)))


def where_cond(rng, names, kinds, rows, keys, depth):
    roll = rng.random()
    if depth > 0 and roll < 0.3:
        return (
            rng.choice(["and", "or"]),
            where_cond(rng, names, kinds, rows, keys, depth - 1),
            where_cond(rng, names, kinds, rows, keys, depth - 1),
        )
    if depth > 0 and roll < 0.38:
        return ("not", where_cond(rng, names, kinds, rows, keys, depth - 1))
    nums = [n for n in names if kinds[n] == "num"]
    if nums and roll > 0.8:
        by = rng.choice([[], *[[k] for k in keys]])
        return (
            "gate",
            rng.choice(NUM_AGGS[:3]),
            rng.choice(nums),
            by,
            rng.choice(OPS),
            rng.choice(THRESHOLDS),
        )
    return atom(rng, names, kinds, rows)


def rcol(name: str, prefix: str = "r") -> str:
    return f"{prefix}.{name}" if prefix else name


def cond_text(c, top: bool = False, prefix: str = "r") -> str:
    k = c[0]
    col = rcol(c[1], prefix) if k in ("null", "cmp", "bool", "eq") else ""
    if k == "null":
        return f"{col} is {'' if c[2] else 'not '}null"
    if k == "cmp":
        return f"{col} {c[2]} {lit(c[3])}"
    if k == "bool":
        return f"{col} = {'true' if c[2] else 'false'}"
    if k == "eq":
        return f"{col} = {lit(c[2])}"
    if k == "gate":
        by = ", ".join(rcol(b, prefix) for b in c[3]) or "*"
        return f"{c[1]}({rcol(c[2], prefix)}) by {by} {c[4]} {lit(c[5])}"
    if k == "not":
        return f"not ({cond_text(c[1], prefix=prefix)})"
    text = f"{cond_text(c[1], prefix=prefix)} {k} {cond_text(c[2], prefix=prefix)}"
    return text if top else f"({text})"


def cond_eval(c, row: dict, rows: list[dict]):
    k = c[0]
    if k == "null":
        return (row[c[1]] is None) == c[2]
    if k == "cmp":
        return compare(c[2], row[c[1]], c[3])
    if k == "bool":
        return None if row[c[1]] is None else row[c[1]] == c[2]
    if k == "eq":
        return None if row[c[1]] is None else row[c[1]] == c[2]
    if k == "gate":
        group = [r for r in rows if all(r[b] == row[b] for b in c[3])]
        return compare(c[4], aggregate(c[1], [r[c[2]] for r in group]), c[5])
    if k == "not":
        return cond_eval(c[1], row, rows) is not True
    return both(k, cond_eval(c[1], row, rows), cond_eval(c[2], row, rows))


def agg_value(agg: str, name: str, group: list[dict], keys: list[str]):
    values = [r[name] for r in group]
    if agg == "count":
        present = [v for v in values if v is not None]
        return len(set(present)) if name in keys else len(present)
    if agg == "avg":
        present = [v for v in values if v is not None]
        return (
            Fraction(sum(Fraction(v) for v in present), len(present))
            if present
            else None
        )
    return aggregate(agg, values)


def outer_target(rng, names, kinds, inner_keys, group):
    nums = [n for n in names if kinds[n] == "num"]
    counted = [n for n in inner_keys if n in MODEL_KEYS]
    roll = rng.random()
    if roll < 0.2 and group:
        return ("rank", rng.choice(nums or names), rng.random() < 0.5)
    if (roll < 0.45 or not nums) and counted:
        return ("agg", "count", rng.choice(counted), None)
    if not nums:
        return None
    by = None
    if rng.random() < 0.3:
        by = rng.choice([[], *[[g] for g in group]])
    return ("agg", rng.choice(NUM_AGGS), rng.choice(nums), by)


def target_text(t, group: list[str], prefix: str = "r") -> str:
    if t[0] == "rank":
        over = f" over {rcol(group[0], prefix)}" if len(group) > 1 else ""
        by = ", ".join(rcol(g, prefix) for g in group)
        direction = "desc" if t[2] else "asc"
        return (
            f"rank {rcol(group[-1], prefix)}{over} order by "
            f"max({rcol(t[1], prefix)}) by {by} {direction} nulls last"
        )
    text = f"{t[1]}({rcol(t[2], prefix)})"
    if t[3] is not None:
        text += " by " + (", ".join(rcol(b, prefix) for b in t[3]) or "*")
    return text


def rank_values(t, group_names: list[str], groups: dict) -> dict:
    """`rank g over p by max(x)`: a rank among the groups sharing `p`, by the
    groups' max, NULLs last; ties share the lowest rank."""
    out = {}
    part = group_names[:1] if len(group_names) > 1 else []
    parts: dict[tuple, list] = defaultdict(list)
    for key, rows in groups.items():
        parts[tuple(key[group_names.index(p)] for p in part)].append(
            (key, aggregate("max", [r[t[1]] for r in rows]))
        )
    for members in parts.values():
        present = sorted(
            (m for m in members if m[1] is not None), key=lambda m: m[1], reverse=t[2]
        )
        absent = [m for m in members if m[1] is None]
        ordered_members = present + absent
        for key, value in ordered_members:
            out[key] = 1 + sum(
                1
                for _, other in ordered_members
                if (
                    other is not None
                    and (value is None or (other > value if t[2] else other < value))
                )
            )
    return out


def read_shape(rng, body, keys, names, rows):
    text, _, out = read_select(rng, keys, names, rows)
    return f"with r as {body};\n{text};", out


def read_select(rng, keys, names, rows, prefix: str = "r", member=None, label="o"):
    """A select reading rowset `prefix` (its columns `names`, its `rows`): the
    select's text, its output names and its rows. `member`, a `(column,
    values, negate, set text)` test against another rowset's column, is ANDed
    into the WHERE. `label` prefixes the select's aliases."""
    kinds = {n: kind(n, rows, names) for n in names}
    table = [dict(zip(names, r)) for r in rows]
    group = rng.sample(names, min(len(names), rng.choice([0, 1, 1, 2])))
    targets = [
        t
        for t in (
            outer_target(rng, names, kinds, keys, group)
            for _ in range(rng.choice([0, 1, 1, 2]))
        )
        if t is not None and (t[0] != "rank" or group)
    ]
    if not group and not targets:
        group = names[:1]
    where = (
        where_cond(rng, names, kinds, rows, keys, rng.choice([0, 1]))
        if rng.random() < 0.5
        else None
    )
    outputs = [rcol(g, prefix) for g in group] + [
        f"{target_text(t, group, prefix)} as {label}{i}" for i, t in enumerate(targets)
    ]
    labels = [rcol(g, prefix) for g in group] + [
        f"{label}{i}" for i in range(len(targets))
    ]
    hv = None
    numeric = [
        i
        for i, t in enumerate(targets)
        if t[0] == "rank" or t[1] in ("count", "sum", "max", "min")
    ]
    if numeric and rng.random() < 0.25:
        hv = (rng.choice(numeric), rng.choice(OPS), rng.choice(THRESHOLDS))
    order = limit = None
    if rng.random() < 0.3:
        cols = list(range(len(labels)))
        rng.shuffle(cols)
        order = [(i, rng.random() < 0.5, rng.random() < 0.5) for i in cols]
        limit = rng.choice([1, 2, 3])
    q = "select " + ", ".join(outputs)
    tests = []
    if where:
        top = member is None or where[0] != "or"
        tests.append(cond_text(where, top=top, prefix=prefix))
    if member:
        neg = "not in" if member[2] else "in"
        tests.append(f"{rcol(member[0], prefix)} {neg} {member[3]}")
    if tests:
        q += " where " + " and ".join(tests)
    if hv:
        q += f" having {label}{hv[0]} {hv[1]} {lit(hv[2])}"
    if order:
        q += " order by " + ", ".join(
            f"{labels[i]} {'desc' if d else 'asc'} nulls {'first' if nf else 'last'}"
            for i, d, nf in order
        )
        q += f" limit {limit}"
    kept = [
        r
        for r in table
        if (where is None or cond_eval(where, r, table) is True)
        and (member is None or (r[member[0]] in member[1]) != member[2])
    ]
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in kept:
        groups[tuple(r[g] for g in group)].append(r)
    if not group and not kept:
        groups[()] = []
    # beside a total, no kept row is one padded row (`padded_survives_beside_total`)
    padded = not groups and any(reads_total(o) for o in outputs)
    if padded:
        groups[(None,) * len(group)] = []
    ranks = {
        i: rank_values(t, group, groups)
        for i, t in enumerate(targets)
        if t[0] == "rank"
    }
    out = []
    for key, members in groups.items():
        values = []
        for i, t in enumerate(targets):
            if t[0] == "rank":
                values.append(None if padded else ranks[i][key])
                continue
            pool = members
            if t[3] is not None:
                pool = [
                    r for r in kept if all(r[b] == key[group.index(b)] for b in t[3])
                ]
            values.append(agg_value(t[1], t[2], pool, keys))
        if hv is None or compare(hv[1], values[hv[0]], hv[2]) is True:
            out.append(key + tuple(values))
    out_names = group + [f"{label}{i}" for i in range(len(targets))]
    return q, out_names, ordered(out, order, limit) if order else out


def member_shape(rng, seed, body, keys, names, rows):
    """A base select keeping the rows whose key is in a rowset column."""
    made = member_select(rng, keys, names, rows)
    return made and (f"with r as {body};\n{made[0]};", made[1])


def member_select(rng, keys, names, rows, prefix: str = "r"):
    strs = [n for n in names if kind(n, rows, names) == "str" or n in keys]
    strs = [n for n in strs if n not in ("tall", "big")]
    if not strs:
        return None
    column = rng.choice(strs)
    base = column if column in MEMBER_KEYS else rng.choice(MEMBER_KEYS)
    values = {r[names.index(column)] for r in rows}
    negate = rng.random() < 0.3
    group = rng.choice([["city"], ["species"], ["city", "species"], [base]])
    group = list(dict.fromkeys(group))
    agg = rng.choice(["count", "sum", "max"])
    arg = {"count": "tree_id", "sum": "height", "max": "height"}[agg]
    q = (
        f"select {', '.join(group)}, {agg}({arg}) as o0 "
        f"where {base} {'not in' if negate else 'in'} {rcol(column, prefix)}"
    )
    kept = [r for r in ROWS3 if (r[base] in values) != negate]
    groups: dict[tuple, list] = defaultdict(list)
    for r in kept:
        groups[tuple(r[g] for g in group)].append(r[arg])
    out = [key + (aggregate(agg, v),) for key, v in groups.items()]
    return q, out


def shape7(seed: int) -> tuple[str, list[tuple]]:
    rng = random.Random(seed * 7 + 1)
    body, keys, names, rows = inner(seed)
    if rng.random() < 0.3:
        made = member_shape(rng, seed, body, keys, names, rows)
        if made:
            return made
    return read_shape(rng, body, keys, names, rows)


SEEDS = 400
MODELS = ("base", "summary")
# a rowset aggregate column anchored its row: values repeated (each on main);
# 0.3.560: a HAVING's set read every row, the HAVING restated a `by *` WHERE,
# a value beside a bare aggregate claimed its `by`'s grain, a body merge
# claimed a grain short of a supplied key (each on main); 0.3.561: a rollup
# over a one-row parent read a column it lacked, a folded aggregate showed a
# column its child hid, `max(x) - max(x) by k` claimed `k` determined it, a
# FINAL gate read off its own group, a hoist dropped an ORDER BY's side, a
# filter under the body's WHERE lost its alias (each on main); 0.3.562: a
# window over a select-grain aggregate claimed its partition's grain, a dedup
# folded into a group over a product of aggregates (each on main)
FOUND_SEEDS: list[int] = [
    *(2995, 822, 1258, 1262, 1294, 1542, 1654, 1810, 2573),
    *(3013, 3506, 4546, 5910, 10738, 11907),
    *(4394, 8574, 9747, 13499, 13593, 16129, 17959, 19359, 19402),
    *(28839, 31807, 32567, 37020, 43144, 44603),
    *(73053, 86962),
    # two merged copies of a CTE joined its base twice (on main)
    1210,
    # an avg over an avg column: the oracle's avg is exact until compared
    29554,
    # #1366: a reader's WHERE beside a body's padded total filters its row
    *(563, 921, 1477),
    # beside an empty population (#1374)
    1024,
    1100,
    1120,
    1604,
    1797,
    965,
]
OPEN: dict[tuple[int, str], str | None] = {}


def cases():
    for seed in dict.fromkeys((*range(SEEDS), *FOUND_SEEDS, *(s for s, _ in OPEN))):
        for model in ("base", "summary"):
            marks = [pytest.mark.xfail(strict=True)] if (seed, model) in OPEN else []
            yield pytest.param(seed, model, marks=marks)


@cache
def fresh(model: str) -> tuple[Executor, Environment]:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    return exec, deepcopy(exec.environment)


@pytest.mark.parametrize("seed, model", list(cases()))
def test_rowset_select_matches_raw_row_oracle(seed: int, model: str):
    """Each case plans on a copy of the parsed model, as the sweep does."""
    query, expected = shape7(seed)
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
