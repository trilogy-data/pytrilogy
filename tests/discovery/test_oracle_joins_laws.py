"""`formal/Trilogy/Rowsets.lean` (`joined_rowsets_read_each_row_once`): a
ninth family of random selects against the raw-row oracle, two rowsets read
together. `r` is the select of one of the four earlier families (as in the
`rowsets` family) and `t` a grouped select of the base model sharing one of
`r`'s columns; an outer select reads both under a query-scoped join on that
column (`union join r.k = t.k`, or `subset join`/`equal join` where the data
makes the declaration true), projecting, grouping, aggregating and ranking
either side's columns, filtered by a WHERE, a WHERE aggregate or a HAVING.

Semantics: a truthful relation joins the two rowsets' rows as a full join on
the key, a NULL pairing with a NULL (NULL is not a value, so no declaration
is about it, and both-nullable keys bind null-safely); the key is one value
on a joined row, so `r.k` and `t.k` read the same, but for `r.k is [not]
null`, which tests whether the row has a row of `r` (the documented
intersection idiom, `where r.k is not null and t.k is not null`). A select of columns is the
distinct tuples of the joined rows. An aggregate of a side's column reads each
of that side's rows once, however many rows of the other side it joined: a
row of `r` beside two rows of `t` is summed once. A WHERE keeps joined rows
before grouping and a WHERE aggregate reads every joined row."""

import random
from collections import defaultdict
from copy import deepcopy
from functools import cache

import pytest

from tests.discovery.test_oracle_expressions_laws import ROWS3, ordered
from tests.discovery.test_oracle_nested_laws import named
from tests.discovery.test_oracle_rowsets_laws import (
    MODEL_KEYS,
    NUM_AGGS,
    agg_value,
    atom,
    inner,
    kind,
    rank_values,
    target_text,
)
from tests.discovery.test_oracle_spellings_laws import OPS, compare
from tests.discovery.test_oracle_sweep_laws import (
    REJECTED,
    THRESHOLDS,
    both,
    is_total,
    lit,
    same_rows,
)
from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects, Environment
from trilogy.executor import Executor

# base columns `t` can group by, and so join `r` on
JOIN_COLUMNS = ["city", "species", "tag", "tree_form", "tree_id"]
SIDE_AGGS = [("count", "tree_id"), ("sum", "height"), ("max", "height")]
SIDE_WHERE = [
    ("city = 'A'", lambda r: r["city"] == "A"),
    ("city = 'B'", lambda r: r["city"] == "B"),
    ("species != 'Acer'", lambda r: r["species"] != "Acer"),
    ("tag = 'x'", lambda r: r["tag"] == "x"),
    ("height > 2", lambda r: r["height"] is not None and r["height"] > 2),
]


def side_select(rng: random.Random, column: str, label: str = "w"):
    """`t`: a grouped select of the base model with `column` among its keys."""
    keys = [column]
    if rng.random() < 0.4:
        keys = list(dict.fromkeys(keys + [rng.choice(JOIN_COLUMNS)]))
    aggs = rng.sample(SIDE_AGGS, rng.choice([1, 1, 2]))
    where = rng.choice(SIDE_WHERE) if rng.random() < 0.5 else None
    names = keys + [f"{label}{i}" for i in range(len(aggs))]
    text = "select " + ", ".join(
        keys + [f"{a}({arg}) as {label}{i}" for i, (a, arg) in enumerate(aggs)]
    )
    if where:
        text += f" where {where[0]}"
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for row in ROWS3:
        if where is None or where[1](row):
            groups[tuple(row[k] for k in keys)].append(row)
    rows = [
        key + tuple(agg_value(a, arg, members, []) for a, arg in aggs)
        for key, members in groups.items()
    ]
    return text, keys, names, rows


def relation(rng: random.Random, column: str, r_rows, t_rows, r_names, t_names):
    """A declaration the rows make true: `union` always, `subset a = b` where
    a's values are among b's, `equal` where they are the same. Whether a NULL
    key is a member is two readings: the join matrix reads it as one, so a
    NULL group one side alone holds breaks the declaration and drops
    (`tests/join_matrix`); this family's oracle reads it as no value. Where
    the readings split the declaration falls back to `union`."""
    r_all = {row[r_names.index(column)] for row in r_rows}
    t_all = {row[t_names.index(column)] for row in t_rows}
    r_values, t_values = r_all - {None}, t_all - {None}
    left, right = f"r.{column}", f"t.{column}"
    union = f"union join {left} = {right}"
    options = [union]
    if t_values <= r_values:
        options.append(f"subset join {right} = {left}")
    if r_values <= t_values:
        options.append(f"subset join {left} = {right}")
    if r_values == t_values:
        options.append(f"equal join {left} = {right}")
    chosen = rng.choice(options)
    if chosen.startswith("subset join r."):
        agree = None not in r_all - t_all
    elif chosen.startswith("subset join t."):
        agree = None not in t_all - r_all
    else:
        agree = chosen == union or (None in r_all) == (None in t_all)
    return chosen if agree else union


def joined_rows(column, r_names, r_rows, t_names, t_rows) -> list[dict]:
    """The full join on `column`, NULL pairing NULL; `_r`/`_t` name the side's
    row (None on padding) and the key is coalesced onto both columns."""
    out = []
    matched: set[int] = set()
    ri, ti = r_names.index(column), t_names.index(column)
    for i, rr in enumerate(r_rows):
        partners = [j for j, tr in enumerate(t_rows) if tr[ti] == rr[ri]]
        matched.update(partners)
        for j in partners or [None]:
            row = side_row(i, rr, r_names, j, t_rows, t_names)
            row[f"t.{column}"] = row[f"r.{column}"]
            out.append(row)
    for j in range(len(t_rows)):
        if j not in matched:
            row = side_row(None, None, r_names, j, t_rows, t_names)
            row[f"r.{column}"] = row[f"t.{column}"]
            out.append(row)
    return out


def side_row(i, rr, r_names, j, t_rows, t_names) -> dict:
    """`#` keeps a side's own value of a column: a presence test of the key
    (`r.k is null`) reads it, where every other read sees the coalesced key."""
    row: dict = {"_r": i, "_t": j}
    for n_i, n in enumerate(r_names):
        row[f"r.{n}"] = row[f"#r.{n}"] = None if rr is None else rr[n_i]
    for n_i, n in enumerate(t_names):
        row[f"t.{n}"] = row[f"#t.{n}"] = None if j is None else t_rows[j][n_i]
    return row


def side_rows(column: str, rows: list[dict]) -> list[dict]:
    """The rows of `column`'s side among joined `rows`, each once."""
    side = "_" + column.split(".")[0]
    seen: dict = {}
    for row in rows:
        if row[side] is not None:
            seen.setdefault(row[side], row)
    return list(seen.values())


def join_agg(agg: str, column: str, rows: list[dict], keys: set[str]):
    return agg_value(agg, column, side_rows(column, rows), list(keys))


def jtarget(rng, columns, kinds, counted, group):
    nums = [c for c in columns if kinds[c] == "num"]
    roll = rng.random()
    if roll < 0.15 and group:
        return ("rank", rng.choice(nums or columns), rng.random() < 0.5)
    if (roll < 0.4 or not nums) and counted:
        return ("agg", "count", rng.choice(counted), None)
    if not nums:
        return None
    by = None
    if rng.random() < 0.3:
        by = rng.choice([[], *[[g] for g in group]])
    return ("agg", rng.choice(NUM_AGGS), rng.choice(nums), by)


def jcond(rng, columns, kinds, rows, depth):
    roll = rng.random()
    if depth > 0 and roll < 0.3:
        return (
            rng.choice(["and", "or"]),
            jcond(rng, columns, kinds, rows, depth - 1),
            jcond(rng, columns, kinds, rows, depth - 1),
        )
    if depth > 0 and roll < 0.38:
        return ("not", jcond(rng, columns, kinds, rows, depth - 1))
    nums = [c for c in columns if kinds[c] == "num"]
    if nums and roll > 0.8:
        by = rng.choice([[], *[[c] for c in columns if kinds[c] == "str"]])
        return (
            "gate",
            rng.choice(NUM_AGGS[:3]),
            rng.choice(nums),
            by,
            rng.choice(OPS),
            rng.choice(THRESHOLDS),
        )
    return atom(rng, columns, kinds, [tuple(r[c] for c in columns) for r in rows])


def jcond_text(c, top: bool = False) -> str:
    k = c[0]
    if k == "null":
        return f"{c[1]} is {'' if c[2] else 'not '}null"
    if k == "cmp":
        return f"{c[1]} {c[2]} {lit(c[3])}"
    if k == "bool":
        return f"{c[1]} = {'true' if c[2] else 'false'}"
    if k == "eq":
        return f"{c[1]} = {lit(c[2])}"
    if k == "gate":
        return f"{c[1]}({c[2]}) by {', '.join(c[3]) or '*'} {c[4]} {lit(c[5])}"
    if k == "not":
        return f"not ({jcond_text(c[1])})"
    text = f"{jcond_text(c[1])} {k} {jcond_text(c[2])}"
    return text if top else f"({text})"


def jcond_eval(c, row: dict, rows: list[dict], keys: set[str]):
    k = c[0]
    if k == "null":
        return (row["#" + c[1]] is None) == c[2]
    if k == "cmp":
        return compare(c[2], row[c[1]], c[3])
    if k in ("bool", "eq"):
        return None if row[c[1]] is None else row[c[1]] == c[2]
    if k == "gate":
        group = [r for r in rows if all(r[b] == row[b] for b in c[3])]
        return compare(c[4], join_agg(c[1], c[2], group, keys), c[5])
    if k == "not":
        return jcond_eval(c[1], row, rows, keys) is not True
    return both(k, jcond_eval(c[1], row, rows, keys), jcond_eval(c[2], row, rows, keys))


def joined_select(rng, column, r_keys, r_names, r_rows, t_keys, t_names, t_rows):
    """The outer select over `r` and `t` joined on `column`: its text (without
    the join) and its rows."""
    table = joined_rows(column, r_names, r_rows, t_names, t_rows)
    columns = [f"r.{n}" for n in r_names] + [f"t.{n}" for n in t_names]
    kinds = {f"r.{n}": kind(n, r_rows, r_names) for n in r_names}
    kinds |= {f"t.{n}": kind(n, t_rows, t_names) for n in t_names}
    keys = {f"r.{k}" for k in r_keys} | {f"t.{k}" for k in t_keys}
    keys |= {f"r.{column}", f"t.{column}"}
    counted = [
        c
        for c in sorted(keys)
        if c.split(".")[1] in MODEL_KEYS and c.split(".")[1] != column
    ]
    group = rng.sample(columns, min(len(columns), rng.choice([0, 1, 1, 2])))
    targets = [
        t
        for t in (
            jtarget(rng, columns, kinds, counted, group)
            for _ in range(rng.choice([0, 1, 1, 2]))
        )
        if t is not None and (t[0] != "rank" or group)
    ]
    if not group and not targets:
        group = [f"r.{column}"]
    where = (
        jcond(rng, columns, kinds, table, rng.choice([0, 1]))
        if rng.random() < 0.5
        else None
    )
    # a side only a total or the WHERE reads is not decided to add rows
    for side in ("r.", "t."):
        if not any(g.startswith(side) and g[2:] != column for g in group):
            group.append(
                rng.choice(
                    [c for c in columns if c.startswith(side) and c[2:] != column]
                )
            )
    outputs = group + [
        f"{target_text(t, group, prefix='')} as p{i}" for i, t in enumerate(targets)
    ]
    labels = group + [f"p{i}" for i in range(len(targets))]
    numeric = [
        i
        for i, t in enumerate(targets)
        if t[0] == "rank" or t[1] in ("count", "sum", "max", "min")
    ]
    hv = None
    if numeric and rng.random() < 0.25:
        hv = (rng.choice(numeric), rng.choice(OPS), rng.choice(THRESHOLDS))
    order = limit = None
    if rng.random() < 0.3:
        cols = list(range(len(labels)))
        rng.shuffle(cols)
        order = [(i, rng.random() < 0.5, rng.random() < 0.5) for i in cols]
        limit = rng.choice([1, 2, 3])
    tail = ""
    if where:
        tail += " where " + jcond_text(where, top=True)
    if hv:
        tail += f" having p{hv[0]} {hv[1]} {lit(hv[2])}"
    if order:
        tail += " order by " + ", ".join(
            f"{labels[i]} {'desc' if d else 'asc'} nulls {'first' if nf else 'last'}"
            for i, d, nf in order
        )
        tail += f" limit {limit}"
    kept = [
        r for r in table if where is None or jcond_eval(where, r, table, keys) is True
    ]
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in kept:
        groups[tuple(r[g] for g in group)].append(r)
    if not group and not kept:
        groups[()] = []
    # beside a total, no kept row is one padded row (`padded_survives_beside_total`)
    padded = not groups and hv is None and any(is_total(o) for o in outputs)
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
            values.append(join_agg(t[1], t[2], pool, keys))
        if hv is None or compare(hv[1], values[hv[0]], hv[2]) is True:
            out.append(key + tuple(values))
    return (
        "select " + ", ".join(outputs),
        tail,
        ordered(out, order, limit) if order else out,
    )


def shape9(seed: int) -> tuple[str, list[tuple]]:
    rng = random.Random(seed * 13 + 5)
    body, r_keys, r_names, r_rows = inner(seed)
    shared = [
        n for n in r_names if n in JOIN_COLUMNS and kind(n, r_rows, r_names) == "str"
    ]
    if not shared or len(r_names) < 2 or rng.random() < 0.3:
        body, r_keys, r_names, r_rows = side_select(rng, rng.choice(JOIN_COLUMNS), "v")
        shared = r_keys[:1]
    column = rng.choice(shared)
    t_body, t_keys, t_names, t_rows = side_select(rng, column)
    head = named(rng, "r", body) + "\n" + named(rng, "t", t_body)
    join = relation(rng, column, r_rows, t_rows, r_names, t_names)
    text, tail, out = joined_select(
        rng, column, r_keys, r_names, r_rows, t_keys, t_names, t_rows
    )
    return f"{head}\n{text} {join}{tail};", out


SEEDS = 400
MODELS = ("base", "summary")
FOUND_SEEDS: list[int] = [
    463,
    1388,
    1672,
    2316,
    2334,
    2493,
    2617,
    10551,
    10726,
    10905,
    11536,
    # 0.3.569
    80,
    245,
    295,
    801,
    920,
    935,
    1527,
    2799,
    3472,
    3985,
    6458,
    6667,
    7404,
    8085,
    9981,
    40,
    618,
    779,
    1004,
    1088,
    3441,
    3684,
    3781,
    8164,
    16950,
    40202,
    40938,
    # right on main, broken by an earlier draft of 0.3.570's placements
    981,
    4920,
    8564,
    13435,
    23687,
    30548,
    46077,
    32450,
    54051,
    # 0.3.571
    7448,
    7716,
    8247,
    60204,
    60615,
    61305,
    61441,
    62488,
    63135,
    63652,
    64812,
    67358,
    69864,
    71304,
    78422,
    # right on main, broken by an earlier draft of 0.3.571's read-through
    11014,
    23072,
    24888,
    27477,
    28767,
    # 0.3.572
    1294,
    2599,
    3077,
    4207,
    6453,
    7056,
    7946,
    8066,
    8669,
    9345,
    40487,
    60681,
    61501,
    63484,
    63589,
    68147,
    71373,
    78180,
    78434,
    80231,
    81505,
    81677,
    82156,
    83532,
    88471,
    88992,
    89410,
    91763,
    92376,
    92859,
    94635,
    94851,
    98012,
    99418,
    # right on main, broken by an earlier draft of 0.3.572
    22786,
    24191,
    31656,
    32696,
    37699,
    40391,
    55101,
    70543,
    71088,
    81386,
    # 0.3.573
    1891,
    2332,
    5585,
    8441,
    8572,
    8887,
    13778,
    14123,
    15181,
    16097,
    20096,
    21818,
    23588,
    25364,
    28310,
    28738,
    29737,
    30476,
    33141,
    33579,
    35038,
    37543,
    38518,
    43822,
    45747,
    46800,
    48282,
    51427,
    54159,
    56455,
    57023,
    57717,
    59343,
    59977,
    60885,
    61172,
    63202,
    65556,
    66302,
    68121,
    73467,
    74038,
    78705,
    83385,
    85933,
    91851,
    93431,
    94093,
    99850,
    101844,
    103726,
    103946,
    104088,
    104421,
    106896,
    117421,
    # right on main, broken by an earlier draft of 0.3.573
    9448,
    14888,
    18028,
    19118,
    22669,
    31987,
    40337,
    45961,
    53493,
    61110,
    63216,
    76784,
    78572,
    80372,
    84647,
    86728,
    95842,
    105603,
    116572,
    # 0.3.576
    812,
    2553,
    61748,
    81985,
    122158,
    89209,
    125997,
    131414,
    135371,
    138254,
    28020,
    53709,
    89516,
    150849,
    158095,
    # 0.3.576: the WHERE hosted once on the joined rows
    71256,
    120157,
    32529,
    52556,
    98142,
    17783,
    157098,
    30310,
    64433,
    99424,
    18018,
    50292,
    # 0.3.576: the host reads rows through a WHERE aggregate that carries them
    1017,
    4257,
    6604,
    437,
    3180,
    106033,
    167410,
    # 0.3.576: FINAL reads the host's columns off the WHERE-filtered grouping
    101979,
    # 0.3.576: a presence probe stays off joined rows read through padding
    75790,
    # 0.3.576: a superset side's own WHERE leaves the joined rows only where
    # keyed by the join key and rejecting NULL
    11754,
    57676,
    174572,
    177619,
    178242,
    # 0.3.576: a window over the joined rows groups away a rowset key with no
    # key of its own; a WHERE gate stands in for a rowset only grouped by its
    # join keys
    16403,
    76455,
    135559,
    # 0.3.583: a group's padded NULL rows are no lookup onto a rowset's own rows;
    # a HAVING keeps the padded groups' rows
    137479,
    83855,
    # 0.3.585: a summary peel bridges only on its columns; two parents covering
    # each other keep the descendant
    124972,
    160896,
    73345,
    73510,
    229886,
    # 0.3.586: a presence probe is read off its own side, never computed off a
    # grain's coalesced key; a window beside a WHERE read through another
    # rowset ranks the hosted joined rows
    206983,
    182774,
    208609,
    # 0.3.586: the oracle's avg is exact until rows are compared
    31648,
    69527,
    106522,
    108648,
    141842,
    149219,
    187310,
    191023,
    191982,
    211562,
    216440,
    232976,
    # 0.3.587: a group of the joined rows holds what its grain fixes on them;
    # its padded NULL group is a lookup of the stream; a stream deduplicated to
    # its identity keeps a `by *` total
    236662,
    195572,
    210839,
    # 0.3.588: a rowset's ordered window claims no partition FD; a filtered
    # key of a rowset no constant
    31210,
    57199,
    72242,
    20114,
    # 0.3.590: a stand-in beside its rowset's key; a grainless rowset column
    # under a WHERE; a set's existence source past its CTE
    277059,
    250095,
    255598,
    275742,
    # a join more under earlier drafts of 0.3.590
    347,
    251950,
    257759,
    259234,
    259271,
]
# #1366: a rowset padded on its own verdict (`over ()` beside a WHERE) is
# read as covered by the `subset` join's other side, which narrows it INNER
OPEN: dict[tuple[int, str], str | None] = {(1730, "base"): None}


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
def test_joined_rowsets_match_raw_row_oracle(seed: int, model: str):
    """Each case plans on a copy of the parsed model, as the sweep does."""
    query, expected = shape9(seed)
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
