"""`formal/Trilogy/Population.lean` (`Arg.pop`, `grouped`): a twelfth family of
random selects against a raw-row oracle, each aggregate over the records its
argument lives on. Orders and visits share a customer dimension and orders name
a product. A select takes aggregates of a customer's, product's, order's or
visit's value, named by the model or written inline, beside aggregates of
another grain or the other fact.

The stream joins every customer to its orders and visits, and every product to
its orders, any part missing. The WHERE keeps the rows it is true of, a test of
a missing part being unknown, and an aggregate reads the distinct records of its
argument among a group's rows. A row on which no output is defined is not a row
of the select (`docs/extent_ownership.md`).
A CASE with an ELSE stands beside no product key: it would be pinned to one
(`docs/grain_pin.md`), and what it is on a row naming no product is open.

Half the seeds bind the facts' keys `~`: customers lack orders, visits, both or
neither. The rest read `full_*`, the same model bound complete, whose facts
name every customer and product."""

import random
import re
from collections.abc import Callable, Iterable
from copy import deepcopy
from functools import cache
from typing import Any, NamedTuple

import pytest

from tests.discovery.test_oracle_sweep_laws import (
    aggregate,
    compare,
    grouped,
    lit,
    same_rows,
)
from trilogy import Dialects, Environment
from trilogy.executor import Executor

Row = dict[str, Any]
Table = list[tuple]
Target = tuple[str, str]

CUSTOMERS: Table = [
    (1, 10, "a", "n"),
    (2, 70, "a", "n"),
    (3, 20, "b", "n"),
    (4, 20, "a", "s"),
    (5, 40, "b", "s"),
    (6, 90, "b", "s"),
    (7, 60, "c", "w"),
]
PRODUCTS: Table = [(1, 2), (2, 4), (3, 4), (4, 9)]
# customers 1 and 4 hold both facts, 2 and 5 orders, 3 and 6 visits, 7 neither;
# no order names product 4
ORDERS: Table = [
    (1, 1, 1, 5),
    (2, 1, 2, 9),
    (3, 1, 2, 3),
    (4, 2, 2, 7),
    (5, 4, 1, 5),
    (6, 5, 3, 2),
    (7, 5, 1, 8),
]
VISITS: Table = [(1, 1, 10), (2, 1, 20), (3, 3, 30), (4, 4, 5), (5, 4, 5), (6, 6, 8)]
FULL_ORDERS = ORDERS + [(8, 3, 4, 6), (9, 6, 2, 4), (10, 7, 4, 1)]
FULL_VISITS = VISITS + [(7, 2, 12), (8, 5, 30), (9, 7, 6)]


NAMES = re.compile(
    r"\b(cid|pid|oid|vid|score|tier|region|price|amt|dur"
    r"|customers|products|orders|visits)(_\w+)?\b"
)


def full(text: str) -> str:
    return NAMES.sub(r"full_\g<0>", text)


def rows_sql(columns: str, table: Table) -> str:
    return f"select * from (values {', '.join(map(repr, table))}) t({columns})"


def model(orders: Table, visits: Table, mark: str) -> str:
    return f"""
key cid int;
key pid int;
key oid int;
key vid int;
property cid.score int;
property cid.tier string;
property cid.region string;
property pid.price int;
property oid.amt int;
property vid.dur int;

datasource customers (cid: cid, score: score, tier: tier, region: region)
grain (cid)
query '''{rows_sql("cid, score, tier, region", CUSTOMERS)}''';

datasource products (pid: pid, price: price)
grain (pid)
query '''{rows_sql("pid, price", PRODUCTS)}''';

datasource orders (oid: oid, cid: {mark}cid, pid: {mark}pid, amt: amt)
grain (oid)
query '''{rows_sql("oid, cid, pid, amt", orders)}''';

datasource visits (vid: vid, cid: {mark}cid, dur: dur)
grain (vid)
query '''{rows_sql("vid, cid, dur", visits)}''';
"""


class Value(NamedTuple):
    text: str
    entities: frozenset[str]
    read: Callable[[Row], Any]


ENTITY = {
    "cid": "cid",
    "score": "cid",
    "tier": "cid",
    "region": "cid",
    "pid": "pid",
    "price": "pid",
    "oid": "oid",
    "amt": "oid",
    "vid": "vid",
    "dur": "vid",
}
COLUMNS = {
    c: Value(c, frozenset([e]), lambda r, c=c: r[c])  # type: ignore[misc]
    for c, e in ENTITY.items()
}
CUSTOMER = frozenset(["cid"])
PRODUCT = frozenset(["pid"])
NAMED = {
    "score_is": Value("score", CUSTOMER, lambda r: r["score"]),
    "score_twice": Value("score * 2", CUSTOMER, lambda r: r["score"] * 2),
    "score_high": Value(
        "filter score where score > 15",
        CUSTOMER,
        lambda r: r["score"] if r["score"] > 15 else None,
    ),
    "score_in_a": Value(
        "case when tier = 'a' then score end",
        CUSTOMER,
        lambda r: r["score"] if r["tier"] == "a" else None,
    ),
    "score_or_zero": Value(
        "case when tier = 'a' then score else 0 end",
        CUSTOMER,
        lambda r: r["score"] if r["tier"] == "a" else 0,
    ),
    "price_twice": Value("price * 2", PRODUCT, lambda r: r["price"] * 2),
    "price_high": Value(
        "filter price where price > 3",
        PRODUCT,
        lambda r: r["price"] if r["price"] > 3 else None,
    ),
    "amt_twice": Value("amt * 2", frozenset(["oid"]), lambda r: r["amt"] * 2),
    "dur_more": Value("dur + 1", frozenset(["vid"]), lambda r: r["dur"] + 1),
    "score_price": Value(
        "score + price", CUSTOMER | PRODUCT, lambda r: r["score"] + r["price"]
    ),
}
VALUES = COLUMNS | NAMED
PARTIAL = model(ORDERS, VISITS, "~") + "".join(
    f"auto {name} <- {v.text};\n" for name, v in NAMED.items()
)
COMPLETE = full(
    model(FULL_ORDERS, FULL_VISITS, "")
    + "".join(f"auto {name} <- {v.text};\n" for name, v in NAMED.items())
)
MODEL = PARTIAL + COMPLETE
MODELS = ("base",)
TABLES = ("customers", "products", "orders", "visits")
SCANNED = (*TABLES, *map(full, TABLES))

AGGS = ["sum", "sum", "count", "avg", "max", "min"]
BESIDE = [
    ("count", "oid"),
    ("sum", "amt"),
    ("count", "vid"),
    ("sum", "dur"),
    ("count", "cid"),
    ("max", "price"),
]
KEYSETS = [[], [], ["tier"], ["region"], ["cid"], ["pid"], ["tier", "region"]]
WHERES = [
    ("cid", "<", 6),
    ("score", ">", 15),
    ("tier", "=", "a"),
    ("region", "=", "n"),
    ("amt", ">", 4),
    ("price", ">", 2),
    ("dur", ">", 7),
]


def stream(orders: Table, visits: Table) -> list[Row]:
    price = dict(PRODUCTS)
    missing = dict.fromkeys(ENTITY)
    rows = []
    for cid, score, tier, region in CUSTOMERS:
        customer = {"cid": cid, "score": score, "tier": tier, "region": region}
        bought = [
            {"oid": oid, "pid": pid, "price": price[pid], "amt": amt}
            for oid, by, pid, amt in orders
            if by == cid
        ]
        seen = [{"vid": vid, "dur": dur} for vid, by, dur in visits if by == cid]
        rows += [
            {**missing, **customer, **o, **v}
            for o in bought or [{}]
            for v in seen or [{}]
        ]
    ordered = {pid for _, _, pid, _ in orders}
    unordered = [p for p in PRODUCTS if p[0] not in ordered]
    return rows + [{**missing, "pid": pid, "price": p} for pid, p in unordered]


STREAMS = (stream(ORDERS, VISITS), stream(FULL_ORDERS, FULL_VISITS))


def present(row: Row, entities: Iterable[str]) -> bool:
    return all(row[e] is not None for e in entities)


def over(agg: str, value: Value, group: list[Row]):
    records = {
        tuple(r[e] for e in sorted(value.entities)): value.read(r)
        for r in group
        if present(r, value.entities)
    }
    return aggregate(agg, list(records.values()))


def passing(rows: list[Row], where) -> list[Row]:
    if where is None:
        return rows
    column, op, bound = where
    return [r for r in rows if compare(op, r[column], bound) is True]


def outputs(keys: list[str], targets: list[Target]) -> list[frozenset[str]]:
    return [VALUES[c].entities for c in (*keys, *(name for _, name in targets))]


def oracle(keys: list[str], targets: list[Target], kept: list[Row]) -> list[tuple]:
    return [
        key + tuple(over(agg, VALUES[name], group) for agg, name in targets)
        for key, group in grouped(kept, keys).items()
    ]


def shape12(seed: int) -> tuple[str, list[tuple]]:
    rng = random.Random(seed * 31 + 11)
    keys = rng.choice(KEYSETS)
    names = [n for n in NAMED if n != "score_or_zero" or "pid" not in keys]
    targets = [(rng.choice(AGGS), rng.choice(names))]
    targets += rng.sample(BESIDE, rng.choice([0, 1, 1, 2]))
    where = rng.choice([None, *WHERES])
    inline = rng.random() < 0.3
    defined = outputs(keys, targets)
    rows = [r for r in STREAMS[seed % 2] if any(present(r, o) for o in defined)]
    if keys and len(passing(rows, where)) < len(passing(STREAMS[seed % 2], where)):
        # it keeps rows no output is defined on: whether they are a group is open
        where = None
    columns = [
        *keys,
        *(
            f"{agg}({VALUES[name].text if inline else name}) as v{i}"
            for i, (agg, name) in enumerate(targets)
        ),
    ]
    gate = f" where {where[0]} {where[1]} {lit(where[2])}" if where else ""
    query = f"select {', '.join(columns)}{gate};"
    return full(query) if seed % 2 else query, oracle(
        keys, targets, passing(rows, where)
    )


SEEDS = 300
# a value named by the model counts once per joined row, not once per record
REPEATED = [
    21, 35, 49, 62, 74, 75, 83, 87, 88, 90, 91, 96, 111, 112, 119, 137, 140, 142,
    144, 177, 181, 186, 271, 272, 282, 286, 287, 299,
]  # fmt: skip
# rows whose customer the other fact lacks are lost
LOST = [2, 12, 30, 32, 38, 64, 84, 124, 148, 188, 198, 202, 218, 228, 278, 292]
OPEN = dict.fromkeys(REPEATED, "repeated") | dict.fromkeys(LOST, "lost")


def cases():
    for seed in range(SEEDS):
        reason = OPEN.get(seed)
        marks = [pytest.mark.xfail(strict=True, reason=reason)] if reason else []
        yield pytest.param(seed, marks=marks)


@cache
def fresh() -> tuple[Executor, Environment]:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(MODEL)
    return exec, deepcopy(exec.environment)


@pytest.mark.parametrize("seed", cases())
def test_streams_match_raw_row_oracle(seed: int):
    query, expected = shape12(seed)
    exec, pristine = fresh()
    exec.environment = deepcopy(pristine)
    sql = exec.generate_sql(query)[-1]
    rows = [tuple(r) for r in exec.execute_raw_sql(sql).fetchall()]
    assert same_rows(rows, expected), f"{query}\n{sql}"


def test_each_fact_misses_customers_the_other_holds():
    customers = {row[0] for row in CUSTOMERS}
    bought = {row[1] for row in ORDERS}
    seen = {row[1] for row in VISITS}
    assert bought & seen and bought - seen and seen - bought
    assert customers - bought - seen
    assert {row[0] for row in PRODUCTS} - {row[2] for row in ORDERS}


@pytest.mark.parametrize(
    "keys, targets, where, expected",
    [
        (
            [],
            [("max", "score_twice"), ("count", "vid")],
            ("price", ">", 2),
            [(140, 2)],
        ),
        (
            ["region"],
            [("sum", "score_is"), ("count", "oid")],
            None,
            [("n", 100, 4), ("s", 150, 3), ("w", 60, 0)],
        ),
        (
            ["tier"],
            [("sum", "score_is"), ("count", "oid")],
            ("dur", ">", 25),
            [("b", 20, 0)],
        ),
    ],
)
def test_the_oracle_reads_rows_written_by_hand(keys, targets, where, expected):
    assert same_rows(oracle(keys, targets, passing(STREAMS[0][:-1], where)), expected)
