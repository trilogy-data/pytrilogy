"""`formal/Trilogy/Population.lean`: a thirteenth family against the raw-row
oracle, whose seeds vary the model as well as the select. A seed's query is its
model, its data and one select.

A model has one to three facts naming a customer, and may have products named
by one fact or by two, regions named by the customers, or both. Every foreign
key is bound complete, `~` with members missing, or `~` with none missing; a
product key only one fact binds may also be `?`, or `~?`, with orders naming no
product (`docs/partial_bridge_pinning.md`).

The oracle joins the facts a select needs as `test_oracle_streams_laws` does.
A select is drawn again where the documents do not settle its rows
(`settled`)."""

import random
from collections.abc import Callable, Iterator
from itertools import product
from operator import itemgetter
from typing import Any, NamedTuple

import pytest

from tests.discovery.test_oracle_streams_laws import (
    AGGS,
    Row,
    Table,
    Value,
    over,
    passing,
    present,
    rows_sql,
)
from tests.discovery.test_oracle_sweep_laws import grouped, lit, same_rows
from trilogy import Dialects
from trilogy.execution.validation.environment import validate_environment
from trilogy.executor import Executor

GAPS = {"": False, "~": True, "~full": False, "?": False, "~?": True}
MARKS = ("", "~", "~full")
SOLE_MARKS = (*MARKS, "?", "~?")
PLACES = ("none", "one", "several", "snowflake", "both")
# each fact's name, key and measure
FACTS = [("orders", "oid", "amt"), ("visits", "vid", "dur"), ("calls", "kid", "len")]
MEASURE = {"cid": "score", "pid": "price", "rid": "pop"} | {k: m for _, k, m in FACTS}
LABEL = {"cid": "tier", "rid": "zone"}
ENTITY = {c: e for e, c in (*MEASURE.items(), *LABEL.items())} | {e: e for e in MEASURE}
SCANNED = ("customers", "products", "regions", *(name for name, _, _ in FACTS))
MODEL = ""
MODELS = ("base",)


class Shape(NamedTuple):
    place: str
    customer: tuple[str, ...]
    product: tuple[str, ...] = ()
    region: str | None = None


class World(NamedTuple):
    shape: Shape
    customers: Table
    products: Table
    regions: Table
    facts: dict[str, Table]


class Select(NamedTuple):
    keys: list[str]
    targets: list[tuple[str, Value]]
    where: tuple | None


def shapes() -> Iterator[Shape]:
    for place, facts in product(PLACES, (1, 2, 3)):
        if place == "several" and facts == 1:
            continue
        products = {"several": [*product(MARKS, repeat=2)]}.get(
            place,
            [(m,) for m in SOLE_MARKS] if place in ("one", "both") else [()],
        )
        regions = MARKS if place in ("snowflake", "both") else (None,)
        for customer in product(MARKS, repeat=facts):
            for sold, region in product(products, regions):
                alike = customer[len(sold) :]
                if [*alike] != sorted(alike):
                    continue
                yield Shape(place, customer, sold, region)


SHAPES = list(shapes())
# prime, so a short range of seeds still spans every place and mark
STRIDE = 367


def held(members: int, mark: str, fact: int) -> list[int]:
    """The members a key names: with gaps, never the last one nor one that
    differs by fact."""
    out = {members, fact + 2} if GAPS[mark] else set()
    return [m for m in range(1, members + 1) if m not in out]


def covering(rng: random.Random, members: list, length: int) -> list:
    drawn = members + rng.choices(members, k=length - len(members))
    return rng.sample(drawn, length)


def world(shape: Shape, rng: random.Random) -> World:
    regions = [(r, rng.choice([5, 6, 7]), rng.choice("nsw")) for r in range(1, 4)]
    homes: list = [None] * 5
    if shape.region is not None:
        homes = covering(rng, held(3, shape.region, 1), 5)
    customers = [
        (c, rng.choice([10, 20, 40, 70]), rng.choice("abc"), home)
        for c, home in enumerate(homes, 1)
    ]
    facts: dict[str, Table] = {}
    for i, mark in enumerate(shape.customer):
        by = held(5, mark, i)
        sold: list = [None]
        if i < len(shape.product):
            sold = [*held(4, shape.product[i], i)]
            sold += [None] * ("?" in shape.product[i])
        size = max(len(by), len(sold)) + rng.choice([0, 1, 2])
        rows = zip(covering(rng, by, size), covering(rng, sold, size))
        facts[FACTS[i][0]] = [
            (n, c, p, rng.choice([1, 3, 5, 8])) for n, (c, p) in enumerate(rows, 1)
        ]
    products = [(p, rng.choice([2, 4, 9])) for p in range(1, 5)]
    return World(shape, customers, products if shape.product else [], regions, facts)


def datasource(name: str, columns: dict[str, str], rows: Table) -> str:
    bound = ", ".join(f"{c}: {mark}{c}" for c, mark in columns.items())
    sql = rows_sql(", ".join(columns), rows).replace("None", "null")
    return (
        f"datasource {name} ({bound}) grain ({next(iter(columns))}) "
        f"query '''{sql}''';\n"
    )


def binding(mark: str) -> str:
    return mark.replace("full", "")


def model(w: World) -> str:
    shape = w.shape
    region = {} if shape.region is None else {"rid": binding(shape.region)}
    width = 3 + len(region)
    text = datasource(
        "customers",
        {"cid": "", "score": "", "tier": "", **region},
        [row[:width] for row in w.customers],
    )
    entities = ["cid"]
    if w.products:
        entities.append("pid")
        text += datasource("products", {"pid": "", "price": ""}, w.products)
    if region:
        entities.append("rid")
        text += datasource("regions", {"rid": "", "pop": "", "zone": ""}, w.regions)
    for i, (name, key, measure) in enumerate(FACTS[: len(w.facts)]):
        columns = {key: "", measure: "", "cid": binding(shape.customer[i])}
        rows: Table = [(n, amount, c) for n, c, _, amount in w.facts[name]]
        if i < len(shape.product):
            columns["pid"] = binding(shape.product[i])
            rows = [(n, amount, c, p) for n, c, p, amount in w.facts[name]]
        entities.append(key)
        text += datasource(name, columns, rows)
    declared = "".join(
        f"key {e} int;\nproperty {e}.{MEASURE[e]} int;\n" for e in entities
    )
    labels = "".join(
        f"property {e}.{LABEL[e]} string;\n" for e in entities if e in LABEL
    )
    return declared + labels + text


def entities_of(w: World) -> set[str]:
    named = {key for _, key, _ in FACTS[: len(w.facts)]} | {"cid"}
    named |= {"pid"} if w.products else set()
    return named | ({"rid"} if w.shape.region is not None else set())


def read_together(s: Select) -> list[set[str]]:
    """For each aggregate, the entities its argument, keys and WHERE read."""
    around = {ENTITY[k] for k in s.keys}
    around |= {ENTITY[s.where[0]]} if s.where else set()
    return [around | value.entities for _, value in s.targets]


def one_path(read: set[str]) -> bool:
    """With products on two facts, whether the entities read leave no choice of
    the fact relating a product to a customer or a call, nor a row of one fact
    to pair with a row of the other."""
    either = read & {"oid", "vid"}
    if "pid" in read and read != {"pid"}:
        return len(either) == 1 and "kid" not in read
    return len(either) < 2


def settled(w: World, s: Select) -> bool:
    """Whether the documents say which rows the select has: with keys, its
    WHERE keeps no row on which every output is undefined, and `one_path`."""
    if s.keys and not rows_of(w, s)[1]:
        return False
    reads = [*read_together(s), {ENTITY[k] for k in s.keys}]
    return w.shape.place != "several" or all(map(one_path, reads))


def needed(w: World, s: Select) -> list[str]:
    read = set().union(*read_together(s))
    facts = [name for name, key, _ in FACTS if key in read]
    sellers = [name for name, _, _ in FACTS[: len(w.shape.product)]]
    if "pid" in read and read - {"pid"} and not {*facts} & {*sellers}:
        facts += sellers[:1]
    return facts


def stream(w: World, facts: list[str]) -> list[Row]:
    """Customers with their rows of each fact, facts naming a product paired on
    it too, then the products and regions no row names."""
    missing: Row = dict.fromkeys(ENTITY)
    price = dict(w.products)
    region = {r: {"rid": r, "pop": pop, "zone": z} for r, pop, z in w.regions}
    sellers = [name for name, _, _ in FACTS[: len(w.shape.product)] if name in facts]
    out: list[Row] = []
    for cid, score, tier, home in w.customers:
        customer = {"cid": cid, "score": score, "tier": tier, **region.get(home, {})}
        own = {f: [row for row in w.facts[f] if row[1] == cid] for f in facts}
        for pid in {row[2] for f in sellers for row in own[f]} or {None}:
            sides = [
                [
                    {key: row[0], measure: row[3]}
                    for row in own[name]
                    if name not in sellers or row[2] == pid
                ]
                or [{}]
                for name, key, measure in FACTS
                if name in facts
            ]
            bought = {"pid": pid, "price": price.get(pid)}
            for parts in product(*sides):
                row = missing | customer | bought
                for part in parts:
                    row |= part
                out.append(row)
    sold = {row["pid"] for row in out}
    lived = {row["rid"] for row in out}
    out += [missing | {"pid": p, "price": c} for p, c in w.products if p not in sold]
    if w.shape.region is not None:
        out += [missing | r for rid, r in region.items() if rid not in lived]
    return out


def rows_of(w: World, s: Select) -> tuple[list[Row], bool]:
    """The rows the WHERE keeps, and whether an output is defined on each."""
    kept = passing(stream(w, needed(w, s)), s.where)
    outputs = [frozenset([ENTITY[k]]) for k in s.keys]
    outputs += [value.entities for _, value in s.targets]
    defined = [r for r in kept if any(present(r, o) for o in outputs)]
    return defined, len(defined) == len(kept)


def oracle(w: World, s: Select) -> list[tuple]:
    return [
        key + tuple(over(agg, value, group) for agg, value in s.targets)
        for key, group in grouped(rows_of(w, s)[0], s.keys).items()
    ]


def times_two(column: str) -> Callable[[Row], Any]:
    return lambda r: r[column] * 2


def above(column: str, bound: int) -> Callable[[Row], Any]:
    return lambda r: r[column] if r[column] > bound else None


def values(entities: set[str]) -> list[Value]:
    """What a select aggregates: each entity's key and measure, expressions
    over a measure, and one over two dimensions."""
    out = []
    for e in sorted(entities):
        m, of = MEASURE[e], frozenset([e])
        out += [
            Value(m, of, itemgetter(m)),
            Value(f"{m} * 2", of, times_two(m)),
            Value(f"filter {m} where {m} > 4", of, above(m, 4)),
            Value(f"case when {m} > 6 then {m} end", of, above(m, 6)),
        ]
    for e in sorted(entities & {"pid", "rid"}):
        m = MEASURE[e]
        both = Value(f"score + {m}", frozenset(["cid", e]), plus_score(m))
        out.append(both)
    return out


def plus_score(column: str) -> Callable[[Row], Any]:
    return lambda r: r["score"] + r[column]


# the group keys a seed takes by its position, over the entities its model has
KEYS = [
    [],
    ["cid"],
    ["tier"],
    ["pid"],
    ["price"],
    ["rid"],
    ["zone"],
    ["oid"],
    ["amt"],
    ["dur"],
    ["tier", "pid"],
]


def keys_of(entities: set[str], position: int) -> list[str]:
    able = [keys for keys in KEYS if {ENTITY[k] for k in keys} <= entities]
    return able[position % len(able)]


def draw(rng: random.Random, entities: set[str], keys: list[str]) -> Select:
    named = sorted(entities)
    targets = [(rng.choice(AGGS), rng.choice(values(entities)))]
    for e in rng.sample(named, rng.choice([0, 1, 1, 2])):
        beside = [("count", e), ("sum", MEASURE[e]), ("max", MEASURE[e])]
        agg, column = rng.choice(beside)
        targets.append((agg, Value(column, frozenset([e]), itemgetter(column))))
    e = rng.choice(named)
    tests = [(MEASURE[e], ">", 4), (MEASURE[e], ">", 2)]
    tests += [("cid", "<", 5)] if e == "cid" else []
    where = rng.choice(tests) if rng.random() < 0.5 else None
    return Select(keys, targets, where)


def select_text(s: Select, named: bool) -> str:
    columns, declared = [*s.keys], ""
    for i, (agg, value) in enumerate(s.targets):
        text = value.text
        if named and i == 0:
            declared, text = f"auto w <- {value.text};\n", "w"
        columns.append(f"{agg}({text}) as v{i}")
    gate = f" where {s.where[0]} {s.where[1]} {lit(s.where[2])}" if s.where else ""
    return f"{declared}select {', '.join(columns)}{gate};"


def case(seed: int) -> tuple[World, Select, bool]:
    """Seeds 0 to `len(SHAPES)` take each shape once, and each later round
    pairs it with its next group keys."""
    rng = random.Random(seed * 37 + 13)
    index = seed * STRIDE % len(SHAPES)
    w = world(SHAPES[index], rng)
    entities = entities_of(w)
    keys = keys_of(entities, seed // len(SHAPES) + index)
    s = draw(rng, entities, keys)
    while not settled(w, s):
        keys = keys_of(entities, rng.randrange(len(KEYS)))
        s = draw(rng, entities, keys)
    return w, s, rng.random() < 0.7


def shape13(seed: int) -> tuple[str, list[tuple]]:
    w, s, named = case(seed)
    return model(w) + select_text(s, named), oracle(w, s)


SEEDS = 300
# a value the model names counts once per joined row, not once per record
REPEATED = [
    3, 76, 91, 116, 117, 119, 125, 146, 155, 165, 179, 206, 225, 239, 248, 253,
    262, 263, 271, 281, 296, 297,
]  # fmt: skip
# a group or a value of the rows one side has no record on is wrong
UNMATCHED = [32, 135, 168, 191, 195, 223]
OPEN = dict.fromkeys(REPEATED, "repeated") | dict.fromkeys(UNMATCHED, "unmatched")


def cases():
    for seed in range(SEEDS):
        reason = OPEN.get(seed)
        marks = [pytest.mark.xfail(strict=True, reason=reason)] if reason else []
        yield pytest.param(seed, marks=marks)


def executor(text: str) -> Executor:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(text)
    return exec


@pytest.mark.parametrize("seed", cases())
def test_models_match_raw_row_oracle(seed: int):
    query, expected = shape13(seed)
    exec = Dialects.DUCK_DB.default_executor()
    sql = exec.generate_sql(query)[-1]
    rows = [tuple(r) for r in exec.execute_raw_sql(sql).fetchall()]
    assert same_rows(rows, expected), f"{query}\n{sql}"


@pytest.mark.parametrize("place", PLACES)
def test_generated_data_holds_what_its_model_declares(place: str):
    for seed, shape in enumerate([s for s in SHAPES if s.place == place][::40]):
        exec = executor(model(world(shape, random.Random(seed))))
        results = validate_environment(exec.environment, exec=exec, generate_only=True)
        assert results
        assert not [str(r.result) for r in results if r.result], shape


def missing(w: World, name: str, column: int, members: Table) -> set:
    return {m[0] for m in members} - {row[column] for row in w.facts[name]}


@pytest.mark.parametrize("nth", range(3))
def test_a_round_of_seeds_reaches_every_shape_with_its_gaps(nth: int):
    seeds = range(nth * len(SHAPES), (nth + 1) * len(SHAPES))
    worlds = [case(seed)[0] for seed in seeds]
    assert {w.shape for w in worlds} == {*SHAPES}
    for w in worlds:
        sides = [(w.shape.customer, 1, w.customers), (w.shape.product, 2, w.products)]
        for marks, column, members in sides:
            for (name, _, _), mark in zip(FACTS, marks):
                assert bool(missing(w, name, column, members)) == GAPS[mark]
                named = {row[column] for row in w.facts[name]}
                assert (None in named) == ("?" in mark)
                assert named <= {None, *(m[0] for m in members)}
        if w.shape.region is not None:
            homes = {home for *_, home in w.customers}
            assert (len(homes) < len(w.regions)) == GAPS[w.shape.region]


def test_a_round_of_seeds_reads_every_entity_of_every_place():
    reached = {
        (w.shape.place, frozenset(ENTITY[k] for k in s.keys))
        for w, s, _ in map(case, range(len(SHAPES)))
    }
    for place, seconds in {
        "none": set(),
        "one": {"pid"},
        "several": {"pid"},
        "snowflake": {"rid"},
        "both": {"pid", "rid"},
    }.items():
        for entity in {"cid", "oid", "vid"} | seconds:
            assert (place, frozenset([entity])) in reached


SMALL = World(
    Shape("both", ("~", "~"), ("~?",), "~"),
    customers=[(1, 10, "a", 1), (2, 70, "b", 1), (3, 40, "c", 2)],
    products=[(1, 4), (2, 9)],
    regions=[(1, 5, "n"), (2, 6, "s"), (3, 7, "w")],
    facts={"orders": [(1, 1, 1, 5), (2, 1, None, 3)], "visits": [(1, 3, None, 8)]},
)


@pytest.mark.parametrize(
    "keys, targets, where, expected",
    [
        (
            ["pid"],
            [("count", "cid"), ("count", "vid")],
            None,
            [(1, 1, 0), (2, 0, 0), (None, 3, 1)],
        ),
        (
            ["zone"],
            [("count", "oid"), ("sum", "pop")],
            None,
            [("n", 2, 5), ("s", 0, 6), ("w", 0, 7)],
        ),
        (["tier"], [("sum", "pop")], ("dur", ">", 4), [("c", 6)]),
    ],
)
def test_the_oracle_reads_rows_written_by_hand(keys, targets, where, expected):
    read = [
        (agg, Value(c, frozenset([ENTITY[c]]), itemgetter(c))) for agg, c in targets
    ]
    assert same_rows(oracle(SMALL, Select(keys, read, where)), expected)
