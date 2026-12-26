"""A stored `<*>` scalar in a WHERE beside a total, against rows computed here
(`tests/discovery/test_oracle_scalars_laws.py` sweeps random selects of them)."""

from itertools import product

import pytest

from trilogy import Dialects
from trilogy.executor import Executor

XS = [10, 20, 30, None, 50]
FUN = 47
MODEL = f"""
key id int;
property id.x int;
property <*>.fun int;
root datasource scalars (fun: fun) query '''select {FUN} as fun''';
datasource rows (id: id, x: x) grain (id)
query '''select * from (values (1, 10), (2, 20), (3, 30), (4, null), (5, 50))
    as t(id, x)''';
"""
COUNT = 4

SCALAR = {"": True, "fun > 40": True, "fun > 50": False}
TOTAL = {
    "": True,
    "count(x) by * > 3": True,
    "count(x) by * > 50": False,
    "count(x) by * < 3": False,
    "max(x) by * is null": False,
    "fun > count(x) by *": True,
    "fun < count(x) by *": False,
}
ROW = {"": lambda x: True, "x > 10": lambda x: (x or 0) > 10, "x > 99": lambda x: False}
SHOWN = {
    "count(x) by * as n": lambda kept: (_count(kept),),
    "sum(x) by * as n": lambda kept: (_sum(kept),),
    "fun, count(x) by * as n": lambda kept: (FUN, _count(kept)),
    "fun, sum(x) by * as n": lambda kept: (FUN, _sum(kept)),
}


def _count(kept: list[int | None]) -> int:
    return sum(x is not None for x in kept)


def _sum(kept: list[int | None]) -> int | None:
    return sum(x for x in kept if x is not None) if _count(kept) else None


def _expected(scalar: str, total: str, row: str, shown: str) -> list[tuple]:
    gate = SCALAR[scalar] and TOTAL[total]
    kept = [x for x in XS if gate and ROW[row](x)]
    return [(x, *SHOWN[shown](kept)) for x in kept or [None]]


def _key(row: tuple) -> tuple:
    return tuple((v is None, v or 0) for v in row)


def _check(executor: Executor, query: str, expected: list[tuple]) -> str | None:
    try:
        rows = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    except Exception as e:
        return f"{query}\n  raised {str(e)[:200]}"
    if sorted(rows, key=_key) == sorted(expected, key=_key):
        return None
    return f"{query}\n  expected {expected}\n  got {rows}"


@pytest.fixture
def executor() -> Executor:
    built = Dialects.DUCK_DB.default_executor()
    built.parse_text(MODEL)
    return built


@pytest.mark.parametrize("shown", SHOWN)
@pytest.mark.parametrize("reader", ["select", "body", "body filter", "body total"])
def test_gates_beside_a_total(executor: Executor, reader: str, shown: str):
    failures = []
    names = ["x", *(["fun"] if shown.startswith("fun") else []), "n"]
    for i, (scalar, total, row) in enumerate(product(SCALAR, TOTAL, ROW)):
        parts = [p for p in (scalar, total, row) if p]
        if not parts:
            continue
        query = f"where {' and '.join(parts)} select x, {shown};"
        expected = _expected(scalar, total, row, shown)
        if reader != "select":
            name = f"r_{list(SHOWN).index(shown)}_{i}_{reader.replace(' ', '_')}"
            read = ", ".join(f"{name}.{n}" for n in names)
            tail = f"select {read};"
            if reader == "body filter":
                tail = f"where {name}.x is null select {read};"
                expected = [r for r in expected if r[0] is None]
            elif reader == "body total":
                tail = f"select count({name}.x) as c{i}, sum({name}.n) as s{i};"
                values = [r[-1] for r in expected if r[-1] is not None]
                expected = [
                    (_count([r[0] for r in expected]), sum(values) if values else None)
                ]
            query = f"with {name} as {query} {tail}"
        failures.append(_check(executor, query, expected))
    failed = [f for f in failures if f]
    assert not failed, f"{len(failed)} of {len(failures)}:\n" + "\n".join(failed[:12])


TOTAL_FAILS = "count(x) by * > 50"
OTHER = 9
OTHER_MODEL = f"""
property <*>.other int;
root datasource others (other: other) query '''select {OTHER} as other''';
"""
PAIRS = {
    ("fun > 40", "other > 5"): True,
    ("fun > 40", "other > 10"): False,
    ("fun > 50", "other > 5"): False,
    ("fun > 40", "other < fun"): True,
}


@pytest.mark.parametrize("body", [False, True])
@pytest.mark.parametrize("shown", ["", "fun", "other", "fun, other"])
def test_gates_on_scalars_of_two_sources(body: bool, shown: str):
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL + OTHER_MODEL)
    names = ["x", *(s for s in shown.split(", ") if s), "n"]
    values = {"fun": FUN, "other": OTHER}
    failures = []
    for i, (pair, total, row) in enumerate(product(PAIRS, ["", TOTAL_FAILS], ROW)):
        kept = [x for x in XS if PAIRS[pair] and not total and ROW[row](x)]
        expected = [
            (x, *(values[n] for n in names[1:-1]), _count(kept)) for x in kept or [None]
        ]
        where = " and ".join(p for p in (*pair, total, row) if p)
        read = ", ".join(names[:-1])
        query = f"where {where} select {read}, count(x) by * as n;"
        if body:
            tail = ", ".join(f"r{i}.{n}" for n in names)
            query = f"with r{i} as {query} select {tail};"
        failures.append(_check(executor, query, expected))
    failed = [f for f in failures if f]
    assert not failed, f"{len(failed)} of {len(failures)}:\n" + "\n".join(failed[:12])


GATES = {
    "fun > 40": True,
    "fun > 50": False,
    "count(x) by * > 3": True,
    "count(x) by * > 50": False,
}
READS = {"": True, "fun > 40": True, "fun > 50": False}


@pytest.mark.parametrize("shown", SHOWN)
@pytest.mark.parametrize("read", ["", ", fun"])
def test_a_reader_filters_the_scalar_its_body_did(
    executor: Executor, shown: str, read: str
):
    failures = []
    names = ["x", *(["fun"] if shown.startswith("fun") else []), "n"]
    for i, (gate, where) in enumerate(product(GATES, READS)):
        rows = _expected("", "", "", shown)
        if not GATES[gate]:
            rows = [(None, *SHOWN[shown]([]))]
        expected = [(*r, *([FUN] if read else [])) for r in rows if READS[where]]
        columns = ", ".join(f"r{i}.{n}" for n in names)
        failures.append(
            _check(
                executor,
                f"with r{i} as where {gate} select x, {shown}; "
                f"{f'where {where} ' if where else ''}select {columns}{read};",
                expected,
            )
        )
    failed = [f for f in failures if f]
    assert not failed, f"{len(failed)} of {len(failures)}:\n" + "\n".join(failed)


@pytest.mark.parametrize("first", SHOWN)
@pytest.mark.parametrize("second", SHOWN)
def test_two_bodies_filter_one_scalar(executor: Executor, first: str, second: str):
    failures = []
    for i, (left, right) in enumerate(product(GATES, repeat=2)):
        n = SHOWN[first](XS if GATES[left] else [])[-1]
        m = SHOWN[second](XS if GATES[right] else [])[-1]
        failures.append(
            _check(
                executor,
                f"with r{i} as where {left} select x, {first}; "
                f"with s{i} as where {right} select x, {second}; "
                f"select max(r{i}.n) as a{i}, max(s{i}.n) as b{i};",
                [(n, m)],
            )
        )
    failed = [f for f in failures if f]
    assert not failed, f"{len(failed)} of {len(failures)}:\n" + "\n".join(failed)


BODY_WHERES = {"": True, **GATES}
READER_WHERES = {"fun > 40": True, "fun > 50": False}
KEPT = {
    "": lambda x: True,
    " and {r}.x > 10": lambda x: (x or 0) > 10,
    " and {r}.x is null": lambda x: x is None,
}


@pytest.mark.parametrize("shown", SHOWN)
@pytest.mark.parametrize("where", READER_WHERES)
def test_a_reader_beside_its_own_total(executor: Executor, shown: str, where: str):
    """The reader's total reads the reader's WHERE, whatever the body's was."""
    failures = []
    for i, (gate, row) in enumerate(product(BODY_WHERES, KEPT)):
        body = [(x, SHOWN[shown](XS)[-1]) for x in XS]
        if not BODY_WHERES[gate]:
            body = [(None, SHOWN[shown]([])[-1])]
        rows = [r for r in body if READER_WHERES[where] and KEPT[row](r[0])]
        total = sum(n is not None for _, n in rows)
        failures.append(
            _check(
                executor,
                f"with r{i} as {f'where {gate} ' if gate else ''}select x, {shown}; "
                f"where {where}{row.format(r=f'r{i}')} "
                f"select r{i}.x, r{i}.n, count(r{i}.n) by * as c{i};",
                [(*r, total) for r in rows or [(None, None)]],
            )
        )
    failed = [f for f in failures if f]
    assert not failed, f"{len(failed)} of {len(failures)}:\n" + "\n".join(failed)


G = 9
SPLITS = {
    "one source": f"root datasource s (fun: fun, g: g) query '''select {FUN} as fun, {G} as g''';",
    "two sources": f"""root datasource s (fun: fun) query '''select {FUN} as fun''';
root datasource s2 (g: g) query '''select {G} as g''';""",
}
COMPARED = {
    "g > fun": (False, lambda x: True),
    "g < fun": (True, lambda x: True),
    "g + fun > 100": (False, lambda x: True),
    "g > fun and fun > 40": (False, lambda x: True),
    "g > fun and x > 10": (False, lambda x: True),
    "g < fun and x > 10": (True, lambda x: (x or 0) > 10),
    "g > fun or fun > 40": (True, lambda x: True),
}
ROWS = {
    "x": lambda kept: [(x,) for x in kept],
    "x, fun": lambda kept: [(x, FUN) for x in kept],
    "x, g": lambda kept: [(x, G) for x in kept],
    "x, fun, g": lambda kept: [(x, FUN, G) for x in kept],
    "fun": lambda kept: [(FUN,)] if kept else [],
    "x, count(x) by * as n": lambda kept: [(x, _count(kept)) for x in kept or [None]],
    "x, fun, count(x) by * as n": lambda kept: [
        (x, FUN, _count(kept)) for x in kept or [None]
    ],
}


def _split_executor(split: str) -> Executor:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(f"""key id int;
property id.x int;
property <*>.fun int;
property <*>.g int;
{SPLITS[split]}
datasource rows (id: id, x: x) grain (id)
query '''select * from (values (1, 10), (2, 20), (3, 30), (4, null), (5, 50))
    as t(id, x)''';""")
    return executor


def _through_body(query: str, shown: str) -> str:
    names = [part.split(" as ")[-1].strip() for part in shown.split(", ")]
    columns = ", ".join(f"r.{name}" for name in names)
    return f"with r as {query} select {columns};"


@pytest.mark.parametrize("shown", ROWS)
@pytest.mark.parametrize("body", [False, True], ids=["select", "body"])
@pytest.mark.parametrize("split", SPLITS)
def test_a_comparison_of_two_scalars(split: str, body: bool, shown: str):
    failures = []
    for condition, (gate, keeps) in COMPARED.items():
        query = f"where {condition} select {shown};"
        text = _through_body(query, shown) if body else query
        kept = [x for x in XS if gate and keeps(x)]
        rows = _split_executor(split).execute_text(text)[-1].fetchall()
        got = sorted((tuple(row) for row in rows), key=_key)
        want = sorted(ROWS[shown](kept), key=_key)
        if got != want:
            failures.append((text, got, want))
    assert not failures


def test_a_body_filtered_by_a_list_naming_a_scalar():
    query = "where g in (fun, 9) select x, fun, count(x) by * as n;"
    text = _through_body(query, "x, fun, count(x) by * as n")
    rows = _split_executor("one source").execute_text(text)[-1].fetchall()
    assert sorted((tuple(r) for r in rows), key=_key) == sorted(
        [(x, FUN, COUNT) for x in XS], key=_key
    )


XS = [10, 20, 30, None, 50]
NONE = "from (values (1, 10), (2, 20), (3, 30), (4, null), (5, 50))\n    as t(id, x)"
EMPTY = MODEL.replace(NONE, NONE + " where false")
NULLABLE = MODEL.replace("x: x", "x: ?x")


@pytest.mark.parametrize(
    "model,query,expected",
    [
        # beside a scalar, a padded row stands exactly where the WHERE keeps one
        (EMPTY, "where fun > 40 select x, 1 as c;", [(None, 1)]),
        (EMPTY, "where fun > 50 select x, 1 as c;", []),
        (EMPTY, "where fun > 40 select x, fun;", [(None, FUN)]),
        (EMPTY, "where fun > x select x, fun;", []),
        (EMPTY, "where count(x) by * < fun select x, 1 as c;", [(None, 1)]),
        (MODEL, "where x > 99 select x, fun;", []),
        # a value read off a scalar stands no row
        (EMPTY, "select x, count(id) + fun as v;", []),
        (EMPTY, "select id, x + fun as v;", []),
        (MODEL, "where x > 20 select x, x + fun as v;", [(30, 77), (50, 97)]),
        # a scalar beside a row filters what an aggregate reads
        (MODEL, "where fun > x select count(id) as n;", [(3,)]),
        (
            MODEL,
            "where fun > x select x, count(id) by * as n;",
            [(10, 3), (20, 3), (30, 3)],
        ),
        (MODEL, "where fun > x or id = 5 select sum(x) as s;", [(110,)]),
        (MODEL, "where fun < x select x;", [(50,)]),
        # a total of a scalar reads the one row the WHERE keeps
        (MODEL, "where x > 20 select x, sum(fun) by * as s;", [(30, FUN), (50, FUN)]),
        (
            MODEL,
            "where count(id) by x > 1 select x, sum(fun) by * as s;",
            [(None, None)],
        ),
        (MODEL, "where count(id) by x > 0 select sum(fun) by * as s;", [(FUN,)]),
        # a constant's total reads one record, whatever is beside it
        (
            MODEL,
            "select x, sum(1) by * as s, min(id) by * as m;",
            [(x, 1, 1) for x in XS],
        ),
        # a gate by a key nothing shows, beside a scalar
        (
            MODEL,
            "where (count(id) by x > 1 or fun > 40) and id < 4 select id;",
            [(1,), (2,), (3,)],
        ),
        (MODEL, "where count(id) by x > 1 or fun > 50 select id;", []),
        # a scalar's gate filters the outputs that do not read the scalar
        (
            MODEL,
            "where fun = 9 select x, count(id ? id > 1) as a, count(id) + fun as b;",
            [],
        ),
        # a condition of the rows is unknown over no record
        (
            EMPTY,
            "where x is null or fun < 40 select x, count(fun) by * as n;",
            [(None, 0)],
        ),
        # a constant under a gate and a row, which it holds no column of
        (MODEL, "where max(id) by x > 9 or x > 20 select 1 as c;", [(1,)]),
        (MODEL, "where max(id) by x > 9 or x > 99 select 1 as c;", []),
        # a total the WHERE names reads the rows before it, a constant's too
        (MODEL, "select x, max(1) by * as n where n = 3;", [(None, None)]),
        (MODEL, "select x, count(id) by * as n where n > 9;", [(None, 0)]),
        (
            MODEL,
            "select x, sum(fun) by * as n where n > 3 and x > 20;",
            [(30, FUN), (50, FUN)],
        ),
        # a scalar beside a total of it: one relation reads the row, one folds it
        (MODEL, "where sum(fun) by * < 60 and fun > 4 select fun;", [(FUN,)]),
        (
            MODEL,
            "where fun is null or count(fun) by * < 6 select x, fun;",
            [(x, FUN) for x in XS],
        ),
        (
            NULLABLE,
            "where max(id) by x > 1 and max(fun) by * > 1 and fun > 40 select x, fun + 1 as v, min(id) as m;",
            [(20, 48, 2), (30, 48, 3), (None, 48, 4), (50, 48, 5)],
        ),
        (
            MODEL,
            "where x > 20 and count(fun) by * > 0 and fun > 40 and max(fun) by * > 9 select x, max(id) as m;",
            [(30, 3), (50, 5)],
        ),
    ],
)
def test_a_scalar_beside_rows(model: str, query: str, expected: list[tuple]):
    built = Dialects.DUCK_DB.default_executor()
    built.parse_text(model)
    failure = _check(built, query, expected)
    assert failure is None, failure


def test_a_scalar_beside_a_row_reads_the_rows_once(executor: Executor):
    sql = executor.generate_sql("where fun > x select id, fun as shown;")[-1]
    assert sql.count("values (1, 10)") == 1, sql


@pytest.mark.parametrize(
    "query, expected",
    [
        ("where x > 20 select x, fun;", [(30, None), (50, None)]),
        ("where x > 20 select x, x + fun as v;", [(30, None), (50, None)]),
        ("where x > 20 select x, coalesce(fun, 0) + x as v;", [(30, 30), (50, 50)]),
        ("select sum(x + coalesce(fun, 0)) as s;", [(110,)]),
        ("where x > 20 select x, count(id ? fun is null) as n;", [(30, 1), (50, 1)]),
        (
            "where x > 20 select x, count(id) by * as n, fun;",
            [(30, 2, None), (50, 2, None)],
        ),
    ],
)
def test_rows_outlive_a_nullable_scalar_with_no_row(query: str, expected: list[tuple]):
    built = Dialects.DUCK_DB.default_executor()
    built.parse_text(
        MODEL.replace("fun: fun", "fun: ?fun").replace(
            "as fun'''", "as fun where false'''"
        )
    )
    assert _check(built, query, expected) is None
