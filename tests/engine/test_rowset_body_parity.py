"""A rowset's body answers as the same select standing alone does, over full and
empty sources; and the answers of values over a total, by hand."""

from itertools import product

import pytest

from trilogy import Dialects

MODEL = """
key id int;
property id.x int;
property id.z int;
property <*>.fun int;
const one <- 1;
datasource t (id: id, x: x, z: z) grain (id)
query '''select * from (values (1,10,1),(2,20,1),(3,30,2)) as t(id,x,z) {rows}''';
root datasource f (fun: fun) query '''select 47 as fun''';
"""
FULL = MODEL.format(rows="")
EMPTY = MODEL.format(rows="where false")

SELECTS = [
    "id, 1 as c",
    "id, one",
    "id, fun",
    "id, count(id) by * as t",
    "id, 1 as c, count(id) by * as t",
    "id, fun, count(id) by * as t",
    "id, sum(1) by * as s",
    "id, (count(id) by *) + x as tx",
    "id, case when count(id) by * = 0 then 1 else 2 end as cs",
    "id, fun, case when count(id) by * = 0 then 1 else 2 end as cs",
    "z, count(x) as b, 1 as c",
    "z, count(x) as b, count(id) by * as t",
    "z, coalesce(sum(x), 0) as cb, 1 as c",
    "count(x) as b, 1 as c",
    "count(x) as b, fun",
    "1 as c",
]
WHERES = [
    "",
    "x > 15",
    "x > 1000",
    "fun > 40",
    "fun > 50",
    "fun > 40 and x > 15",
    "count(id) by * > 1",
    "1 = 2",
]


def _rows(model: str, query: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    rows = executor.execute_text(query)[-1].fetchall()
    return sorted((tuple(r) for r in rows), key=str)


def _name(column: str) -> str:
    return column.rsplit(" as ", 1)[-1].strip()


@pytest.mark.parametrize("select,where", product(SELECTS, WHERES))
def test_rowset_body_answers_as_its_select(select: str, where: str) -> None:
    columns = [c.strip() for c in select.replace("coalesce(sum(x), 0)", "@").split(",")]
    names = [_name(c) for c in columns]
    outputs = ", ".join(f"r.{n}" for n in names)
    prefix = f"where {where} " if where else ""
    for model, having in product((FULL, EMPTY), ("", f" having {names[0]} is null")):
        body = f"{prefix}select {select}{having}"
        assert _rows(model, f"{body};") == _rows(
            model, f"with r as {body}; select {outputs};"
        ), body


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            (
                "where fun > 50 select id, fun, "
                "case when count(id) by * = 0 then 1 else 2 end as n;"
            ),
            [(None, 47, 1)],
        ),
        (
            (
                "where fun > 50 select fun, "
                "case when count(id) = 0 then 1 else 2 end as n;"
            ),
            [(47, 1)],
        ),
        (
            (
                "where x > 1000 select id, "
                "case when sum(1) by * is null then 1 else 2 end as n;"
            ),
            [(None, 1)],
        ),
        ("where fun > 50 select sum(1) by * is null as n, fun;", [(True, 47)]),
        (
            "where fun > 50 select id, sum(1) by * as s having id is null;",
            [(None,) * 2],
        ),
        (
            "auto s <- count(id) by *; where fun > 50 select id, fun, s;",
            [(None, 47, 0)],
        ),
        ("auto s <- count(id) by *; where fun > 50 select fun, s;", [(47, 0)]),
        ("auto s <- sum(1) by *; where x > 1000 select id, s;", [(None, None)]),
        (
            "auto s <- sum(1) by *; where s = 1 and x > 15 select id, s;",
            [(2, 1), (3, 1)],
        ),
        (
            "auto s <- sum(1) by *; where s = 1 and x > 1000 select id, s;",
            [(None,) * 2],
        ),
        (
            "auto g <- count(id) by *; where g > 2 and fun > 50 select id, fun, g;",
            [(None, 47, 0)],
        ),
        (
            "auto g <- count(id) by *; where g > 2 and x > 15 select id, g;",
            [(2, 2), (3, 2)],
        ),
        ("auto g <- sum(x) by *; where g > 5000 select g;", [(None,)]),
        ("with r as select id, 1 as c having c > 5; select r.c;", []),
        ("where fun > 50 select fun, count(id) between 0 and 2 as n;", [(47, True)]),
        ("where fun > 40 select fun, count(id) between 0 and 2 as n;", [(47, False)]),
        (
            "where fun > 50 select id, fun, count(id) by * between 0 and 2 as n;",
            [(None, 47, True)],
        ),
        (
            "auto s <- count(id) by *; where fun > 50 select id, fun, s + 1 as k;",
            [(None, 47, 1)],
        ),
        (
            (
                "auto s <- count(id) by *; auto k <- s + 1; "
                "where fun > 50 select id, fun, k;"
            ),
            [(None, 47, 1)],
        ),
        (
            (
                "auto s <- count(id) by *; auto w <- rank(id) over (order by x + s desc); "
                "where fun > 40 select id, fun, s, w;"
            ),
            [(1, 47, 3, 3), (2, 47, 3, 2), (3, 47, 3, 1)],
        ),
        ("with r as select id, one; select r.id;", [(1,), (2,), (3,)]),
    ],
)
def test_values_over_a_total(query: str, expected: list[tuple]) -> None:
    assert _rows(FULL, query) == expected


@pytest.mark.parametrize(
    "query,expected",
    [
        ("with r as select id, 1 as c; select r.id, r.c;", [(None, 1)]),
        ("with r as select id, one; select r.id;", [(None,)]),
        (
            "with r as select z, count(id) as n, 1 as c; select r.z, r.n, r.c;",
            [(None, 0, 1)],
        ),
        ("with r as select id, 1 as c; where r.id is not null select r.id, r.c;", []),
    ],
)
def test_rowset_body_pads_its_constants(query: str, expected: list[tuple]) -> None:
    assert _rows(EMPTY, query) == expected


@pytest.mark.parametrize(
    "where,beside,expected",
    [
        ("x > fun", "count(1)", (0, 0)),
        ("x > fun", "sum(1)", (0, None)),
        ("fun > 50 or x > 15", "count(1)", (2, 1)),
        ("fun > 50 or x > 15", "sum(1)", (2, 1)),
    ],
)
def test_totals_of_a_column_and_of_a_literal_read_one_where(
    where: str, beside: str, expected: tuple
) -> None:
    query = f"where {where} select count(id) as n, {beside} as m;"
    assert _rows(FULL, query) == [expected]


def test_grain_says_what_reads_a_total() -> None:
    env, _ = Dialects.DUCK_DB.default_executor().environment.parse(
        MODEL.format(rows="") + """
auto t <- count(id) by *;
auto over <- case when t = 0 then 1 else 2 end;
auto inline <- (count(id) by *) + x;
auto keyed <- count(id) by z;
with r as select id, t;
"""
    )
    totals = {
        name: env.concepts[name].grain.total
        for name in ("t", "over", "inline", "keyed", "x", "r.t")
    }
    assert totals == {
        "t": True,
        "over": True,
        "inline": True,
        "keyed": False,
        "x": False,
        "r.t": False,
    }
