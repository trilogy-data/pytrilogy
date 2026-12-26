"""The population semantics regression matrix: each query with the rows the
language defines for it, whatever the storage."""

import re

import pytest

from trilogy import Dialects

W = 99
N = None


def _keyed(rows: str, where: str = "") -> str:
    return f"""
key x int;
const one <- 1;
const fun <- 47;
property <*>.fun_stored int;
property <*>.through int;
datasource xs (x: x) grain (x)
query '''select * from (values {rows}) as t(x) {where}''';
root datasource scalars (fun_stored: fun_stored, through: through)
query '''select 47 as fun_stored, {W} as through''';
"""


EMPTY = _keyed("(1)", "where 1 = 0")
POPULATED = _keyed("(50), (150), (200)")
NONQUALIFYING = _keyed("(20), (50), (80)")


def _nullable(rows: str, where: str = "") -> str:
    return f"""
key id int;
property id.x int;
datasource t (id: id, x: x) grain (id)
query '''select * from (values {rows}) as t(id, x) {where}''';
"""


NO_RECORDS = _nullable("(1, 1)", "where 1 = 0")
NULL_RECORD = _nullable("(1, cast(null as int))")
RECORD_47 = _nullable("(1, 47)")

TOWNS = """
key city int;
property city.pop int;
key tree int;
property tree.x int;
property tree.height int;
datasource c (city: city, pop: pop) grain (city)
query '''select * from (values (1, 10), (2, 1), (3, 20)) as t(city, pop)''';
datasource tr (tree: tree, x: x, height: height, city: ~city) grain (tree)
query '''select * from (values (1, 200, 7, 1), (2, 5, 8, 1),
    (3, 300, cast(null as int), 2)) as t(tree, x, height, city)''';
"""


def _run(model: str, query: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    rows = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    return sorted(rows, key=str)


def _same(model: str, query: str, expected: list[tuple]):
    rows = _run(model, query)
    assert len(rows) == len(expected), rows
    for got, want in zip(rows, sorted(expected, key=str)):
        assert got == pytest.approx(want), rows


UNFILTERED = [
    ("x", [], [(50,), (150,), (200,)]),
    ("1 as c", [(1,)], [(1,)]),
    ("through", [(W,)], [(W,)]),
    ("x, one", [(N, 1)], [(50, 1), (150, 1), (200, 1)]),
    ("x, through", [(N, W)], [(50, W), (150, W), (200, W)]),
    ("one, through", [(1, W)], [(1, W)]),
    ("count(x) as n", [(0,)], [(3,)]),
    ("sum(x) as n", [(N,)], [(400,)]),
    ("avg(x) as n", [(N,)], [(400 / 3,)]),
    ("min(x) as n", [(N,)], [(50,)]),
    ("max(x) as n", [(N,)], [(200,)]),
    ("count(1) as n", [(1,)], [(1,)]),
    ("sum(1) as n", [(1,)], [(1,)]),
    ("count(null) as n", [(0,)], [(0,)]),
    ("sum(null) as n", [(N,)], [(N,)]),
    ("fun, count(fun) as n", [(47, 1)], [(47, 1)]),
    ("x, count(x) by * as n", [(N, 0)], [(50, 3), (150, 3), (200, 3)]),
    ("x, sum(x) by * as n", [(N, N)], [(50, 400), (150, 400), (200, 400)]),
    ("x, max(x) by * as n", [(N, N)], [(50, 200), (150, 200), (200, 200)]),
    ("x, count(1) by * as n", [(N, 1)], [(50, 1), (150, 1), (200, 1)]),
    ("one, count(x) by * as n", [(1, 0)], [(1, 3)]),
    ("x, count(x) as n", [], [(50, 1), (150, 1), (200, 1)]),
]


@pytest.mark.parametrize("select,empty,populated", UNFILTERED)
def test_unfiltered(select, empty, populated):
    _same(EMPTY, f"select {select};", empty)
    _same(POPULATED, f"select {select};", populated)


CONSTANT_PREDICATES = [
    ("where true select 1 as c;", [(1,)]),
    ("where false select 1 as c;", []),
    ("where false select through;", []),
    ("where false select x;", []),
    ("where false select x, through;", []),
    ("where false select count(1) as n;", [(0,)]),
    ("where false select sum(1) as n;", [(N,)]),
    ("where false select count(x) as n;", [(0,)]),
    ("where false select 1 as c, count(1) as n;", [(1, 0)]),
    ("where false select x, count(x) by * as n;", [(N, 0)]),
    ("where false select through, count(x) as n;", [(W, 0)]),
    ("where false select count(x) + 0 as n;", [(0,)]),
    ("where false select count(x) + 1 as n;", [(1,)]),
    ("where false select count(x) = 0 as n;", [(True,)]),
    # a bare `count(x)` beside `x` groups by it, as in `select x, count(x)`
    ("where false select count(x) + x as n;", []),
    ("where false select count(x) + x as n, x;", []),
    ("where false select sum(x) + 1 as n;", [(N,)]),
    ("where false select coalesce(sum(x), 0) as n;", [(0,)]),
    ("where false select coalesce(max(x), 0) as n;", [(0,)]),
    ("where false select count(x) + fun_stored as n;", [(47,)]),
    ("where false select count(x) as n having n > 0;", []),
    ("where false select count(x) as n having n = 0;", [(0,)]),
    ("where false select x, count(x) by * as n having x is not null;", []),
]


@pytest.mark.parametrize(
    "model", [EMPTY, POPULATED, NONQUALIFYING], ids=["empty", "some", "low"]
)
@pytest.mark.parametrize("query,expected", CONSTANT_PREDICATES)
def test_constant_predicates(model, query, expected):
    _same(model, query, expected)


QUALIFIED = [
    ("x", [(150,), (200,)], []),
    ("1 as c", [(1,)], []),
    ("through", [(W,)], []),
    ("x, through", [(150, W), (200, W)], []),
    ("count(x) as n", [(2,)], [(0,)]),
    ("count(1) as n", [(1,)], [(0,)]),
    ("sum(1) as n", [(1,)], [(N,)]),
    ("sum(fun) as n", [(47,)], [(N,)]),
    ("count(fun) as n", [(1,)], [(0,)]),
    ("1 as c, count(x) as n", [(1, 2)], [(1, 0)]),
    ("sum(1) as s, count(x) as n", [(1, 2)], [(N, 0)]),
    ("count(1) as s, count(x) as n", [(1, 2)], [(0, 0)]),
    ("x, count(x) by * as n", [(150, 2), (200, 2)], [(N, 0)]),
    ("x, count(1) by * as n", [(150, 1), (200, 1)], [(N, 0)]),
    ("sum(x) as n", [(350,)], [(N,)]),
    ("max(x) as n", [(200,)], [(N,)]),
]


@pytest.mark.parametrize("select,qualifying,none", QUALIFIED)
def test_qualified(select, qualifying, none):
    query = f"where x > 100 select {select};"
    _same(POPULATED, query, qualifying)
    _same(EMPTY, query, none)
    _same(NONQUALIFYING, query, none)


ALL_X = [50, 150, 200]


@pytest.mark.parametrize(
    "query,populated,none",
    [
        ("where x > 100 select x, sum(1) by * as n;", [(150, 1), (200, 1)], [(N, N)]),
        (
            "where x > 100 select x, count(fun_stored) by * as n;",
            [(150, 1), (200, 1)],
            [(N, 0)],
        ),
        (
            "where x > 100 select x, count(1) by * as n, count(x) by * as k;",
            [(150, 1, 2), (200, 1, 2)],
            [(N, 0, 0)],
        ),
        (
            "where fun_stored > 40 and x > 100 select x, count(1) by * as n;",
            [(150, 1), (200, 1)],
            [(N, 0)],
        ),
        ("where fun > 50 select x, count(1) by * as n;", [(N, 0)], [(N, 0)]),
        (
            "where fun < 50 select x, count(1) by * as n;",
            [(x, 1) for x in ALL_X],
            [(N, 1)],
        ),
        (
            "where fun_stored < 50 select x, count(1) by * as n;",
            [(x, 1) for x in ALL_X],
            [(N, 1)],
        ),
        (
            "where fun_stored < 50 select x, fun_stored + (count(x) by *) as n;",
            [(x, 50) for x in ALL_X],
            [(N, 47)],
        ),
    ],
)
def test_scalar_totals_beside_keys(query, populated, none):
    _same(POPULATED, query, populated)
    _same(EMPTY, query, none)


@pytest.mark.parametrize(
    "select",
    [
        "x, fun_stored",
        "x, fun_stored + (count(x) by *) as n",
        "x, fun_stored, count(x) by * as n",
        "x, through, count(x) by * as n",
        "x, count(1) by * as n",
        "x, sum(fun_stored) by * as n",
    ],
)
def test_a_failed_stored_condition_keeps_no_key(select):
    rows = _run(POPULATED, f"where fun_stored > 50 select {select};")
    assert [r for r in rows if r[0] is not None] == []


@pytest.mark.parametrize("fun", ["fun", "fun_stored"])
@pytest.mark.parametrize(
    "query,expected",
    [
        ("select fun;", [(47,)]),
        ("where fun > 50 select fun;", []),
        ("where fun > 50 select count(fun) as n;", [(0,)]),
        ("where fun > 50 select sum(fun) as n;", [(N,)]),
        ("where fun > 50 select fun, count(fun) as n;", [(47, 0)]),
        ("where fun < 50 select fun, count(fun) as n;", [(47, 1)]),
        ("where false select fun, sum(fun) as n;", [(47, N)]),
        ("where false select count(x) + fun as n;", [(47,)]),
        ("where fun > 50 select fun, count(fun) as n having fun > 50;", []),
    ],
)
def test_scalar_storage(fun, query, expected):
    _same(POPULATED, re.sub(r"\bfun\b", fun, query), expected)


@pytest.mark.parametrize(
    "where,expected",
    [
        ("true", [(1,)]),
        ("x = x", []),
        ("true or x > 100", [(1,)]),
        ("false or x > 100", []),
        ("x > 100 or x < 50", []),
        ("x > 100 and x < 50", []),
        ("not (x > 100)", []),
    ],
)
def test_boolean_composition_over_nothing(where, expected):
    _same(EMPTY, f"where {where} select 1 as c;", expected)


def test_a_conjunction_holds_of_one_record():
    _same(_keyed("(200), (10)"), "where x > 100 and x < 50 select 1 as c;", [])


@pytest.mark.parametrize(
    "where,none,null,present",
    [
        ("x is null", [], [(1,)], []),
        ("x is not null", [], [], [(1,)]),
        ("coalesce(x, 0) = 0", [], [(1,)], []),
        ("true or x is null", [(1,)], [(1,)], [(1,)]),
        ("not (x > 100)", [], [(1,)], [(1,)]),
    ],
)
def test_null_versus_absent_record(where, none, null, present):
    query = f"where {where} select 1 as c;"
    _same(NO_RECORDS, query, none)
    _same(NULL_RECORD, query, null)
    _same(RECORD_47, query, present)


@pytest.mark.parametrize(
    "query,expected",
    [
        ("select count(tree) as n;", [(3,)]),
        ("select count(city) as n;", [(3,)]),
        ("select city, count(tree) as n;", [(1, 2), (2, 1), (3, 0)]),
        ("where x > 100 select count(city) as n;", [(2,)]),
        ("where pop > 5 select count(tree) as n;", [(2,)]),
        ("where x > 100 and pop > 5 select count(tree) as n;", [(1,)]),
        ("where x > 100 or pop > 5 select count(tree) as n;", [(3,)]),
        ("where x > 100 and pop > 5 select 1 as c;", [(1,)]),
        ("where x > 1000 and pop > 5 select 1 as c, count(tree) as n;", [(1, 0)]),
        ("where x > 100 select city, count(tree) as n;", [(1, 1), (2, 1)]),
        ("where pop > 5 select city, count(tree) as n;", [(1, 2), (3, 0)]),
        (
            "where x > 100 or pop > 5 select city, count(tree) as n;",
            [(1, 2), (2, 1), (3, 0)],
        ),
        ("where pop > 100 select city, count(tree) as n;", []),
        ("where pop > 100 select city, count(tree) by * as n;", [(N, 0)]),
        ("where pop > 5 select city, count(tree) by * as n;", [(1, 2), (3, 2)]),
        ("where pop > 5 select city, sum(height) as s;", [(1, 15), (3, N)]),
        (
            "where pop > 5 select city, coalesce(sum(height), 0) as s;",
            [(1, 15), (3, 0)],
        ),
    ],
)
def test_multigrain(query, expected):
    _same(TOWNS, query, expected)


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where x is null select city;", [(3,)]),
        ("where x is not null select city;", [(1,), (2,)]),
        ("where coalesce(x, 0) = 0 select city;", [(3,)]),
        ("where case when x is null then 1 else 0 end = 1 select city;", [(3,)]),
        ("where missing select city;", [(3,)]),
        ("where not (x is not null) select city;", [(3,)]),
        ("select city, missing;", [(1, False), (2, False), (3, True)]),
        (
            "select city, x is not null as here;",
            [(1, True), (2, True), (3, False)],
        ),
        ("where not (x > 100) select city;", [(1,), (3,)]),
        ("where x <= 100 select city;", [(1,)]),
        (
            "where not (x > 100) select city, count(tree) as n;",
            [(1, 1), (3, 0)],
        ),
        ("where height is null select city;", [(2,), (3,)]),
        ("where tree is null select city;", [(3,)]),
        ("where tree is not null select city;", [(1,), (2,)]),
        ("where tree is not null and height is null select city;", [(2,)]),
        ("where tree is not null and x is null select city;", []),
        ("where x is null select tree;", []),
        ("where height is null select tree;", [(3,)]),
        ("where tree is null select tree;", []),
        ("where x is null select city, count(tree) as n;", [(3, 0)]),
        ("where height is null select city, count(tree) as n;", [(2, 1), (3, 0)]),
        ("where height is null select city, count(height) as n;", [(2, 0), (3, 0)]),
        (
            "where x is null or pop > 5 select city, count(tree) as n;",
            [(1, 2), (3, 0)],
        ),
        ("select city, coalesce(x, 0) as x0 having x0 = 0;", [(3, 0)]),
    ],
)
def test_grain_pinned_predicates(query, expected):
    _same(TOWNS + "auto missing <- x is null;", query, expected)


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where x is null select city;", [(3,)]),
        ("where x is null select count(city) as n;", [(1,)]),
        ("where height is null select city;", [(2,), (3,)]),
        ("where height is null select count(city) as n;", [(2,)]),
        ("where height is null select count(tree) as n;", [(1,)]),
    ],
)
def test_an_argument_pins_as_its_selection(query, expected):
    _same(TOWNS, query, expected)


JOINED = """
key l int;
property l.w1 int;
property l.ltag int;
key r int;
property r.v0 int;
property r.rtag int;
datasource ls (l: l, w1: w1, ltag: ltag) grain (l)
query '''select * from (values (1, 10, 1), (2, 20, 2), (3, 30, 3)) as t(l, w1, ltag)''';
datasource rs (r: r, v0: v0, rtag: rtag) grain (r)
query '''select * from (values (1, 7, 1), (2, cast(null as int), 2)) as t(r, v0, rtag)''';
with t as select l, w1, ltag;
with s as select r, v0, rtag;
"""


@pytest.mark.parametrize(
    "filters,expected",
    [
        ("where s.v0 is null", [(20, N), (30, N)]),
        ("where s.rtag is null", [(30, N)]),
        ("having s.v0 is null", [(20, N), (30, N)]),
    ],
)
def test_anti_join(filters, expected):
    join = "subset join s.rtag = t.ltag"
    query = (
        f"{filters} select t.w1, s.v0 {join};"
        if filters.startswith("where")
        else f"select t.w1, s.v0 {join} {filters};"
    )
    _same(JOINED, query, expected)


ORDERS = """
key customer_id int;
key order_id int;
property order_id.amount int;
property order_id.delivery int;
auto status <- case when delivery is not null then 'delivered' else 'in-transit' end;
datasource customers (customer_id: customer_id) grain (customer_id)
query '''select unnest([1, 2, 3]) as customer_id''';
datasource orders (order_id: order_id, amount: amount, delivery: delivery,
    customer_id: ~customer_id) grain (order_id)
query '''select * from (values (1, 20, 5, 1), (2, 10, cast(null as int), 2))
    as t(order_id, amount, delivery, customer_id)''';
"""


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where amount > 15 or amount is null select customer_id;", [(1,), (3,)]),
        ("where status = 'in-transit' select customer_id;", [(2,), (3,)]),
        (
            "select customer_id, coalesce(amount, 0) as a;",
            [(1, 20), (2, 10), (3, 0)],
        ),
        (
            "with b as select customer_id, amount; where b.amount is null select b.customer_id;",
            [(3,)],
        ),
    ],
)
def test_orderless_customer(query, expected):
    _same(ORDERS, query, expected)


TOTAL = """
auto total <- count(tree) by *;
property <*>.three int;
datasource threes (three: three) query '''select 3 as three''';
"""
STORED_TOTAL = (
    TOTAL + "datasource totals (total: total) query '''select 3 as total''';\n"
)


@pytest.mark.parametrize("total", [TOTAL, STORED_TOTAL], ids=["computed", "stored"])
@pytest.mark.parametrize(
    "query,expected",
    [
        ("select total;", [(3,)]),
        ("where pop > 5 select total;", [(2,)]),
        ("where pop > 100 select total;", [(0,)]),
        ("where pop > 5 select city, total;", [(1, 2), (3, 2)]),
        ("where pop > 100 select city, total;", [(N, 0)]),
        ("where pop > 5 select three, total;", [(3, 2)]),
    ],
)
def test_materialized_total(total, query, expected):
    _same(TOWNS + total, query, expected)


DISCONNECTED = TOWNS + """
key b int;
datasource bs (b: b) grain (b) query '''select unnest([{rows}]) as b''';
"""


@pytest.mark.parametrize("rows,expected", [("1, 9", [(1,)]), ("1, 2", [])])
def test_disconnected_predicate(rows, expected):
    model = DISCONNECTED.format(rows=rows)
    _same(model, "where b > 5 select 1 as c;", expected)
    with pytest.raises(Exception, match="(?i)join|connect|merge"):
        _run(model, "where b > 5 select count(tree) as n;")


@pytest.mark.parametrize("scalar", ["fun", "fun_stored"])
@pytest.mark.parametrize(
    "query,expected",
    [
        ("where SCALAR > 50 select x, SCALAR, count(x) by * as n;", [(N, 47, 0)]),
        ("where SCALAR > 50 select x, SCALAR, count(1) by * as n;", [(N, 47, 0)]),
        (
            "where SCALAR > 50 select x + 1 as y, SCALAR, max(x) by * as n;",
            [(N, 47, N)],
        ),
        (
            "where SCALAR > 50 and x > 100 select x, SCALAR, count(x) by * as n;",
            [(N, 47, 0)],
        ),
        (
            "where SCALAR > 40 and x > 1000 select x, SCALAR, count(x) by * as n;",
            [(N, 47, 0)],
        ),
        ("where x > 1000 select x, SCALAR, count(x) by * as n;", [(N, 47, 0)]),
        ("where count(x) by * > 5 select x, SCALAR, count(x) by * as n;", [(N, 47, 0)]),
        ("where SCALAR > 50 select x, SCALAR + (count(x) by *) as n;", [(N, 47)]),
        (
            "where SCALAR > 50 select x, x * SCALAR as p, count(x) by * as n;",
            [(N, N, 0)],
        ),
        ("where SCALAR > 50 select x, count(SCALAR) by * as n;", [(N, 0)]),
        ("where SCALAR > 50 select x, SCALAR;", []),
        ("where SCALAR > 50 select x, SCALAR, count(x) by * as n having n > 0;", []),
        (
            "where SCALAR > 40 and x > 100 select x, SCALAR, count(x) by * as n;",
            [(150, 47, 2), (200, 47, 2)],
        ),
    ],
)
def test_a_shown_scalar_outlives_its_condition(scalar, query, expected):
    _same(POPULATED, query.replace("SCALAR", scalar), expected)


@pytest.mark.parametrize("source", [EMPTY, NONQUALIFYING])
@pytest.mark.parametrize(
    "query,expected",
    [
        ("select x, count(x) by * as n having n = 0;", [(N, 0)]),
        ("select x, count(x) by * as n having x is null;", [(N, 0)]),
        ("select x, count(x) by * as n having coalesce(x, 0) = 0;", [(N, 0)]),
        ("select x, max(x) by * as n having n is null;", [(N, N)]),
        ("select x, sum(1) by * as n having n is null;", [(N, N)]),
        ("select x, count(x) by * as n, count(x) as k having n = 0;", [(N, 0, 0)]),
        ("select (count(x) by *) + x as n having n is null;", []),
        ("select x, count(x) by * as n having n > 0;", []),
        ("select x, count(x) by * as n having x > 150;", []),
        ("select x, count(x) by * as n having x is not null;", []),
        ("select (count(x) by *) + x as n;", []),
        ("select count(x) + x as n;", []),
        ("select coalesce((count(x) by *) + x, -1) as n;", []),
    ],
)
def test_having_reads_the_completed_row(source, query, expected):
    _same(source, "where x > 100 " + query, expected)


@pytest.mark.parametrize(
    "query,expected",
    [
        ("select x, count(x) by * as n having x is null;", []),
        ("select x, count(x) by * as n having n = 0;", []),
        ("select x, count(x) by * as n having x > 150;", [(200, 2)]),
        ("select (count(x) by *) + x as n having n is null;", []),
    ],
)
def test_having_adds_no_row_beside_kept_ones(query, expected):
    _same(POPULATED, "where x > 100 " + query, expected)


@pytest.mark.parametrize("source", [EMPTY, NONQUALIFYING])
@pytest.mark.parametrize(
    "body,read,expected",
    [
        ("x, (count(x) by *) + x as p", "r.x, r.p", []),
        ("x, count(x) by * as t, (count(x) by *) + x as p", "r.x, r.p", [(N, N)]),
        (
            "x, count(x) by * as t, (count(x) by *) + (count(x) by x) as p",
            "r.x, r.p",
            [(N, 0)],
        ),
        ("x, count(x) + x as p", "r.x, r.p", []),
    ],
)
def test_a_rowset_body_pads_beside_a_total(source, body, read, expected):
    query = f"with r as where x > 100 select {body}; select {read};"
    _same(source, query, expected)


@pytest.mark.parametrize(
    "query",
    [
        "where x = 150 select x, count(x) as k, count(x) by * as n having k != 1;",
        "where x = 150 select x, count(x) as k, (count(x) by *) + x as n having k != 1;",
    ],
)
def test_rows_a_having_empties_are_not_padded(query):
    """The WHERE kept a row, so no row stands in for it."""
    _same(POPULATED, query, [])


@pytest.mark.parametrize(
    "value,expected",
    [
        ("(count(x) by *) + (count(x) by x)", 0),
        ("(count(x) by x) / ((count(x) by *) - 2)", 0),
        ("(count(x) by *) / ((count(x) by x) - 1)", 0),
        ("(max(x) by *) + (count(x) by x)", N),
    ],
)
def test_a_padded_value_counts_no_rows_as_zero(value, expected):
    _same(
        NONQUALIFYING,
        f"where x > 100 select x, count(x) by * as t, {value} as n;",
        [(N, 0, expected)],
    )


def test_the_final_alone_joins_a_total_its_value_reads():
    engine = Dialects.DUCK_DB.default_executor()
    query = "select x, (count(x) by *) + (count(x) by x) as n;"
    sql = engine.generate_sql(NONQUALIFYING + query)[-1]
    assert sql.count("1=1") == 1, sql


@pytest.mark.parametrize(
    "source,body,expected",
    [
        (POPULATED, "x, count(x) by * as n having x is null", []),
        (POPULATED, "x, count(x) by * as n having n = 0", []),
        (POPULATED, "x, count(x) by * as n having x > 150", [(200,)]),
        (POPULATED, "x, (count(x) by *) + x as n having n is null", []),
        (POPULATED, "x, (count(x) by *) + x as n having x is null", []),
        (POPULATED, "x, count(x) as k, count(x) by * as n having k != 1", []),
        (NONQUALIFYING, "x, count(x) by * as n having x is null", [(N,)]),
        (NONQUALIFYING, "x, count(x) by * as n having n = 0", [(N,)]),
        (NONQUALIFYING, "x, count(x) by * as n having n > 0", []),
        (NONQUALIFYING, "x, (count(x) by *) + x as n having n is null", []),
        (NONQUALIFYING, "x, (count(x) by *) + x as n having n > 1", []),
    ],
)
def test_a_rowset_body_having_reads_its_completed_rows(source, body, expected):
    _same(source, f"with r as where x > 100 select {body}; select r.x;", expected)


def test_a_total_padded_mid_plan_keeps_no_row_the_where_rejects():
    model = """
key id int;
property id.city string;
property id.kind string;
property id.h int;
datasource trees (id, city, kind, h) grain (id) query '''
select 1 as id, 'A' as city, 'p' as kind, 3 as h union all select 2, 'A', 'q', 5
''';
"""
    query = """where sum(h) by city <= min(h) by city
select id, max(h) by * as m, max(h) by * / (count(id) by city, kind) as v;"""
    _same(model, query, [(N, N, N)])


@pytest.mark.parametrize(
    "select,expected",
    [("x", []), ("x, count(x) by * as n", [(N, 0)])],
)
def test_a_false_stage_before_an_aggregate_one_keeps_nothing(select, expected):
    query = f"where 1 = 2 then where count(x) by x > 0 select {select};"
    _same(POPULATED, query, expected)


def _plus(a, b):
    return None if a is None or b is None else a + b


# the filter, and what it keeps of the rows given their own aggregates
GRID_WHERES = {
    "x > 100": lambda x, xs: x > 100,
    "x > 1000": lambda x, xs: x > 1000,
    "max(x) by * > 1000": lambda x, xs: max(xs) > 1000,
    "max(x) by * > 100": lambda x, xs: max(xs) > 100,
    "max(x) by * > 1000 and x > 100": lambda x, xs: max(xs) > 1000 and x > 100,
    "max(x) by * > 100 and x > 100": lambda x, xs: max(xs) > 100 and x > 100,
    "x - max(x) by * > 0": lambda x, xs: x > max(xs),
    "x - max(x) by * = 0": lambda x, xs: x == max(xs),
    "max(x) by * - count(x) by * > 1000": lambda x, xs: max(xs) - len(xs) > 1000,
    "count(x) by x > 5": lambda x, xs: False,
    "max(x) by * > 1000 or x > 100": lambda x, xs: max(xs) > 1000 or x > 100,
    "not (max(x) by * > 100) and x > 100": lambda x, xs: max(xs) <= 100 and x > 100,
    "not (max(x) by * > 1000) and x > 100": lambda x, xs: max(xs) <= 1000 and x > 100,
}

# the selected value, given a kept row (or None, the padded one) and those kept
GRID_VALUES = {
    "count(x) by *": lambda x, kept: len(kept),
    "(count(x) by *) + x": lambda x, kept: _plus(len(kept), x),
    "((count(x) by *) + x) * 2": lambda x, kept: x and (len(kept) + x) * 2,
    "(count(x) by *) + (count(x) by x)": lambda x, kept: len(kept) + (x is not None),
    "(count(x) by *) * ((count(x) by x) + 1)": lambda x, kept: len(kept)
    * ((x is not None) + 1),
    "x + (count(x) by *)": lambda x, kept: _plus(len(kept), x),
    "(max(x) by *) + x": lambda x, kept: _plus(max(kept, default=None), x),
    "coalesce(sum(x), 0)": lambda x, kept: x or 0,
    "coalesce(x, -1)": lambda x, kept: -1 if x is None else x,
    "x is null": lambda x, kept: x is None,
    "count(x) + 1": lambda x, kept: (x is not None) + 1,
    "case when x is null then 1 else 2 end": lambda x, kept: 1 if x is None else 2,
    "(sum(x) by *) - (max(x) by x)": lambda x, kept: x and sum(kept) - x,
}


@pytest.mark.parametrize("rowset", [False, True], ids=["select", "body"])
@pytest.mark.parametrize("second", [None, "count(x) by *"])
@pytest.mark.parametrize("value", GRID_VALUES)
@pytest.mark.parametrize("where", GRID_WHERES)
def test_a_value_over_a_total_beside_every_filter(where, value, second, rowset):
    xs = [50, 150, 200]
    kept = [x for x in xs if GRID_WHERES[where](x, xs)]
    shown = [value] + ([second] if second else [])
    beside_a_total = "count(x) by *" in shown
    expected = [
        (x, *(GRID_VALUES[v](x, kept) for v in shown))
        for x in (kept or [None] * beside_a_total)
    ]
    columns = ", ".join(f"{v} as v{i}" for i, v in enumerate(shown))
    query = f"where {where} select x, {columns}"
    if rowset:
        read = ", ".join(f"r.v{i}" for i in range(len(shown)))
        query = f"with r as {query}; select r.x, {read}"
    _same(POPULATED, query + ";", expected)


@pytest.mark.parametrize("where", ["", "where x > 100 ", "where x > 1000 "])
@pytest.mark.parametrize("beside", ["", ", count(x) by * as n"])
@pytest.mark.parametrize(
    "value",
    [
        "(max(x) by *) + x",
        "coalesce(x, max(x) by *)",
        "coalesce(x, 7)",
        "(max(x) by *) + 1",
    ],
)
def test_a_value_named_in_the_model_is_the_one_written_inline(value, beside, where):
    def rows(model: str, read: str) -> list[tuple]:
        engine = Dialects.DUCK_DB.default_executor()
        engine.parse_text(model)
        query = f"{where}select x, {read}{beside};"
        return sorted(map(tuple, engine.execute_text(query)[-1].fetchall()), key=str)

    named = rows(POPULATED + f"auto v <- {value};", "v")
    assert named == rows(POPULATED, f"{value} as v")


KEYED = """
key id int;
property id.x int;
key z int;
datasource t (id: id, x: x, z: z) grain (id)
query '''select * from (values (1, 10, 5), (2, 20, 5), (3, 30, 7)) as v(id, x, z)''';
"""


@pytest.mark.parametrize(
    "query, expected",
    [
        ("select count(x) as n;", [(3,)]),
        ("select count(x) by * as n;", [(3,)]),
        ("select z, count(x) as n;", [(5, 2), (7, 1)]),
        ("select count(x) + z as v;", [(7,), (8,)]),
        ("select z + count(x) as v;", [(7,), (8,)]),
        ("select (count(x) by *) + z as v;", [(8,), (10,)]),
        ("select z + (count(x) by *) as v;", [(8,), (10,)]),
        ("select count(x) + z as v, count(x) as n;", [(7, 2), (8, 1)]),
        ("select count(x) as n, count(x) + z as v;", [(2, 7), (1, 8)]),
        ("select count(x) + z as v, count(x) by * as n;", [(7, 3), (8, 3)]),
        ("where x > 99 select count(x) as n;", [(0,)]),
        ("where x > 99 select count(x) + z as v;", []),
        ("where x > 99 select (count(x) by *) + z as v;", []),
        ("where x > 99 select z + (count(x) by *) as v;", []),
        ("where x > 99 select count(x) + z as v, count(x) by * as n;", [(None, 0)]),
    ],
)
def test_a_key_in_an_expression_is_the_grain(query, expected):
    """A bare aggregate reads the select's grain, a key inside an expression
    included; one `by *` does not."""
    _same(KEYED, query, expected)


GATED = KEYED + """
property <*>.fun int;
root datasource f (fun: fun) query '''select 47 as fun''';
"""


@pytest.mark.parametrize(
    "where, expected",
    [
        ("fun > 40", [(10, 47, 3), (20, 47, 3), (30, 47, 3)]),
        ("fun > 400", [(None, 47, 0)]),
        ("fun > 40 and count(x) by * > 50", [(None, 47, 0)]),
        ("fun > 400 and count(x) by * > 2", [(None, 47, 0)]),
        (
            "fun > 40 and count(x) by * > 2",
            [(10, 47, 3), (20, 47, 3), (30, 47, 3)],
        ),
        ("fun > 40 and x > 1000", [(None, 47, 0)]),
    ],
)
def test_a_stored_scalar_beside_a_total_condition(where, expected):
    _same(GATED, f"where {where} select x, fun, count(x) by * as n;", expected)


@pytest.mark.parametrize("where", ["fun > 400", "fun > 400 and x > 10"])
def test_a_failed_stored_gate_keeps_no_row_of_a_body(where):
    rows = _run(
        GATED,
        f"with r as where {where} select x, fun, count(x) by * as n;"
        " select r.x, r.fun, r.n;",
    )
    assert all(x is None for x, *_ in rows)


@pytest.mark.parametrize("bound, expected", [(3, [(None, None)]), (2, [(2, 2)])])
def test_a_one_row_body_column_is_a_key_of_its_reader(bound, expected):
    query = (
        "rowset s <- select count(z) as o0; "
        f"where max(s.o0) by * >= {bound} select s.o0, avg(s.o0) by * as p;"
    )
    _same(KEYED, query, expected)


@pytest.mark.parametrize(
    "shown, value",
    [("x is null", True), ("coalesce(x, 7)", 7), ("x + 1", None)],
)
def test_a_value_of_a_shown_column_is_no_key(shown: str, value: object):
    query = (
        f"where x > 100 select x, {shown} as b, sum(x) as a, count(x) + 1 as c, "
        "count(x) by * as t;"
    )
    _same(KEYED, query, [(None, value, None, 1, 0)])


@pytest.mark.parametrize("having", ["", " having c < 10", " having c / (c - 1) < 10"])
def test_a_value_over_a_count_beside_a_window_is_no_key(having: str):
    query = (
        "where x > 100 select x, z, rank x over z as r, count(id) + 1 as c, "
        f"count(x) by * as t{having};"
    )
    expected = [] if "/" in having else [(None, None, None, 1, 0)]
    _same(KEYED, query, expected)


def test_sibling_totals_of_one_input_share_a_cte():
    query = (
        "with s as select z, count(id) as o; "
        "select sum(s.o) as a, max(s.o) by * as b where s.o > 1;"
    )
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(KEYED)
    assert " JOIN " not in executor.generate_sql(query)[-1]
    _same(KEYED, query, [(2, 2)])


def test_a_reader_filter_drops_a_body_joined_to_a_total():
    query = (
        "with r as select z, x > 15 as big, max(x) by * as m; "
        "with t as select z, count(id) as w; "
        "select r.z, t.w, min(r.m) by * as p,"
        " rank t.w over r.z order by max(r.m) by r.z, t.w asc as q"
        " equal join r.z = t.z where r.m is null;"
    )
    _same(KEYED, query, [(None, None, None, None)])


TAGGED = """
key t int;
property t.g int;
property t.h int;
datasource ts (t: t, g: g, h: h) grain (t)
query '''select * from (values (1, 1, 3), (2, 1, 5), (3, 2, 7)) as v(t, g, h)''';
"""


@pytest.mark.parametrize(
    "where, expected",
    [
        ("t > 10", [(None, None, None, None)]),
        ("t in (t ? g = 9)", [(None, None, None, None)]),
        ("t < 3", [("o", None, 5, 5)]),
        ("t > 0", [("o", None, 6, 7), ("w", None, 7, 7)]),
    ],
)
def test_a_total_shown_beside_a_window_and_a_value_tested_on_it(where, expected):
    query = f"""where {where} select
        case when g = 2 then 'w' else 'o' end as fc,
        count(t) ? max(h) by * >= 8 as v0,
        avg(max(h)) over (order by max(h) desc nulls first) as v2,
        max(h) by * as v3;"""
    _same(TAGGED, query, expected)
