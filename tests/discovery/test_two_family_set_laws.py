"""A WHERE OR'ing one `~` family's atom with the other's, a set among them,
over `LINE_ITEMS` (`formal/Trilogy/NullReject.lean`, "A set feeds no rows").

The reference is the padded line-level join in Python: every line, user 3
(no line) and product 3 (no line), each padded on the other family. A set
`x ? c` is the non-NULL `x` of the rows `c` holds on; the WHERE is three-valued
and keeps the rows it holds on; the select groups them by its keys, a count
counting their lines."""

import itertools
from collections.abc import Callable
from decimal import Decimal

import pytest

from tests.helpers.models import LINE_ITEMS
from trilogy import Dialects, Environment

Row = dict[str, object]
Atom = Callable[[Row], bool | None]

STATE = {1: "ca", 2: "ny", 3: "wa"}
COST = {1: 1.0, 2: 2.0, 3: 3.0}
BASE: list[Row] = [
    {
        "line_id": line,
        "user_id": user,
        "product_id": product,
        "state": STATE.get(user) if user else None,
        "cost": COST.get(product) if product else None,
    }
    for line, user, product in [
        (1, 1, 1),
        (2, 1, 2),
        (3, 2, 1),
        (None, 3, None),
        (None, None, 3),
    ]
]


def _test(column: str, check: Callable[[object], bool]) -> Atom:
    return lambda row: None if row[column] is None else check(row[column])


def _member(column: str, condition: Atom) -> Atom:
    members = {r[column] for r in BASE if condition(r) and r[column] is not None}
    return lambda row: None if row[column] is None else row[column] in members


USER: dict[str, Atom] = {
    "state = 'wa'": _test("state", lambda v: v == "wa"),
    "user_id = 3": _test("user_id", lambda v: v == 3),
    "state in ('ny', 'wa')": _test("state", lambda v: v in ("ny", "wa")),
    "user_id in (user_id ? state = 'wa')": _member(
        "user_id", _test("state", lambda v: v == "wa")
    ),
    "user_id in (user_id ? state != 'ca')": _member(
        "user_id", _test("state", lambda v: v != "ca")
    ),
}
PRODUCT: dict[str, Atom] = {
    "cost > 2.5": _test("cost", lambda v: v > 2.5),
    "product_id = 3": _test("product_id", lambda v: v == 3),
    "product_id in (product_id ? cost > 1.5)": _member(
        "product_id", _test("cost", lambda v: v > 1.5)
    ),
    "product_id in (product_id ? cost > 2.5)": _member(
        "product_id", _test("cost", lambda v: v > 2.5)
    ),
}
SHOWN = [
    ("user_id", "product_id"),
    ("user_id", "product_id", "state"),
    ("user_id", "product_id", "cost"),
]


def _or(a: bool | None, b: bool | None) -> bool | None:
    if a or b:
        return True
    return None if a is None or b is None else False


def _cases() -> list[tuple[str, tuple[str, ...], bool, Atom, Atom]]:
    return [
        (where, shown, count, first, second)
        for (u, uf), (p, pf) in itertools.product(USER.items(), PRODUCT.items())
        for where, first, second in [(f"{u} or {p}", uf, pf), (f"{p} or {u}", pf, uf)]
        for shown, count in itertools.product(SHOWN, (False, True))
    ]


def _expected(shown: tuple[str, ...], count: bool, first: Atom, second: Atom):
    groups: dict[tuple, int] = {}
    for row in BASE:
        if _or(first(row), second(row)):
            key = tuple(row[c] for c in shown)
            groups[key] = groups.get(key, 0) + (row["line_id"] is not None)
    rows = [(*k, n) if count else k for k, n in groups.items()]
    return sorted(rows, key=repr)


CASES = _cases()


@pytest.mark.parametrize(
    "where,shown,count,first,second",
    CASES,
    ids=[f"{', '.join(c[1])}{' n' if c[2] else ''} | {c[0]}" for c in CASES],
)
def test_set_or_across_families(
    where: str, shown: tuple[str, ...], count: bool, first: Atom, second: Atom
):
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(LINE_ITEMS)
    columns = ", ".join(shown) + (", count(line_id) as n" if count else "")
    rows = executor.execute_text(f"select {columns} where {where};")[-1].fetchall()
    got = sorted(
        (tuple(float(v) if isinstance(v, Decimal) else v for v in row) for row in rows),
        key=repr,
    )
    assert got == _expected(shown, count, first, second)


@pytest.mark.parametrize(
    "user", ["state = 'wa'", "user_id in (user_id ? state = 'wa')"]
)
def test_or_across_families_reads_one_stream(user: str):
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(LINE_ITEMS)
    sql = executor.generate_sql(
        "select user_id, product_id, state, count(line_id) as n"
        f" where cost > 2.5 or {user};"
    )[-1]
    assert sql.count(" JOIN ") == 2, sql
