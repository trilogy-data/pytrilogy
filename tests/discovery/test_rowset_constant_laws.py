"""`formal/Trilogy/Rowsets.lean` (`constant_column_is_one_row`,
`having_keeps_rows`): a rowset whose body selects a constant, read back. The
rowsets oracle family wraps generated selects and writes no constant column,
so this suite crosses constant bodies with the WHEREs, tails and reads that
broke them (0.3.562).

Semantics: the body holds one row per distinct tuple of its keys among the
rows its WHERE kept (one row when it has no key and kept any, none when it kept
none, but one when it has no key and an aggregate, which is over the rows
kept), then its HAVING and `limit`; a constant column is the same on each. A
read of the rowset is a select over those rows: a select of columns is their
distinct tuples, an aggregate with no `by` reads them all, and is one row over
none."""

import itertools
from collections.abc import Callable
from copy import deepcopy

import pytest

from tests.discovery.test_oracle_rowsets_laws import fresh
from tests.discovery.test_oracle_sweep_laws import ROWS, same_rows

Row = dict
# (text, its keys); `v0` is 1, or 2 where it is `1 + 1`
BODIES: list[tuple[str, tuple[str, ...]]] = [
    ("1 as v0", ()),
    ("1 + 1 as v0, 3 as v1", ()),
    ("1 as v0, city", ("city",)),
    ("1 as v0, species, city", ("species", "city")),
    ("1 as v0, count(tree_id) as n", ()),
]


def _city_count_over(n: int) -> Callable[[list[Row]], list[Row]]:
    def keep(rows: list[Row]) -> list[Row]:
        counts = {
            c: sum(r["city"] == c for r in rows) for c in {r["city"] for r in rows}
        }
        return [r for r in rows if counts[r["city"]] > n]

    return keep


def _total_over(n: int) -> Callable[[list[Row]], list[Row]]:
    return lambda rows: rows if sum(r["height"] or 0 for r in rows) > n else []


WHERES: list[tuple[str, Callable[[list[Row]], list[Row]]]] = [
    ("", lambda rows: rows),
    (" where city = 'Z'", lambda rows: [r for r in rows if r["city"] == "Z"]),
    (" where city = 'A'", lambda rows: [r for r in rows if r["city"] == "A"]),
    (" where height > 4", lambda rows: [r for r in rows if (r["height"] or 0) > 4]),
    (" where count(tree_id) by city > 3", _city_count_over(3)),
    (" where city in (city ? count(tree_id) by city > 3)", _city_count_over(3)),
    (" where sum(height) by * > 100", _total_over(100)),
    (" where sum(height) by * > 10", _total_over(10)),
]
TAILS = ["", " having v0 > 5", " limit 1", " order by v0 asc limit 1"]
READS = [
    "select r.v0;",
    "select r.v0 + 1 as w;",
    "select r.v0 where r.v0 = 1;",
    "select max(r.v0) as m;",
    "select r.v0, count(r.city) as c;",
]


def body_rows(
    keys: tuple[str, ...], kept: list[Row], tail: str, aggregates: bool
) -> list:
    """The body's rows, each its `city` (None where it is no key)."""
    if not kept and (keys or not aggregates):
        return []
    groups = sorted({tuple(r[k] for k in keys) for r in kept}, key=repr) or [()]
    rows = [dict(zip(keys, g)) for g in groups]
    if "having" in tail:
        return []
    if "limit" in tail:
        rows = rows[:1]
    return [r.get("city") for r in rows]


def expected(v0: int, rows: list, read: str) -> list[tuple]:
    """The read over the body's rows, each its `city` (None where no key)."""
    if not rows:
        return [(None,)] if read.startswith("select max") else []
    if read == "select r.v0;":
        return [(v0,)]
    if read.startswith("select r.v0 + 1"):
        return [(v0 + 1,)]
    if read.startswith("select r.v0 where"):
        return [(v0,)] if v0 == 1 else []
    if read.startswith("select max"):
        return [(v0,)]
    return [(v0, len({c for c in rows if c is not None}))]


def cases():
    for (text, keys), (where, keep), tail, read in itertools.product(
        BODIES, WHERES, TAILS, READS
    ):
        if "count(r.city)" in read and "city" not in keys:
            continue
        query = f"with r as select {text}{where}{tail}; {read}"
        v0 = 2 if text.startswith("1 + 1") else 1
        rows = body_rows(keys, keep(ROWS), tail, "count(" in text)
        yield pytest.param(query, expected(v0, rows, read), id=query)


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, rows", list(cases()))
def test_constant_rowset_read_back(model: str, query: str, rows: list[tuple]):
    ex, pristine = fresh(model)
    ex.environment = deepcopy(pristine)
    sql = ex.generate_sql(query)[-1]
    assert same_rows(ex.execute_raw_sql(sql).fetchall(), rows), sql
