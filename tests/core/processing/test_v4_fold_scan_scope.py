import pytest

from tests.helpers.planning import Spy
from trilogy import Dialects
from trilogy.core.processing.v4_helper import source_planning, source_search

MODEL = """
key oid int;
key vid int;
key cid int;
property oid.amt int;
property vid.dur int;
property cid.score int;
property cid.tier string;
datasource orders (oid: oid, cid: ~cid, amt: amt) grain (oid) address t_orders;
datasource visits (vid: vid, cid: ~cid, dur: dur) grain (vid) address t_visits;
datasource customers (cid: cid, score: score, tier: tier) grain (cid) address t_customers;
"""

TABLES = """
create table t_orders as select * from (values
    (1, 1, 5), (2, 1, 9), (3, 2, 3), (4, 3, 7), (5, 5, 6)) t(oid, cid, amt);
create table t_visits as select * from (values
    (1, 1, 10), (2, 2, 20), (3, 2, 30), (4, 3, 5), (5, 6, 8)) t(vid, cid, dur);
create table t_customers as select * from (values
    (1, 10, 'a'), (2, 20, 'b'), (3, 20, 'a'),
    (4, 50, 'b'), (5, 70, 'a'), (6, 60, 'b')) t(cid, score, tier);
"""

DERIVED = "auto w <- score * 2; auto v <- score + amt; "


@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "select tier, max(w) -> m, count(oid) -> c;",
            [("a", 140, 4), ("b", 120, 1)],
        ),
        (
            "where count(vid) by cid > 0 select tier, max(w) -> m, count(oid) -> c;",
            [("a", 40, 3), ("b", 120, 1)],
        ),
        (
            "where count(vid) by cid >= 0 select cid, sum(v) -> m, sum(amt) -> a;",
            [
                (1, 34, 14),
                (2, 23, 3),
                (3, 27, 7),
                (4, None, None),
                (5, 76, 6),
                (6, None, None),
            ],
        ),
        (
            "where count(oid) by cid >= 0 select tier, sum(w) -> m, sum(dur) -> d;",
            [("a", 200, 15), ("b", 260, 58)],
        ),
        (
            "where tier in (tier ? score > 60) "
            "select tier, sum(w) -> m, sum(amt) -> a, sum(dur) -> d;",
            [("a", 200, 27, 15)],
        ),
        (
            "where cid in (cid ? amt > 4) select tier, max(w) -> m, count(vid) -> c;",
            [("a", 140, 2)],
        ),
    ],
)
def test_the_fold_asks_the_search_the_build_asks(monkeypatch, query, expected):
    fold, build = (
        Spy(source_search._memoized_search, lambda _, network, __: network.signature())
        for _ in range(2)
    )
    monkeypatch.setattr(source_search, "_memoized_search", fold)
    monkeypatch.setattr(source_planning, "_memoized_search", build)
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_raw_sql(TABLES)
    executor.parse_text(MODEL)
    sql = executor.generate_sql(DERIVED + query)[-1]
    assert fold.seen
    assert set(fold.seen) <= set(build.seen)
    rows = executor.execute_raw_sql(sql).fetchall()
    assert sorted(map(tuple, rows)) == expected
