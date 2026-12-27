import pytest

from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects
from trilogy.constants import CONFIG

HEIGHT = "select city, sum(height) as v0 where v0 > {bar};"


def _run(query: str, setup: str = BASE) -> tuple[str, list[tuple]]:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(setup)
    sql = exec.generate_sql(query)[-1]
    rows = [tuple(r) for r in exec.execute_raw_sql(sql).fetchall()]
    return sql, sorted(rows, key=str)


def _keyed_joins(sql: str) -> int:
    return sql.count(" JOIN ") - sql.count(" on 1=1")


@pytest.fixture
def without_reuse(monkeypatch):
    monkeypatch.setattr(CONFIG.optimizations, "reuse_grouping", False)


def _rows_without_reuse(query: str, setup: str = BASE) -> list[tuple]:
    CONFIG.optimizations.reuse_grouping = False
    try:
        return _run(query, setup)[1]
    finally:
        CONFIG.optimizations.reuse_grouping = True


@pytest.mark.parametrize("setup", [BASE, BASE + SUMMARY], ids=["base", "summary"])
@pytest.mark.parametrize(
    "query",
    [
        HEIGHT.format(bar=5),
        "select city, sum(height) as v0, count(tree_id) as v1 where v0 > 5;",
        "select city, sum(height) + 1 as v0 where v0 > 5;",
        "select city, sum(height) as v0 where v0 > 0.5 * sum(height) by *;",
    ],
)
def test_gate_and_output_read_one_grouping(query: str, setup: str):
    sql, rows = _run(query, setup)
    assert rows == _rows_without_reuse(query, setup)
    assert _keyed_joins(sql) == 0


def test_without_the_rule_the_gate_joins_back(without_reuse):
    assert _keyed_joins(_run(HEIGHT.format(bar=5))[0]) == 1


@pytest.mark.parametrize(
    "query",
    [
        # one of the grouping's aggregates reads another
        (
            "select tree_form, sum(height) as v0, "
            "count(sum(height) by city, tree_form) as v1 where v1 > 8;"
        ),
        # a set of the WHERE reads the tested grouping
        (
            "select city, max(height) as v0 where count(tree_id) by city != 2 "
            "and city in (city ? min(height) by city - max(height) by city = 1);"
        ),
        # an aggregate at the same grain reads the shown one
        (
            "select tree_form, sum(height) as v0, sum(min(height) by tree_form) as v1 "
            "where count_distinct(tag) by tree_form < 2;"
        ),
        # a total stands where the WHERE drops its one group
        "select sum(height) as v0 where max(height) by * < 0;",
    ],
)
def test_groupings_that_read_different_rows(query: str):
    assert _run(query)[1] == _rows_without_reuse(query)


def test_a_grouped_scan_is_joined_to_no_projection_of_itself():
    sql, rows = _run(
        "select city, species, count(min(height) by city, species, tree_form) as v0, "
        "bool_or(tall) as v1 where city in ('B');"
    )
    assert rows == [("B", "Acer", 1, True), ("B", "Tilia", 1, False)]
    assert _keyed_joins(sql) == 0


@pytest.mark.parametrize(
    "query",
    [
        # a row test beside the gate splits the groups
        "select city, sum(height) as v0 where v0 > 5 and height > 2;",
        # the gate's groups are coarser than the output's
        "select city, species, sum(height) as v0 where sum(height) by city > 5;",
        # and finer
        "select city, sum(height) as v0 where sum(height) by city, species > 5;",
    ],
)
def test_other_rows_or_groups_are_not_reused(query: str):
    assert _run(query)[1] == _rows_without_reuse(query)


def test_aggregate_testing_another_relation_stays():
    query = (
        "select tree_form, min(height) as v0,"
        " max(height ? count(tree_id) by * - min(height) by tree_form > 2) as v2;"
    )
    assert _run(query, BASE + SUMMARY)[1] == _rows_without_reuse(query, BASE + SUMMARY)


def test_projection_joined_to_its_source_is_dropped(monkeypatch):
    query = (
        "select city, species, max(sum(height) by city, species) as v0 where v0 > 5;"
    )
    sql, rows = _run(query)
    monkeypatch.setattr(CONFIG.optimizations, "drop_projection_join", False)
    joined, expected = _run(query)
    assert rows == expected
    assert (_keyed_joins(sql), _keyed_joins(joined)) == (0, 1)


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where sum(height) by * > 1000 select sum(height) by * as v;", [(None,)]),
        ("where sum(height) by * > 1000 select count(height) by * as v;", [(0,)]),
    ],
)
def test_a_failed_gate_keeps_the_keyless_row(query: str, expected):
    assert _run(query)[1] == expected


@pytest.mark.parametrize(
    "query,joins",
    [
        # the rows a scalar reads are the ones its aggregate groups
        (
            (
                "select species, (max(height) by city, species) - height as v0 "
                "where count_distinct(tag) by species < 2;"
            ),
            2,
        ),
        # one window beside it already holds the gated rows
        (
            (
                "select species, (max(height) by city, species) - height as v0, "
                "(rank tree_id over city order by tree_id asc) + 1 as v1 where v1 < 3;"
            ),
            4,
        ),
        # the aggregate's key decides the gate
        (
            (
                "select species, (sum(height) by species) - height as v0 "
                "where not (avg(height) by tree_form > 1);"
            ),
            3,
        ),
    ],
)
def test_a_scalar_beside_its_aggregate_joins_the_gate_once(query: str, joins: int):
    assert _keyed_joins(_run(query)[0]) <= joins


@pytest.mark.parametrize(
    "query,joins",
    [
        # what the rows read of the gate's grouping, they carry from there
        (
            (
                "select species, tree_form, count(tree_id) by tree_form as v0, "
                "count_distinct(tag) by species + 1 as v1 where v0 < 5;"
            ),
            2,
        ),
        # a window passes the key it pairs on through
        (
            (
                "select tree_id, rank tree_id over city order by tree_id asc as v0, "
                "count(tree_id) by city as v1 where v1 = 6;"
            ),
            1,
        ),
    ],
)
def test_consumers_of_gated_rows_share_the_grouping(query: str, joins: int):
    sql, rows = _run(query)
    assert rows == _rows_without_reuse(query)
    assert _keyed_joins(sql) <= joins


def test_a_gate_finer_than_the_shown_key_regroups():
    query = (
        "select species, count(tree_id) by species as v0, max(height) by city as v1 "
        "where count(tree_id) by city, species > 1;"
    )
    assert _run(query)[1] == _rows_without_reuse(query)


def test_a_join_is_not_hoisted_into_what_it_reads():
    query = (
        "select species, bool_and(tall) as v0, count(fun) by * as v1 where "
        "((avg(height) by city, species = 2 and other > fun) and tree_form is null);"
    )
    setup = BASE + """
property <*>.fun int; property <*>.other int;
root datasource scalars (fun: fun) query '''select 47 as fun''';
root datasource others (other: other) query '''select 3 as other''';
"""
    assert _run(query, setup)[1] == [(None, None, 0)]


@pytest.mark.parametrize(
    "query",
    [
        # the rows' distinct count needs the scan, gate and joins the total does
        (
            "select tree_form, max(height) by * as v0, "
            "count_distinct(tag) by tree_form as v1, sum(height) as v2 "
            "where min(height) by city, species - min(height) by tree_form > 0 "
            "and count(tree_id) by * = 6;"
        ),
        # the total needs the join the rows' summary would repeat
        (
            "select city, tree_form, count(tree_id) as v0, "
            "count_distinct(tag) by * as v1 where tree_form is null;"
        ),
    ],
)
def test_no_summary_is_read_beside_a_scan_that_answers_it(query: str):
    sql, rows = _run(query, BASE + SUMMARY)
    unstored, expected = _run(query, BASE)
    assert rows == expected
    assert _keyed_joins(sql) <= _keyed_joins(unstored)
