import pytest

from trilogy import Dialects

MODEL = """
key id int;
property id.city string;
property id.x int;
datasource trees (id: id, city: city, x: x)
grain (id)
query '''select 1 as id, 'a' as city, 3 as x union all select 2, 'b', 5''';
"""


@pytest.mark.parametrize(
    "query,rows",
    [
        ("select city, sum(x) by * as t where x > 9;", [(None, None)]),
        ("select city, sum(x) by * as t having t > 9;", []),
        ("select city, count(1) by * as t where t = 8;", [(None, 0)]),
        ("select city, sum(x) as r, sum(x) by * as t having r > 4;", [("b", 5, 8)]),
    ],
)
def test_a_total_is_read_in_place_of_the_constant(query, rows):
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    sql = executor.generate_sql(query)[-1]
    assert "__preql_internal__one" not in sql, sql
    assert [tuple(r) for r in executor.execute_text(query)[-1].fetchall()] == rows


SUMMARY = """
auto total <- sum(x);
datasource by_city (city: city, total: total)
grain (city)
query '''select 'a' as city, 3 as total union all select 'b', 5''';
"""


def test_a_total_reads_the_summary_beside_rows_that_need_no_records():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL + SUMMARY)
    query = "select city, sum(x) by * as t where city = 'b';"
    sql = executor.generate_sql(query)[-1]
    assert '"trees"' not in sql, sql
    assert [tuple(r) for r in executor.execute_text(query)[-1].fetchall()] == [("b", 5)]


def test_a_total_and_rows_that_scan_the_records_share_one_scan():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    query = "select city, max(x) as top, sum(x) by * as t where x > 3;"
    sql = executor.generate_sql(query)[-1]
    assert sql.count('as "trees"') == 1, sql
    assert [tuple(r) for r in executor.execute_text(query)[-1].fetchall()] == [
        ("b", 5, 5)
    ]
