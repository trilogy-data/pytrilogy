"""A WHERE on a window picks rows by its value over every row; the select then
recalculates the window over the rows kept. A HAVING filters the value shown."""

import pytest

from trilogy import Dialects

MODEL = """
key id int;
property id.v int;
datasource items (id, v) grain (id)
query '''select * from (values (1, 5), (2, 3), (3, 1)) t(id, v)''';
auto rk <- rank(id) over (order by v desc);
"""


@pytest.mark.parametrize(
    "query, expected",
    [
        ("where rk = 2 select id, rk;", [(2, 1)]),
        ("where rk >= 2 select id, rk;", [(2, 1), (3, 2)]),
        ("select id, rk having rk = 2;", [(2, 2)]),
        ("select id, --rk having rk = 2;", [(2,)]),
        ("where id > 1 select id, rk having rk = 1;", [(2, 1)]),
    ],
)
def test_where_recalculates_and_having_does_not(
    query: str, expected: list[tuple[int, ...]]
) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    rows = executor.execute_text(MODEL + query)[-1].fetchall()
    assert sorted(map(tuple, rows)) == expected
