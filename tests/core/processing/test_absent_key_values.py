import pytest

from trilogy import Dialects

MODEL = """
key line_id int;
property line_id.qty int;
key supplier_id int;
property supplier_id.weight int;

datasource lines (line_id, supplier_id: ?supplier_id, qty) grain (line_id)
query '''select * from (values (1, 7, 5), (2, 7, 5), (3, 8, 5), (4, null, 5))
t(line_id, supplier_id, qty)''';
datasource suppliers (supplier_id: ~supplier_id, weight: ?weight) grain (supplier_id)
query '''select * from (values (7, 10), (8, null)) t(supplier_id, weight)''';
"""


@pytest.mark.parametrize(
    "aggregate,expected,tested",
    [
        ("sum(coalesce(weight, 1))", 11, True),
        ("sum(case when weight is null then 1 else 0 end)", 1, True),
        ("count(case when weight is null then 0 else 1 end)", 2, True),
        ("min(case when weight is not null then weight else 0 end)", 0, True),
        ("sum(case when weight in (10, 11) then 0 else 3 end)", 3, True),
        ("sum(case when weight is not null then 1 else 0 end)", 1, False),
        ("sum(case when weight > 3 then 1 else 0 end)", 1, False),
        (
            "sum(case when weight > 3 and weight is null then 1 else 0 end)",
            0,
            False,
        ),
        (
            "sum(case when weight > 3 or weight is not null then 1 else 0 end)",
            1,
            False,
        ),
        ("sum(coalesce(weight, 0))", 10, False),
        ("sum(weight)", 10, False),
    ],
)
def test_only_a_row_that_adds_something_is_tested(
    aggregate: str, expected: int, tested: bool
) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    query = f"where qty = 5 select {aggregate} as v;"
    sql = executor.generate_sql(query)[-1]
    assert executor.execute_text(query)[-1].fetchall()[0][-1] == expected, sql
    assert ('"supplier_id" is not null' in sql) is tested, sql
