import pytest

from trilogy import Dialects, Environment
from trilogy.core.models.build.factory.member_rows import shows_value_of

MODEL = """
key line_id int;
key supplier_id int;
property line_id.qty int;
property supplier_id.weight int?;
auto v <- coalesce(weight, 1);
auto doubled <- weight + weight;
auto scaled <- coalesce(weight, 1) * qty;
auto per_supplier <- sum(qty) by supplier_id;
auto padded <- coalesce(per_supplier, 0);
datasource suppliers (supplier_id, weight) grain (supplier_id)
query '''select * from (values (7, 10), (8, null)) t(supplier_id, weight)''';
datasource lines (line_id, qty, supplier_id: ?supplier_id) grain (line_id)
query '''select * from (values (1, 5, 7), (2, 5, 8), (3, 5, null))
t(line_id, qty, supplier_id)''';
"""


@pytest.mark.parametrize(
    "name,shown",
    [
        ("v", True),
        ("doubled", True),
        ("scaled", False),
        ("padded", False),
        ("weight", False),
        ("missing", False),
    ],
)
def test_a_value_of_the_key_alone_is_shown(name: str, shown: bool) -> None:
    environment = Environment()
    environment.parse(MODEL)
    assert shows_value_of(f"local.{name}", "local.supplier_id", environment) is shown


def test_a_default_over_an_aggregate_is_left_as_written() -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL)
    sql = executor.generate_sql("select supplier_id, sum(padded) as m;")[-1]
    assert "is not null THEN" not in sql, sql
    rows = executor.execute_text(
        "select supplier_id, sum(padded) as m order by supplier_id asc nulls last;"
    )[-1].fetchall()
    assert [tuple(r) for r in rows] == [(7, 5), (8, 5), (None, 5)]
