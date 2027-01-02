import pytest

from trilogy import Dialects, Environment
from trilogy.core.models.build.conditions import BuildParenthetical
from trilogy.core.models.build.factory.member_rows import shows_value_of
from trilogy.core.models.build.null_reads import (
    _expr_absorbs_null,
    absorbs_null,
    null_sensitive,
    takes_a_default,
)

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


NULL_READS = """
key id int;
property id.a int?;
property id.b int?;
auto plain <- a + b;
auto wrapped <- (coalesce(a, 1)) + 1;
auto matched <- case a when 1 then coalesce(b, 0) end;
auto tested <- case when a is null then 1 end;
auto compared <- case when a > coalesce(b, 0) then 1 end;
auto summed <- sum(coalesce(a, 0)) by id;
auto twice <- plain + plain;
auto both <- case when (a > 1 and coalesce(b, 0) > 1) then 1 end;
auto grouped <- (coalesce(a, 1));
datasource rows (id, a, b) grain (id)
query '''select 1 as id, 1 as a, 1 as b''';
"""


@pytest.mark.parametrize(
    "name,sensitive,absorbs",
    [
        ("plain", False, False),
        ("wrapped", True, True),
        ("matched", True, False),
        ("tested", True, False),
        ("compared", True, False),
        ("summed", True, False),
        ("twice", False, False),
        ("both", True, False),
        ("grouped", True, True),
        ("a", False, False),
    ],
)
def test_null_reads_of_each_expression_shape(
    name: str, sensitive: bool, absorbs: bool
) -> None:
    environment = Environment()
    environment.parse(NULL_READS)
    concept = environment.materialize_for_select().concepts[f"local.{name}"]
    assert null_sensitive(concept) is sensitive
    assert absorbs_null(concept) is absorbs
    assert takes_a_default(concept) is (sensitive and name != "summed")


def test_no_concept_reads_no_null() -> None:
    assert not null_sensitive(None)
    assert not absorbs_null(None)


def test_a_parenthesised_default_absorbs_null() -> None:
    environment = Environment()
    environment.parse(NULL_READS)
    concept = environment.materialize_for_select().concepts["local.grouped"]
    assert _expr_absorbs_null(BuildParenthetical(content=concept))
