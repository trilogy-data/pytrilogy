"""`?` on a concept and `?` on a binding say different things.

On the concept, NULL is in its range wherever it is bound. On a binding, some
of that table's rows name no member: the concept and its other bindings stay
non-null, and the rows naming none are still one group per key, from one table
or from two."""

import pytest

from tests.helpers.rows import sorted_rows
from trilogy import Dialects

MODEL = """
key customer_id {key_type};
property customer_id.name string;
datasource customers (customer_id: {dimension}customer_id, name: name)
grain (customer_id)
query '''select 1 as customer_id, 'ann' as name union all select 2, 'bob' ''';

key return_id int;
property return_id.returned int;
property return_id.fee int;
datasource returns (
    return_id: return_id, customer_id: {fact}customer_id, returned: returned, fee: fee
)
grain (return_id)
query '''
select 10 as return_id, 1 as customer_id, 5 as returned, 1 as fee union all
select 11, null, 7, 2 union all
select 12, null, 8, 3
''';

key payment_id int;
property payment_id.paid int;
datasource payments (payment_id: payment_id, customer_id: {fact}customer_id, paid: paid)
grain (payment_id)
query '''
select 20 as payment_id, 1 as customer_id, 100 as paid union all
select 21, null, 50
''';
"""

TWO_FACTS = "select customer_id, sum(returned) as r, sum(paid) as p;"
ONE_FACT_TWICE = "select customer_id, sum(returned) as r, sum(fee) as f;"


def _rows(query: str, key_type: str, fact: str, dimension: str = "") -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(key_type=key_type, fact=fact, dimension=dimension))
    return sorted_rows(executor, query)


@pytest.mark.parametrize(
    "key_type,fact", [("int", "?"), ("int", "~?"), ("int?", "?"), ("int?", "")]
)
def test_rows_naming_no_member_are_one_group_across_tables(key_type: str, fact: str):
    rows = _rows(TWO_FACTS, key_type, fact)
    assert (None, 15, 50) in rows and (1, 5, 100) in rows
    assert len([row for row in rows if row[0] is None]) == 1


@pytest.mark.parametrize("key_type", ["int", "int?"])
def test_one_tables_optional_rows_pair_with_themselves(key_type: str):
    rows = _rows(ONE_FACT_TWICE, key_type, "?")
    assert (None, 15, 5) in rows and (1, 5, 1) in rows
    assert len([row for row in rows if row[0] is None]) == 1


def test_an_optional_binding_does_not_widen_its_concept():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(key_type="int", fact="?", dimension=""))
    build = executor.environment.materialize_for_select()
    assert not build.concepts["customer_id"].is_nullable
    assert not build.datasources["customers"].nullable_concepts
    assert [c.address for c in build.datasources["returns"].nullable_concepts] == [
        "local.customer_id"
    ]


def test_a_non_null_key_joins_its_dimension_plainly():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(key_type="int", fact="?", dimension=""))
    sql = executor.generate_sql("where name = 'ann' select return_id, returned;")[-1]
    joins = [line.strip() for line in sql.splitlines() if " JOIN " in line]
    assert len(joins) == 1 and joins[0].startswith("INNER JOIN"), sql
    assert "is not distinct from" not in sql


DIMENSION_QUERY = "select name, sum(returned) as r;"


def _joins(executor, query: str) -> list[str]:
    sql = executor.generate_sql(query)[-1]
    return [line.strip() for line in sql.splitlines() if " JOIN " in line]


@pytest.mark.parametrize("key_type", ["int", "int?"])
def test_a_declared_null_weakens_no_tables_claim(key_type: str):
    """`bob` has no return. A nullable key lets NULL pair; it does not make
    the dimension a table with rows naming no customer, so the fact's rows
    are still the ones the select is over."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(key_type=key_type, fact="?", dimension=""))
    assert sorted_rows(executor, DIMENSION_QUERY) == [("ann", 5), (None, 15)]
    joins = _joins(executor, DIMENSION_QUERY)
    assert len(joins) == 1 and joins[0].startswith("LEFT OUTER JOIN"), joins
    assert ("is not distinct from" in joins[0]) == (key_type == "int?")


def test_only_a_bindings_own_mark_is_optional():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(key_type="int?", fact="?", dimension=""))
    build = executor.environment.materialize_for_select()
    customers = build.datasources["customers"]
    returns = build.datasources["returns"]
    assert [c.address for c in customers.nullable_concepts] == ["local.customer_id"]
    assert not customers.optional_concepts
    assert [c.address for c in returns.optional_concepts] == ["local.customer_id"]


@pytest.mark.parametrize("key_type", ["int", "int?"])
def test_complete_bindings_hold_every_member_null_included(key_type: str):
    """Both tables bind the key plainly, so each claims the whole domain. A
    declared NULL is a member like any other: the dimension holds it or is
    partial, and the join is INNER either way."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(key_type=key_type, fact="", dimension=""))
    assert sorted_rows(executor, DIMENSION_QUERY) == [("ann", 5)]
    joins = _joins(executor, DIMENSION_QUERY)
    assert len(joins) == 1 and joins[0].startswith("INNER JOIN"), joins
