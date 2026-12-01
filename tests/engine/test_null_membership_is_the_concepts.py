"""NULL is a member of a key only where the concept declares it.

A `?` binding says some of a table's rows name no member. Those rows pair
with the same table's own (one fact aggregated twice), never with another
table's; a concept that declares `?` makes every NULL the one member."""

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
    executor.parse_text(
        MODEL.format(key_type=key_type, fact=fact, dimension=dimension)
    )
    return sorted_rows(executor, query)


@pytest.mark.parametrize("fact", ["?", "~?"])
def test_two_tables_optional_rows_stay_apart(fact: str):
    rows = _rows(TWO_FACTS, "int", fact)
    assert (None, 15, None) in rows and (None, None, 50) in rows
    assert (1, 5, 100) in rows
    assert not any(row[0] is None and None not in row[1:] for row in rows)


@pytest.mark.parametrize("fact", ["?", "~?", "", "~"])
def test_a_declared_null_is_one_member_across_tables(fact: str):
    rows = _rows(TWO_FACTS, "int?", fact)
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
