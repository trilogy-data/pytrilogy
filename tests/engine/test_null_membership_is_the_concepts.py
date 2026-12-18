"""`?` on a concept and `?` on a binding say different things.

On the concept, NULL is a member of its domain, by the declaration: a binding
that claims the whole domain holds it, and one that does not binds `~`. On a
binding, some of that table's rows name no member: the concept and its other
bindings stay non-null, and the rows naming none are still one group per key,
from one table or from two.

Every model here validates: the tables hold what the bindings say."""

import pytest

from tests.helpers.rows import sorted_rows
from trilogy import Dialects, Executor
from trilogy.execution.validation.environment import validate_environment

MODEL = """
key customer_id {key_type};
property customer_id.name string;
datasource customers (customer_id: customer_id, name: name)
grain (customer_id)
query '''select 1 as customer_id, 'ann' as name union all select 2, 'bob'{unknown} ''';

key return_id int;
property return_id.returned int;
property return_id.fee int;
datasource returns (
    return_id: return_id, customer_id: {fact}customer_id, returned: returned, fee: fee
)
grain (return_id)
query '''
select 10 as return_id, 1 as customer_id, 5 as returned, 1 as fee union all
select 11, {nobody}, 7, 2 union all
select 12, {nobody}, 8, 3
''';

key payment_id int;
property payment_id.paid int;
datasource payments (payment_id: payment_id, customer_id: {fact}customer_id, paid: paid)
grain (payment_id)
query '''
select 20 as payment_id, 1 as customer_id, 100 as paid union all
select 21, {nobody}, 50
''';
"""

TWO_FACTS = "select customer_id, sum(returned) as r, sum(paid) as p;"
ONE_FACT_TWICE = "select customer_id, sum(returned) as r, sum(fee) as f;"
BY_NAME = "select name, sum(returned) as r;"

# (key type, fact binding): the two worlds the model can describe. No fact
# holds `bob`, so each binds a subset of the customers.
OPTIONAL_ROWS = ("int", "~?")
NULL_MEMBER = ("int?", "~")


def _executor(key_type: str, fact: str) -> Executor:
    """`customers` binds the key completely, so it holds the NULL member
    exactly when the key declares one; the facts name `nobody` as NULL."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(
        MODEL.format(
            key_type=key_type,
            fact=fact,
            unknown=" union all select null, 'unknown'" if key_type == "int?" else "",
            nobody="cast(null as int)",
        )
    )
    validate_environment(executor.environment, exec=executor)
    return executor


def _joins(executor: Executor, query: str) -> list[str]:
    sql = executor.generate_sql(query)[-1]
    return [line.strip() for line in sql.splitlines() if " JOIN " in line]


@pytest.mark.parametrize("world", [OPTIONAL_ROWS, NULL_MEMBER])
def test_null_keyed_rows_are_one_group_across_tables(world: tuple[str, str]):
    rows = sorted_rows(_executor(*world), TWO_FACTS)
    assert (None, 15, 50) in rows and (1, 5, 100) in rows
    assert len([row for row in rows if row[0] is None]) == 1


@pytest.mark.parametrize("world", [OPTIONAL_ROWS, NULL_MEMBER])
def test_null_keyed_rows_are_one_group_within_a_table(world: tuple[str, str]):
    rows = sorted_rows(_executor(*world), ONE_FACT_TWICE)
    assert (None, 15, 5) in rows and (1, 5, 1) in rows
    assert len([row for row in rows if row[0] is None]) == 1


def test_an_optional_binding_does_not_widen_its_concept():
    build = _executor(*OPTIONAL_ROWS).environment.materialize_for_select()
    assert not build.concepts["customer_id"].is_nullable
    assert not build.datasources["customers"].nullable_concepts
    returns = build.datasources["returns"]
    assert [c.address for c in returns.nullable_concepts] == ["local.customer_id"]
    assert [c.address for c in returns.optional_concepts] == ["local.customer_id"]


def test_a_declared_null_is_no_bindings_optional_mark():
    build = _executor(*NULL_MEMBER).environment.materialize_for_select()
    for name in ("customers", "returns"):
        table = build.datasources[name]
        assert [c.address for c in table.nullable_concepts] == ["local.customer_id"]
        assert not table.optional_concepts


def test_rows_naming_nobody_have_no_dimension_row():
    """The dimension holds every customer, so `bob` is a row with no return;
    the returns naming no customer are rows no customer holds. Both kept."""
    executor = _executor(*OPTIONAL_ROWS)
    assert sorted_rows(executor, BY_NAME) == [("ann", 5), ("bob", None), (None, 15)]
    joins = _joins(executor, BY_NAME)
    assert len(joins) == 1 and joins[0].startswith("FULL JOIN"), joins
    assert "is not distinct from" not in joins[0]


def test_the_null_member_joins_its_dimension_row():
    """NULL is a customer here, with a row in the dimension like any other.
    The dimension holds every member the returns name, so it alone is
    preserved, as for a key with no NULL."""
    executor = _executor(*NULL_MEMBER)
    assert sorted_rows(executor, BY_NAME) == [
        ("ann", 5),
        ("bob", None),
        ("unknown", 15),
    ]
    joins = _joins(executor, BY_NAME)
    assert len(joins) == 1 and joins[0].startswith("LEFT OUTER JOIN"), joins
    assert "is not distinct from" in joins[0]


def test_a_non_null_key_joins_its_dimension_plainly():
    executor = _executor(*OPTIONAL_ROWS)
    query = "where name = 'ann' select return_id, returned;"
    joins = _joins(executor, query)
    assert len(joins) == 1 and joins[0].startswith("INNER JOIN"), joins
    assert "is not distinct from" not in joins[0]
