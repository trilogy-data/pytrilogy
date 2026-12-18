import pytest

from trilogy import Dialects, Executor, parse
from trilogy.core.enums import Derivation
from trilogy.core.exceptions import DisconnectedConceptsException
from trilogy.core.models.build.factory.factory import Factory
from trilogy.core.models.core import DataType
from trilogy.core.models.environment.environment import Environment
from trilogy.core.statements.author import SelectStatement


def test_rowset(test_environment: Environment, test_executor: Executor):
    test_select = """

    rowset even_orders <- select order_id, store_id where order_id % 2 = 0;
    SELECT
        even_orders.order_id,
        even_orders.store_id
    order by even_orders.order_id asc
    ;"""
    _, _statements = parse(test_select, test_environment)

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    # assert len(results) == 3
    assert results[0] == (2, 1)
    assert results[1] == (4, 2)


def test_rowset_with_addition(test_environment: Environment, test_executor: Executor):
    """The declared subset key is one axis read from the superset side, so the
    odd orders carry their own key beside a NULL store."""
    test_select = """

    rowset even_orders <- select order_id, store_id where (order_id % 2) = 0;
    SELECT
        order_id,
        even_orders.order_id,
        even_orders.store_id
    subset join even_orders.order_id = order_id
    order by order_id asc
    ;"""
    _, _statements = parse(test_select, test_environment)

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert results == [(1, 1, None), (2, 2, 1), (3, 3, None), (4, 4, 2)]


def test_rowset_beside_its_base_key_needs_a_join(
    test_environment: Environment, test_executor: Executor
):
    test_select = """
    rowset even_orders <- select order_id, store_id where (order_id % 2) = 0;
    SELECT
        order_id,
        even_orders.order_id,
        even_orders.store_id
    order by order_id asc
    ;"""
    with pytest.raises(DisconnectedConceptsException) as exc:
        test_executor.execute_text(test_select)
    assert "`subset join even_orders.order_id = order_id`" in str(exc.value)


def test_rowset_with_aggregation(
    test_environment: Environment, test_executor: Executor
):
    factory = Factory(environment=test_environment)
    test_select = """   auto even_order_store_revenue <- sum(even_orders.revenue);
    rowset even_orders <- select order_id, store_id, revenue where (order_id % 2) = 0;
    auto even_order_store_revenue <- sum(even_orders.revenue);
    auto even_order_count <-count(even_orders.order_id);
    SELECT
        even_orders.store_id,
        even_order_count,
        even_order_store_revenue,
    order by 
        even_order_count desc, 
        even_orders.store_id asc
    ;"""

    _, _statements = parse(test_select, test_environment)

    group = factory.build(test_environment.concepts["even_order_store_revenue"])

    assert group.derivation == Derivation.AGGREGATE
    # grain_c_lcl = LooseConceptList(concepts=group.grain.components_copy)
    # assert "even_orders.store_id" in grain_c_lcl.addresses

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    # assert len(results) == 3
    assert results[0] == (1, 1, 10.0)
    assert results[1] == (2, 1, 5.0)


def test_in_select(test_environment: Environment, test_executor: Executor):
    test_select = """
    auto even_stores <- unnest([1,2,3,4]);

    auto filtered <- filter order_id where order_id in even_stores and order_id %2 = 0;

    SELECT
        order_id,
    WHERE
        order_id in filtered
    order by order_id asc
    ;"""
    _, statements = parse(test_select, test_environment)

    select: SelectStatement = statements[-1]
    assert select.where_clause.conditional.existence_arguments, str(
        select.where_clause.conditional.__class__
    ) + str(select.where_clause.conditional)
    assert select.where_clause.existence_arguments

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert len(results) == 2
    assert results[0] == (2,)
    assert results[1] == (4,)


def test_window_clone(test_environment: Environment, test_executor: Executor):
    test_select = """
    auto nums <- unnest([1,2]);

    auto filtered <- lag nums order by nums asc;

    SELECT
        filtered,
        order_id,
    WHERE
        order_id in filtered
    order by filtered asc, order_id asc
    ;"""
    _, _statements = parse(test_select, test_environment)

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert len(results) == 2
    assert results[0] == (1, 1)
    assert results[1] == (None, 1)


def test_window_alt(test_environment: Environment, test_executor: Executor):
    test_select = """
    auto nums <- unnest([1,2]);

    auto filtered <- row_number nums;

    SELECT
        filtered
    where
        filtered = 1
    ;"""
    _, _statements = parse(test_select, test_environment)

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert len(results) == 1
    assert results[0] == (1,)


def test_maps():
    test_executor = Dialects.DUCK_DB.default_executor()
    test_select = """
    const num_map <- {1: 10, 2: 20};

    SELECT
        num_map[1] -> num_map_1
    ;"""

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert len(results) == 1
    assert results[0] == (10,)


def test_map_functions():
    test_executor = Dialects.DUCK_DB.default_executor()
    test_select = """
    const num_map <- {1: 10, 2: 20};

    SELECT
        map_keys(num_map) -> map_keys,
        map_values(num_map) -> map_values
    ;"""

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert len(results) == 1
    assert results[0] == ([1, 2], [10, 20])


def test_anon_agg():
    test_executor = Dialects.DUCK_DB.default_executor()
    test_select = """
    auto nums <- [1,2];

    SELECT
    sum(unnest(nums)+1) -> sum_plus_1
    ;"""

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert len(results) == 1
    assert results[0] == (5,)


def test_map_access():
    test_executor = Dialects.DUCK_DB.default_executor()
    test_select = """
    const num_map <- {1: 10, 2: 30};

    SELECT
        num_map[1] -> num_map_5
    ;"""

    results = test_executor.parse_text(test_select)[-1]
    assert results.local_concepts["local.num_map_5"].datatype == DataType.INTEGER
    assert test_executor.environment.concepts["num_map_5"].datatype == DataType.INTEGER
    results = test_executor.execute_text(test_select)[0]


def test_running_sum():
    test_executor = Dialects.DUCK_DB.default_executor()

    test_select = """
   auto nums <- unnest([1,2,3,4,5,6,7,8,9,10]);

    SELECT
        nums, sum nums order by nums asc -> running_sum
    order by nums asc
    ;"""

    results = test_executor.parse_text(test_select)[-1]
    results = test_executor.execute_text(test_select)[0]
    all_results = list(results.fetchall())
    assert len(all_results) == 10
    assert all_results[-1] == (10, 55)


def test_running_count():
    test_executor = Dialects.DUCK_DB.default_executor()

    test_select = """
   auto nums <- unnest([1,2,3,4,5,6,7,8,9,10]);

    SELECT
        nums, count nums order by nums asc -> running_sum
    order by nums asc
    ;"""

    results = test_executor.parse_text(test_select)[-1]
    results = test_executor.execute_text(test_select)[0]
    all_results = list(results.fetchall())
    assert len(all_results) == 10
    assert all_results[-1] == (10, 10)
