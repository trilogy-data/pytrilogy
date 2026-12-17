from trilogy import Dialects
from trilogy.constants import CONFIG
from trilogy.core.models.build.concept import BuildGrain
from trilogy.core.models.execute.cte import CTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.optimizations.inline_datasource import (
    InlineDatasource,
    _raw_text_column_refs,
)


def test_safe_cases():

    raw = """
key upper_word string;
key lower_word string;
property upper_word.left string;
property lower_word.right string;
          
datasource lefts (
    raw:lower_word,
    upper(lower_word): upper_word,
    left:left 
          )
grain (upper_word)
query '''
select 'abc' raw, 'fun' "left"
union all
select 'def' raw, 'brave' "left"
          ''';
          
datasource rights (
    gaw:lower_word,
    raw( '''upper(gaw)''' ): upper_word,
    right:right
    )
grain (upper_word)
    query '''
select 'abc' gaw, 'monkey' "right"
union all 
select 'def' gaw, 'ant' "right"
          '''; 

select
    upper_word,
    count(left)->left_count,
    count(right)->right_count   
order by upper_word asc;
"""

    executor = Dialects.DUCK_DB.default_executor()
    results = executor.execute_query(raw)

    assert results.fetchall() == [("ABC", 1, 1), ("DEF", 1, 1)]


def test_raw_assignment():
    raw = """
key upper_word string;
key lower_word string;
property upper_word.left string;
property lower_word.right string;
          
datasource rights (
    raw('''haw''') : upper_word,
    raw:lower_word,
    right:right
    )
grain (upper_word)
    query '''
select 'abc' raw, 'monkey' "right"
union all 
select 'def' raw, 'ant' "right"
          '''; 

          select 1 as test;
"""

    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_query(raw)


def test_inline_datasource_respects_cutoff(test_environment):
    env = test_environment.materialize_for_select()
    datasource = env.datasources["products"]
    product_id = env.concepts["product_id"]
    parent = CTE.from_datasource(datasource)
    parent.name = "parent_products"
    child = CTE(
        name="child",
        source=QueryDatasource(
            input_concepts=[product_id],
            output_concepts=[product_id],
            datasources=[parent.source],
            grain=BuildGrain(),
            joins=[],
            source_map={product_id.address: {parent.source}},
        ),
        output_columns=[product_id],
        parent_ctes=[parent],
        grain=BuildGrain(),
        source_map={product_id.address: [parent.name]},
        existence_source_map={},
    )

    original = CONFIG.optimizations.constant_inline_cutoff
    CONFIG.optimizations.constant_inline_cutoff = 0
    try:
        rule = InlineDatasource()
        assert rule.optimize(child, {"parent_products": [child]})[0] is True
        assert rule.optimize(child, {"parent_products": [child]})[0] is False
        assert child.parent_ctes == [parent]
    finally:
        CONFIG.optimizations.constant_inline_cutoff = original


def test_select_literal_is_rendered_in_projection():
    raw = """
key x int;

datasource nums (
    x:x
)
grain (x)
query '''select 1 as x union all select 2 as x''';

where x = 1
select
    x,
    'abc' as label;
"""
    executor = Dialects.DUCK_DB.default_executor()
    query = executor.generate_sql(raw)[-1]

    assert query.count(":label") == 1
    assert 'SELECT\n    :label as "label"\n)' not in query
    assert '    :label as "label"' in query


def test_select_literal_is_rendered_with_aggregate_projection():
    raw = """
key x int;

datasource nums (
    x:x
)
grain (x)
query '''select 1 as x union all select 2 as x''';

auto n <- count(x);

where x is not null
select
    'abc' as label,
    n;
"""
    executor = Dialects.DUCK_DB.default_executor()
    query = executor.generate_sql(raw)[-1]

    assert query.count(":label") == 1
    assert "FULL JOIN" not in query
    assert '    :label as "label"' in query
    assert '    count("nums"."x") as "n"' in query


def test_non_nullable_null_guard_does_not_block_datasource_inlining():
    raw = """
key customer_id int;
property customer_id.name string;
key order_id int;

datasource customers (
    customer_id: customer_id,
    name: name,
)
grain (customer_id)
address customers;

datasource orders (
    order_id: order_id,
    customer_id: ?customer_id,
)
grain (order_id)
address orders;

WHERE customer_id is not null
SELECT
    order_id,
    name;
"""
    query = Dialects.DUCK_DB.default_executor().generate_sql(raw)[-1]

    assert "WITH" not in query
    assert '"customers"."customer_id" is not null' not in query
    assert '"orders"."customer_id" is not null' not in query


def test_raw_text_column_refs_reads_the_columns_a_text_names():
    assert _raw_text_column_refs("SR_RETURN_TIME_SK IS NOT NULL") == {
        "sr_return_time_sk"
    }
    assert _raw_text_column_refs(""""sr_item_sk" = amount""") == {
        "sr_item_sk",
        "amount",
    }
    # The binding's own scope makes these columns of its table whether or not
    # the model declares them, which is how most raw() text is written.
    assert _raw_text_column_refs(
        "cast(event_timestamp as numeric) * 10000 + user_pseudo_id"
    ) == {"event_timestamp", "user_pseudo_id"}


def test_raw_text_column_refs_admits_literals_and_functions():
    assert _raw_text_column_refs("1") == set()
    assert _raw_text_column_refs(" -2.5 ") == set()
    assert _raw_text_column_refs("'a b c'") == set()
    assert _raw_text_column_refs("true") == set()
    assert _raw_text_column_refs("coalesce(amount, 0) > 0") == {"amount"}
    assert _raw_text_column_refs("PARSE_DATE('%Y%m%d', suffix)") == {"suffix"}


def test_raw_text_column_refs_refuses_a_qualified_reference():
    # The qualifier is the scan's alias, which the fold replaces.
    assert _raw_text_column_refs("returns.amount > 0") is None
    assert _raw_text_column_refs('''"returns"."amount"''') is None


def test_raw_text_column_refs_cannot_see_a_keyword_spelled_column():
    # A column named `end` reads as syntax, so it is not collision-checked. The
    # cost is a possible ambiguity error, never a silently wrong reference.
    assert _raw_text_column_refs("end is null") == set()
