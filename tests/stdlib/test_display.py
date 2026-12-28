from decimal import Decimal

from trilogy import Dialects, Environment
from trilogy.core.models.core import TraitDataType
from trilogy.render import get_dialect_generator


def test_calc_percent():
    duckdb = Dialects.DUCK_DB.default_executor()
    all_results = duckdb.execute_query("""
import std.report;
import std.money;
import std.display;

key order int;
key order_item int;
property order_item.amount numeric::usd;            
datasource orders (
    order:order,
    order_item:order_item,
    amount:amount)
grain (order_item)
query '''
SELECT
    1 AS order,
    1 AS order_item,
    2.0 as amount,
    union all
    select 2 as order,
    2 as order_item,
    2.0 as amount
    union all
    select 3 as order,
    3 as order_item,
    7.0 as amount
    '''
;

SELECT
    order,
    @calc_percent(amount, sum(amount) by *) as percent_of_total,
    @calc_percent(amount, sum(amount) by *, 1) as percent_of_total_rounded
order by
    order asc
    ;
""")

    results = all_results.fetchall()
    assert len(results) == 3
    assert results[0][0] == 1
    assert round(results[0][1], 2) == Decimal("0.18")
    assert round(results[0][2], 2) == Decimal("0.2")
    assert results[1][0] == 2
    assert round(results[1][1], 2) == Decimal("0.18")
    assert round(results[1][2], 2) == Decimal("0.2")
    assert results[2][0] == 3
    assert round(results[2][1], 2) == Decimal("0.64")
    assert round(results[2][2], 2) == Decimal("0.6")
    assert isinstance(
        duckdb.environment.concepts["percent_of_total_rounded"].datatype, TraitDataType
    )
    assert (
        "percent"
        in duckdb.environment.concepts["percent_of_total_rounded"].datatype.traits
    )


def test_calc_percent_keeps_requested_digits():
    executor = Dialects.DUCK_DB.default_executor()
    row = executor.execute_text("""
import std.display;
const a <- 5;
const b <- 11;
select
    @calc_percent(a, b, 2) as two_digits,
    @calc_percent(a, b, 5) as five_digits;
""")[-1].fetchall()[0]
    # 5 / 11 = 0.454545...
    assert row.two_digits == Decimal("0.45")
    assert row.five_digits == Decimal("0.45455")


def test_calc_percent_casts_without_parameters_on_bigquery():
    env = Environment()
    _, statements = env.parse("""
import std.display;
key id int;
datasource t (id) grain (id) address t;
select id, @calc_percent(id, 3, 2) as share;
""")
    renderer = get_dialect_generator(Dialects.BIGQUERY)
    sql = renderer.compile_statement(renderer.generate_queries(env, statements)[-1])
    assert "as NUMERIC)" in sql
    assert "NUMERIC(" not in sql
