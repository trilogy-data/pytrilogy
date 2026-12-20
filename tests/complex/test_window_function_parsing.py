import pytest
from pytest import raises

from trilogy import Dialects
from trilogy.constants import CONFIG, ParserBackend
from trilogy.core.models.author.functions import Function
from trilogy.core.query_node import get_query_datasources
from trilogy.core.query_processor import process_query
from trilogy.core.statements.author import SelectStatement, WindowItem
from trilogy.dialect.bigquery import BigqueryDialect
from trilogy.parser import parse
from trilogy.parsing.exceptions import ParseError
from trilogy.parsing.v2.lark_backend import parse_lark
from trilogy.parsing.v2.pest_backend import parse_pest

LEGACY_WINDOW_NAMES = [
    "row_number",
    "rank",
    "dense_rank",
    "lag",
    "lead",
    "sum",
    "avg",
    "max",
    "min",
    "count",
]


def test_constant_rank():
    declarations = """
auto bar <- unnest([1,2,3]);
auto fun <- rank 1 by bar desc;
"""
    with raises(ParseError):
        _ = parse(declarations)


def test_rank_by():
    declarations = """
key user_id int metadata(description="the description");
property user_id.display_name string metadata(description="The display name ");
property user_id.country string metadata(description="User provided description");


key post_id int;
metric post_count <-count(post_id);

property user_id.user_country_rank <- rank user_id over country;

property user_id.rank_derived <- 100 + rank user_id over country;

datasource posts (
    user_id: user_id,
    id: post_id
    )
    grain (post_id)
    address `bigquery-public-data.stackoverflow.post_history`
;


datasource users (
    id: user_id,
    display_name: display_name,
    about_me: country,
    )
    grain (user_id)
    address `bigquery-public-data.stackoverflow.users`
;


select
    user_id,
    user_country_rank,
    rank_derived,
    post_count
where 
    user_country_rank<10
limit 100
;


    """
    env, parsed = parse(declarations)
    orig_env = env

    env = env.materialize_for_select()
    select: SelectStatement = parsed[-1]

    assert env.concepts["rank_derived"].keys == {
        env.concepts["user_id"].address,
    }
    assert isinstance(orig_env.concepts["user_country_rank"].lineage, WindowItem)

    get_query_datasources(environment=orig_env, statement=select)
    # raise ValueError

    query = process_query(statement=select, environment=orig_env)
    query.ctes[0]

    generator = BigqueryDialect()
    compiled = generator.compile_statement(query)
    assert "rank() over (partition" in compiled


def test_inline_window():
    declarations = """
const x <- unnest([1,2,3,4]);


select
    x,
    rank x order by x asc -> z,
order by x desc;"""
    exec = Dialects.DUCK_DB.default_executor()
    results = exec.execute_text(declarations)
    select = results[-1].fetchall()
    assert [row.x for row in select] == [4, 3, 2, 1]
    assert [row.z for row in select] == [4, 3, 2, 1]


def test_sql_window_syntax_basic():
    """Test SQL-like window function syntax: rank(field) over (order by field)"""
    declarations = """
const x <- unnest([1,2,3,4]);

select
    x,
    rank(x) over (order by x asc) -> z,
order by x desc;"""
    exec = Dialects.DUCK_DB.default_executor()
    results = exec.execute_text(declarations)
    select = results[-1].fetchall()
    assert [row.x for row in select] == [4, 3, 2, 1]
    assert [row.z for row in select] == [4, 3, 2, 1]


def test_sql_window_syntax_partition():
    """Test SQL-like window with partition by: rank(field) over (partition by x order by y)"""
    declarations = """
key user_id int;
property user_id.country string;
property user_id.score int;
property user_id.country_rank <- rank(user_id) over (partition by country order by score desc);

datasource users (
    id: user_id,
    country: country,
    score: score,
)
grain (user_id)
address memory.users;

select user_id, country, score, country_rank;
"""
    env, _ = parse(declarations)
    assert isinstance(env.concepts["country_rank"].lineage, WindowItem)
    window_item = env.concepts["country_rank"].lineage
    assert len(window_item.over) == 1
    assert window_item.over[0].address == "local.country"
    assert len(window_item.order_by) == 1


def test_sql_window_multi_arg_keys():
    """rank(a, b, c) over (...) — all comma-separated arguments are equal-status
    grain keys; the window concept's keys widen so the planner pulls them
    through gen_window_node's enrichment join. Used by q67 (TPC-DS) when ranking
    ROLLUP output."""
    from trilogy.core.models.author.functions import NumberingWindowItem

    declarations = """
key user_id int;
property user_id.country string;
property user_id.region string;
property user_id.score int;
property user_id.country_rank <-
    rank(user_id, region) over (partition by country order by score desc);

datasource users (
    id: user_id, country: country, region: region, score: score,
)
grain (user_id)
address memory.users;
"""
    env, _ = parse(declarations)
    lineage = env.concepts["country_rank"].lineage
    assert isinstance(lineage, NumberingWindowItem)
    assert [a.address for a in lineage.arguments] == ["local.user_id", "local.region"]
    keys = env.concepts["country_rank"].keys
    assert "local.region" in keys


def test_sql_window_partition_by_expression():
    """PARTITION BY should accept arbitrary expressions (function calls,
    arithmetic, CASE). The parse phase keeps them as raw expressions; the
    build phase materializes them into factory-local concepts."""
    from trilogy.core.models.author.functions import NumberingWindowItem

    declarations = """
key user_id int;
property user_id.country string;
property user_id.region string;
property user_id.score int;
property user_id.expr_rank <- rank(user_id) over (
    partition by upper(country), case when region = 'EU' then 1 else 0 end
    order by score desc
);

datasource users (
    id: user_id,
    country: country,
    region: region,
    score: score,
)
grain (user_id)
address memory.users;

select user_id, country, region, score, expr_rank;
"""
    env, _ = parse(declarations)
    lineage = env.concepts["expr_rank"].lineage
    assert isinstance(lineage, NumberingWindowItem)
    assert len(lineage.over) == 2
    # Items are left as raw expressions at parse time — not pre-materialized
    # into virtual concepts (which would pollute the environment).
    assert isinstance(lineage.over[0], Function)
    assert isinstance(lineage.over[1], Function)
    # SQL generation forces a build pass and exercises materialization.
    sql = Dialects.DUCK_DB.default_executor().generate_sql(declarations)[0]
    assert "expr_rank" in sql


def test_sql_window_lag_with_offset():
    """Test SQL-like lag/lead with offset inside parentheses: lag(field, 2)"""
    from trilogy.core.models.author.functions import NavigationWindowItem

    declarations = """
const x <- unnest([1,2,3,4,5]);

select
    x,
    lag(x, 2) over (order by x asc) -> lagged,
order by x asc;"""
    env, _ = parse(declarations)
    assert "lagged" in [c.split(".")[-1] for c in env.concepts]
    lineage = env.concepts["lagged"].lineage
    assert isinstance(lineage, NavigationWindowItem)
    assert lineage.offset == 2


def test_sql_window_error_missing_field():
    """Test helpful error when window function is called without a field"""
    # Note: The grammar requires an expression inside the parentheses,
    # so rank() without any argument would be a parse error
    # But we can test that a constant still gives a good error
    declarations = """
const x <- unnest([1,2,3]);
auto z <- rank(1) over (order by x asc);
"""
    with raises(ParseError) as exc_info:
        parse(declarations)
    assert (
        "field" in str(exc_info.value).lower()
        or "constant" in str(exc_info.value).lower()
    )


def test_window_rendering_sql_style():
    """Test that window items render in SQL-like style"""
    from trilogy.parsing.render import Renderer

    declarations = """
key user_id int;
property user_id.country string;
property user_id.score int;
property user_id.country_rank <- rank(user_id) over (partition by country order by score desc);
"""
    env, parsed = parse(declarations)
    renderer = Renderer(environment=env)
    rendered = renderer.to_string(parsed[-1])
    # Should use SQL-like syntax
    assert "rank(user_id)" in rendered
    assert "over (" in rendered
    assert "partition by country" in rendered
    assert "order by score desc" in rendered


def test_window_rendering_round_trip():
    """Test that window functions can be parsed, rendered, and re-parsed"""
    declarations = """
key user_id int;
property user_id.country string;
property user_id.score int;
property user_id.country_rank <- rank(user_id) over (partition by country order by score desc);
"""
    from trilogy.parsing.render import Renderer

    env, parsed = parse(declarations)
    renderer = Renderer(environment=env)
    rendered = renderer.to_string(parsed[-1])

    prelude = (
        "key user_id int;\n"
        "property user_id.country string;\n"
        "property user_id.score int;\n"
    )
    env2, _ = parse(prelude + rendered)
    assert "country_rank" in [c.split(".")[-1] for c in env2.concepts]


def test_window_lag_rendering_with_index():
    """Test that lag/lead with index renders correctly"""
    from trilogy.parsing.render import Renderer

    declarations = """
key x int;
property x.lagged <- lag(x, 3) over (order by x asc);
"""
    env, parsed = parse(declarations)
    renderer = Renderer(environment=env)
    rendered = renderer.to_string(parsed[-1])
    assert "lag(x, 3)" in rendered
    assert "order by x asc" in rendered


def test_window_to_aggregate_optimization():
    """Window functions without ORDER BY should be converted to aggregates."""
    from trilogy.core.models.author.functions import AggregateWrapper

    # Use legacy syntax: sum field over partition_field
    declarations = """
key user_id int;
property user_id.country string;
property user_id.score int;
# This should become an aggregate (no order by) - use auto since it's now a metric
auto country_total <- sum score over country;
# This should remain a window function (has order by)
property user_id.running_total <- sum score over country order by user_id asc;
"""
    env, _ = parse(declarations)

    # Without ORDER BY -> converted to AggregateWrapper (and becomes a metric)
    country_total = env.concepts["country_total"]
    assert isinstance(
        country_total.lineage, AggregateWrapper
    ), f"Expected AggregateWrapper but got {type(country_total.lineage)}"
    assert len(country_total.lineage.by) == 1
    assert country_total.lineage.by[0].address == "local.country"

    # With ORDER BY -> remains as WindowItem (stays as property)
    running_total = env.concepts["running_total"]
    assert isinstance(
        running_total.lineage, WindowItem
    ), f"Expected WindowItem but got {type(running_total.lineage)}"


def test_window_to_aggregate_execution():
    """Verify that converted window functions execute correctly."""
    from trilogy.core.models.author.functions import AggregateWrapper

    declarations = """
key id int;
key category string;
property id.value int;

datasource data (
    id: id,
    category: category,
    value: value,
)
grain (id)
address memory.test_data;

# Window without order by - converted to aggregate internally
auto category_sum <- sum value over category;

select id, category, value, category_sum
order by id asc;
"""
    exec = Dialects.DUCK_DB.default_executor()
    # Create test data
    exec.execute_raw_sql("""
        CREATE TABLE test_data AS SELECT * FROM (VALUES
            (1, 'A', 10),
            (2, 'A', 20),
            (3, 'B', 5),
            (4, 'B', 15)
        ) AS t(id, category, value)
    """)

    # Verify the optimization occurred
    env = exec.environment
    exec.parse_text(declarations.split("select")[0])
    assert isinstance(env.concepts["category_sum"].lineage, AggregateWrapper)

    results = exec.execute_text(declarations)
    rows = results[-1].fetchall()

    # Check that category sums are correct
    # A: 10 + 20 = 30, B: 5 + 15 = 20
    for row in rows:
        if row.category == "A":
            assert row.category_sum == 30
        else:
            assert row.category_sum == 20


def test_window_self_keyed_no_recursion() -> None:
    """Regression for q57: a `rank()` window concept is keyed by itself
    (concept.keys == {concept.address}). resolve_window_parent_concepts used
    to feed `concept.keys` back as parent concepts, so source_concepts kept
    re-dispatching to _generate_window_node on the same concept and the
    planner ran out of stack.

    Trigger: rank() + lag()/lead() over an aggregate-auto in the same
    SELECT, with HAVING referencing an aggregate-auto. Shape mirrors TPC-DS q57.
    """
    exec = Dialects.DUCK_DB.default_executor()
    model = """
key sold_date.id int;
property sold_date.id.year int;
property sold_date.id.month_of_year int;
property sold_date.id.month_seq int;
datasource dates (
    id: sold_date.id, year: sold_date.year,
    month: sold_date.month_of_year, mseq: sold_date.month_seq,
) grain (sold_date.id) address dates;

key item.id int;
property item.id.category string;
property item.id.brand_name string;
datasource items (
    id: item.id, cat: item.category, brand: item.brand_name,
) grain (item.id) address items;

key call_center.id int;
property call_center.id.name string;
datasource call_centers (
    id: call_center.id, name: call_center.name,
) grain (call_center.id) address call_centers;

key order_number int;
property <order_number, item.id>.ext_sales_price float;
datasource sales (
    order_number: order_number, item_id: item.id,
    sold_date_id: sold_date.id, call_center_id: call_center.id,
    ext_sales_price: ext_sales_price,
) grain (item.id, order_number) address sales;

auto monthly_total <- sum(ext_sales_price ?
    (sold_date.year = 1999)
    or (sold_date.year = 1998 and sold_date.month_of_year = 12)
    or (sold_date.year = 2000 and sold_date.month_of_year = 1)
) by item.category, item.brand_name, call_center.name,
     sold_date.year, sold_date.month_of_year, sold_date.month_seq;
auto avg_monthly_overall <- avg(monthly_total) by item.category, item.brand_name, call_center.name;
auto seq_num <- rank() over (partition by item.category, item.brand_name, call_center.name order by sold_date.year asc, sold_date.month_of_year asc);
auto rel_deviation <- abs(monthly_total - avg_monthly_overall) / avg_monthly_overall;
"""
    query = """
select
    item.category, item.brand_name, call_center.name as call_center_name,
    sold_date.year, sold_date.month_of_year,
    avg_monthly_overall as avg_monthly_sales,
    monthly_total, seq_num,
    --rel_deviation,
    lag(monthly_total, 1) over (partition by item.category, item.brand_name, call_center.name order by sold_date.year asc, sold_date.month_of_year asc) as prior_month_total,
    lead(monthly_total, 1) over (partition by item.category, item.brand_name, call_center.name order by sold_date.year asc, sold_date.month_of_year asc) as next_month_total
having
    sold_date.year = 1999
    and avg_monthly_overall > 0
    and rel_deviation > 0.1
order by item.category asc
limit 100;
"""
    exec.parse_text(model)
    sqls = exec.generate_sql(query)
    assert len(sqls) == 1


def test_window_with_derived_key_no_recursion() -> None:
    """Regression: a window concept ordered by a BASIC-derived key used to be
    included as a grain key by concept_is_relevant, which made gen_enrichment_node
    re-request the window concept and recurse forever."""
    exec = Dialects.DUCK_DB.default_executor()
    model = """
key id int;
key start_time datetime;
auto year <- year(start_time);

datasource trips (
    id: id,
    start_time: start_time,
)
grain (id, start_time)
address trips_tbl;
"""
    query = """
select year, count(start_time) -> yearly_trips order by year asc;
auto lagging_yearly_trips <- lag yearly_trips by year asc;
auto diff <- yearly_trips - lagging_yearly_trips;
select year, diff order by year asc;
"""
    exec.parse_text(model)
    sqls = exec.generate_sql(query)
    assert len(sqls) == 2


@pytest.mark.parametrize("backend", [parse_lark, parse_pest])
@pytest.mark.parametrize("name", LEGACY_WINDOW_NAMES)
def test_legacy_window_name_as_concept_alias(backend, name) -> None:
    """A concept sharing a legacy window function name must still alias:
    `select count as n` is a reference + alias, not a window over a concept
    named `as`."""
    backend(f"key x int;\nauto {name} <- max(x);\nselect {name} as n;")


@pytest.mark.parametrize("backend", [parse_lark, parse_pest])
@pytest.mark.parametrize(
    "select",
    [
        "select count -> n;",
        "select count ;",
        "select count , x;",
        "select count\n as n;",
        "select cast(count as int) as n;",
    ],
)
def test_legacy_window_name_concept_boundaries(backend, select) -> None:
    backend(f"key x int;\nauto count <- count(x);\n{select}")


@pytest.mark.parametrize("backend", [parse_lark, parse_pest])
@pytest.mark.parametrize(
    "select",
    [
        "select count x as n;",
        "select rank 2 x over g as n;",
        "select lag 1 x by g desc as n;",
        "select row_number x over g order by x desc as n;",
    ],
)
def test_legacy_window_syntax_still_parses(backend, select) -> None:
    backend(f"key x int;\nkey g int;\n{select}")


def test_legacy_window_name_concept_execution() -> None:
    exec = Dialects.DUCK_DB.default_executor()
    rows = exec.execute_query("""
key id int;
datasource flights (
    id: id
)
grain (id)
query '''select * from (values (1),(2),(3)) as t(id)''';

auto count <- count(id);

select count as number_of_flights;
""").fetchall()
    assert rows == [(3,)]


SPACED_CALL_FIXTURE = """
key id int;
property id.x int;
property id.g string;
datasource t (id:id, x:x, g:g) grain (id)
query '''select 1 id, 10 x, 'a' g union all select 2, 20, 'a' union all select 3, 5, 'b' ''';
"""


@pytest.mark.parametrize("backend", [ParserBackend.LARK, ParserBackend.PEST])
@pytest.mark.parametrize(
    "expr, expected",
    [
        ("sum (x)", [("a", 30), ("b", 5)]),
        ("sum\n(x)", [("a", 30), ("b", 5)]),
        ("avg (x)", [("a", 15.0), ("b", 5.0)]),
        ("max (x)", [("a", 20), ("b", 5)]),
        ("min\t(x)", [("a", 10), ("b", 5)]),
        ("count (id)", [("a", 2), ("b", 1)]),
        ("count (distinct x)", [("a", 2), ("b", 1)]),
        ("sum (x) by g", [("a", 30), ("b", 5)]),
        ("sum (x) over (partition by g)", [("a", 30), ("b", 5)]),
        ("sum x over g", [("a", 30), ("b", 5)]),
    ],
)
def test_space_before_paren_is_a_call(
    backend: ParserBackend, expr: str, expected: list
) -> None:
    prior = CONFIG.parser_backend
    CONFIG.parser_backend = backend
    try:
        exec = Dialects.DUCK_DB.default_executor()
        rows = exec.execute_text(
            f"{SPACED_CALL_FIXTURE}select g, {expr} as s order by g asc;"
        )[-1].fetchall()
    finally:
        CONFIG.parser_backend = prior
    assert [tuple(r) for r in rows] == expected


ROW_NUMBER_MODEL = """
key id int;
property id.cat string;
property id.val int;
datasource d (id, cat, val) grain (id) query '''
select 1 id, 'a' cat, 5 val union all select 2, 'a', 5
union all select 3, 'b', 5 union all select 4, 'b', 7 union all select 5, 'a', 1
''';
"""


@pytest.mark.parametrize(
    "fields,window,order,expected",
    [
        (
            "id, cat, val",
            "row_number() over (order by id asc)",
            "id asc",
            [(1, "a", 5, 1), (2, "a", 5, 2), (3, "b", 5, 3), (4, "b", 7, 4)]
            + [(5, "a", 1, 5)],
        ),
        (
            "id",
            "row_number id order by id desc",
            "id asc",
            [(1, 5), (2, 4), (3, 3), (4, 2), (5, 1)],
        ),
        (
            "id, cat",
            "ROW_NUMBER() over (partition by cat order by id desc)",
            "id asc",
            [(1, "a", 3), (2, "a", 2), (3, "b", 2), (4, "b", 1), (5, "a", 1)],
        ),
        (
            "cat, val",
            "row_number() over (order by cat asc, val asc)",
            "rn asc",
            [("a", 1, 1), ("a", 5, 2), ("b", 5, 3), ("b", 7, 4)],
        ),
        (
            "cat, sum(val) as total",
            "row_number() over (order by sum(val) desc)",
            "rn asc",
            [("b", 12, 1), ("a", 11, 2)],
        ),
    ],
)
@pytest.mark.parametrize("backend", list(ParserBackend))
def test_row_number_numbers_the_output_rows(
    fields: str, window: str, order: str, expected: list[tuple], backend: ParserBackend
) -> None:
    query = f"select {fields}, {window} as rn order by {order};"
    prior = CONFIG.parser_backend
    CONFIG.parser_backend = backend
    try:
        rows = (
            Dialects.DUCK_DB.default_executor()
            .execute_text(ROW_NUMBER_MODEL + query)[-1]
            .fetchall()
        )
    finally:
        CONFIG.parser_backend = prior
    assert [tuple(r) for r in rows] == expected
