import sys
from contextlib import contextmanager

import pytest

from tests.bigquery_support import offline_bigquery_executor
from trilogy import Dialects
from trilogy.constants import CONFIG, ParserBackend, Rendering
from trilogy.core.models.core import ArrayType, DataType, ListWrapper
from trilogy.core.models.environment.environment import Environment
from trilogy.dialect.bigquery import BigqueryDialect


@contextmanager
def _using_backend(backend: ParserBackend):
    prev = CONFIG.parser_backend
    CONFIG.parser_backend = backend
    try:
        yield
    finally:
        CONFIG.parser_backend = prev


UNSUPPORTED_TUPLE = (3, 14)

# FORCE INSTALL sqlalchemy-bigquery (#--ignore-requires-python) to run this test if needed


# bigquery is not supported on 14 yet
@pytest.mark.skipif(
    sys.version_info >= UNSUPPORTED_TUPLE, reason="BigQuery not supported on 3.13"
)
def test_date_diff_rendering():
    environment = Environment()

    _, queries = environment.parse("""

    const today <- current_date();

    select today
    where date_add(current_date() , day, -30) < today;
    """)
    executor = offline_bigquery_executor(environment=environment)
    sql = executor.generate_sql(queries[-1])

    assert "DATE_ADD(current_date(), INTERVAL (-30) day)" in sql[0]


@pytest.mark.gcp_credentials
@pytest.mark.skipif(
    sys.version_info >= UNSUPPORTED_TUPLE, reason="BigQuery not supported on 3.13"
)
def test_readme():
    environment = Environment()

    environment.parse("""

    key name string;
    key gender string;
    key state string;
    key year int;
    property <name, gender, state, year>.yearly_name_count int;

    datasource usa_names(
        name:name,
        number:yearly_name_count,
        year,
        gender,
        state
    )
    grain (name, year, gender, state)
    address `bigquery-public-data.usa_names.usa_1910_2013`;

    """)
    executor = Dialects.BIGQUERY.default_executor(environment=environment)

    results = executor.execute_text("""SELECT
        name,
       sum(yearly_name_count) -> name_count
    WHERE
        name like '%lvis%'
    ORDER BY
        name_count desc
    LIMIT 10;
    """)
    # multiple queries can result from one text batch
    for row in results:
        # get results for first query
        answers = row.fetchall()
        assert len(answers) == 3


@pytest.mark.skipif(
    sys.version_info >= UNSUPPORTED_TUPLE, reason="BigQuery not supported on 3.14"
)
def test_unnest_rendering():
    environment = Environment()
    _, queries = environment.parse("""
key sentences string;

datasource sentences(

    sentences:sentences
    )
query '''
select 'the quick brown fox jumps over the lazy dog' as sentences
union all
select 'the lazy dog jumps over the quick brown fox' as sentences
''';

select sentences, unnest(split(sentences, ' ')) as words;
    """)
    executor = offline_bigquery_executor(environment=environment)
    sql = executor.generate_sql(queries[-1])

    assert "CROSS JOIN unnest(split(" in sql[0], sql[0]


@pytest.mark.skipif(
    sys.version_info >= UNSUPPORTED_TUPLE, reason="BigQuery not supported on 3.13"
)
def test_unnest_constant():
    environment = Environment()
    _, queries = environment.parse("""


const list <- [1,2,3,4];

auto rows <- unnest(list);


select 
    rows;
    
    """)
    executor = offline_bigquery_executor(
        environment=environment, rendering=Rendering(parameters=False)
    )
    sql = executor.generate_sql(queries[-1])

    assert sql[0].strip() == """SELECT
    _unnest_alias as `rows`
FROM
    unnest([1, 2, 3, 4]) as `_unnest_alias`""", sql[0]


@pytest.mark.skipif(
    sys.version_info >= UNSUPPORTED_TUPLE, reason="BigQuery not supported on 3.13"
)
def test_in_with_array():
    """An inlined array constant is a value list, so it splats to the portable
    `in (…)` — `in [1,2,3,4]` is a syntax error on BigQuery, and `in unnest(…)`
    would be a BigQuery-only spelling of something every engine can say."""
    environment = Environment()

    _, queries = environment.parse("""


const list <- [1,2,3,4];

const two <- 2;

where two in list
select
    two;

    """)
    executor = offline_bigquery_executor(
        environment=environment, rendering=Rendering(parameters=False)
    )
    sql = executor.generate_sql(queries[-1])[0]
    listc = environment.concepts["list"]
    assert listc.datatype == ArrayType(type=DataType.INTEGER)
    assert isinstance(listc.lineage.arguments[0], ListWrapper), type(
        listc.lineage.arguments[0]
    )
    assert "in (1,2,3,4)" in sql, sql
    assert "in [" not in sql, sql


@pytest.mark.gcp_credentials
def test_datetime_functions():
    environment = Environment()
    _, queries = environment.parse("""
    const order_id <- 1;
    const order_timestamp <- current_datetime();
    select
        order_id,
        order_timestamp,
        date(order_timestamp) -> order_date,
        datetime(order_timestamp) -> order_timestamp_datetime,
        timestamp(order_timestamp) -> order_timestamp_dos,
        second(order_timestamp) -> order_second,
        minute(order_timestamp) -> order_minute,
        hour(order_timestamp) -> order_hour,
        day(order_timestamp) -> order_day,
        week(order_timestamp) -> order_week,
        month(order_timestamp) -> order_month,
        quarter(order_timestamp) -> order_quarter,
        year(order_timestamp) -> order_year,
        date_trunc(order_timestamp, month) -> order_month_trunc,
        date_add(order_timestamp, month, 1) -> one_month_post_order,
        date_sub(order_timestamp, month, 1) -> one_month_pre_order,
        date_trunc(order_timestamp, day) -> order_day_trunc,
        date_trunc(order_timestamp, year) -> order_year_trunc,
        date_trunc(order_timestamp, hour) -> order_hour_trunc,
        date_trunc(order_timestamp, minute) -> order_minute_trunc,
        date_trunc(order_timestamp, second) -> order_second_trunc,
        date_trunc(order_timestamp, quarter) -> order_quarter_trunc,
        date_trunc(order_timestamp, week) -> order_week_trunc,
        date_part(order_timestamp, month) -> order_month_part,
        date_part(order_timestamp, day) -> order_day_part,
        date_part(order_timestamp, year) -> order_year_part,
        date_part(order_timestamp, hour) -> order_hour_part,
        date_part(order_timestamp, minute) -> order_minute_part,
        date_part(order_timestamp, second) -> order_second_part,
        date_part(order_timestamp, quarter) -> order_quarter_part,
        date_part(order_timestamp, week) -> order_week_part,
        date_part(order_timestamp, day_of_week) -> order_day_of_week_part,
        month_name(order_timestamp) -> order_month_name,
        day_name(order_timestamp) -> order_day_name,
        format_time(order_timestamp, '%Y-%m-%d %H:%M:%S') -> order_timestamp_strftime,
        parse_time(format_time(order_timestamp, '%Y-%m-%d %H:%M:%S'), '%Y-%m-%d %H:%M:%S') -> order_timestamp_parse,
        date_sub(order_timestamp, day, 30) -> thirty_days_ago,
        date_diff(thirty_days_ago, order_timestamp, day) -> date_diff_days
    ;


        """)

    executor = Dialects.BIGQUERY.default_executor(
        environment=environment, rendering=Rendering(parameters=False)
    )

    results = executor.execute_query(queries[-1]).fetchall()
    row = results[0]

    # Basic identity checks
    assert row.order_id == 1

    # date_part extractions should match direct extractions
    assert row.order_second == row.order_second_part
    assert row.order_minute == row.order_minute_part
    assert row.order_hour == row.order_hour_part
    assert row.order_day == row.order_day_part
    assert row.order_week == row.order_week_part
    assert row.order_month == row.order_month_part
    assert row.order_quarter == row.order_quarter_part
    assert row.order_year == row.order_year_part

    # date_trunc should produce valid datetimes with zeroed sub-components
    assert row.order_second_trunc.microsecond == 0
    assert (
        row.order_minute_trunc.second == 0 and row.order_minute_trunc.microsecond == 0
    )
    assert row.order_hour_trunc.minute == 0 and row.order_hour_trunc.second == 0
    assert row.order_day_trunc.hour == 0 and row.order_day_trunc.minute == 0
    assert row.order_month_trunc.day == 1 and row.order_month_trunc.hour == 0
    assert row.order_year_trunc.month == 1 and row.order_year_trunc.day == 1
    assert (
        row.order_quarter_trunc.month in (1, 4, 7, 10)
        and row.order_quarter_trunc.day == 1
    )

    # date_add/date_sub relationships
    assert row.one_month_post_order > row.order_timestamp
    assert row.one_month_pre_order < row.order_timestamp
    assert row.thirty_days_ago < row.order_timestamp

    # date_diff should be 30 days
    assert row.date_diff_days == 30

    # time component ranges
    assert 0 <= row.order_second <= 59
    assert 0 <= row.order_minute <= 59
    assert 0 <= row.order_hour <= 23
    assert 1 <= row.order_day_of_week_part <= 7

    # month_name and day_name should be strings
    assert isinstance(row.order_month_name, str) and len(row.order_month_name) > 0
    assert isinstance(row.order_day_name, str) and len(row.order_day_name) > 0

    # format_time and parse_time round-trip
    assert row.order_timestamp_parse is not None


@pytest.mark.gcp_credentials
def test_date_functions():
    environment = Environment()
    _, queries = environment.parse("""
    const order_id <- 1;
    const order_timestamp <- current_date();
    select
        order_id,
        order_timestamp,
        date(order_timestamp) -> order_date,
        datetime(order_timestamp) -> order_timestamp_datetime,
        timestamp(order_timestamp) -> order_timestamp_dos,
        day(order_timestamp) -> order_day,
        week(order_timestamp) -> order_week,
        month(order_timestamp) -> order_month,
        quarter(order_timestamp) -> order_quarter,
        year(order_timestamp) -> order_year,
        date_trunc(order_timestamp, month) -> order_month_trunc,
        date_add(order_timestamp, month, 1) -> one_month_post_order,
        date_sub(order_timestamp, month, 1) -> one_month_pre_order,
        date_sub(order_timestamp, day, 30) -> one_month_pre_order_days,
        date_trunc(order_timestamp, day) -> order_day_trunc,
        date_trunc(order_timestamp, year) -> order_year_trunc,
        date_trunc(order_timestamp, quarter) -> order_quarter_trunc,
        date_trunc(order_timestamp, week) -> order_week_trunc,
        date_part(order_timestamp, month) -> order_month_part,
        date_part(order_timestamp, day) -> order_day_part,
        date_part(order_timestamp, year) -> order_year_part,
        date_part(order_timestamp, quarter) -> order_quarter_part,
        date_part(order_timestamp, week) -> order_week_part,
        date_part(order_timestamp, day_of_week) -> order_day_of_week_part,
        month_name(order_timestamp) -> order_month_name,
        day_name(order_timestamp) -> order_day_name,
        date_diff(one_month_pre_order_days, order_timestamp, day) -> date_diff_days
    ;
    
    
        """)

    executor = Dialects.BIGQUERY.default_executor(
        environment=environment, rendering=Rendering(parameters=False)
    )

    results = executor.execute_query(queries[-1]).fetchall()
    row = results[0]

    # Basic identity checks
    assert row.order_id == 1
    assert row.order_date == row.order_timestamp

    # date_part extractions should match direct extractions
    assert row.order_day == row.order_day_part
    assert row.order_week == row.order_week_part
    assert row.order_month == row.order_month_part
    assert row.order_quarter == row.order_quarter_part
    assert row.order_year == row.order_year_part

    # date_trunc should produce valid dates
    assert row.order_day_trunc == row.order_timestamp
    assert row.order_month_trunc.day == 1
    assert row.order_year_trunc.month == 1 and row.order_year_trunc.day == 1
    assert (
        row.order_quarter_trunc.month in (1, 4, 7, 10)
        and row.order_quarter_trunc.day == 1
    )

    # date_add/date_sub relationships
    assert row.one_month_post_order > row.order_timestamp
    assert row.one_month_pre_order < row.order_timestamp
    assert row.one_month_pre_order_days < row.order_timestamp

    # date_diff should be 30 days (date_sub by 30 days)
    assert row.date_diff_days == 30

    # day_of_week should be 1-7
    assert 1 <= row.order_day_of_week_part <= 7

    # month_name and day_name should be strings
    assert isinstance(row.order_month_name, str) and len(row.order_month_name) > 0
    assert isinstance(row.order_day_name, str) and len(row.order_day_name) > 0


@pytest.mark.gcp_credentials
def test_string_functions(test_environment):
    environment = Environment()
    _, queries = environment.parse("""
    const category_id <- 1;  
    auto category_name <- 'apple';
    auto test_name <- concat(category_name, '_test');
    auto upper_name <- upper(category_name);
    auto lower_name <- lower(category_name);
    auto substring_name <- substring(category_name, 1, 3);
    auto strpos_name <- strpos(category_name, 'a');
    auto like_name <- like(category_name, 'a%');
    auto like_alt <- category_name like 'a%';
    auto regex_contains <- regexp_contains(category_name, 'a');
    auto regex_substring <- regexp_extract(category_name, 'a');
    auto regex_replace <- regexp_replace(category_name, 'a', 'b');

    select
        category_id,
        test_name,
        upper_name,
        lower_name,
        substring_name,
        strpos_name,
        like_name,
        like_alt,
        regex_contains,
        regex_substring,
        regex_replace,
        hash(category_name, md5) -> hash_md5,
        hash(category_name, sha1) -> hash_sha1,
        hash(category_name, sha256) -> hash_sha256,
        # hash(category_name, sha512) -> hash_sha512
    ;""")
    executor = Dialects.BIGQUERY.default_executor(
        environment=environment, rendering=Rendering(parameters=False)
    )

    executor.execute_query(queries[-1])


@pytest.mark.gcp_credentials
def test_math_functions():
    environment = Environment()
    _, queries = environment.parse("""
    const revenue <- 100.50;
    const order_id <- 1;
    
    
    auto inflated_order_value<- multiply(revenue, 2);
    auto fixed_order_value<- inflated_order_value / 2;
    auto order_add <- revenue + 2;
    auto order_sub <- revenue - 2;
    auto order_nested <- revenue * 2/2;
    auto rounded <- round(revenue + 2.01,2);
    auto rounded_default <- round(revenue + 2.01);
    auto floor <- floor(revenue + 2.01);
    auto ceil <- ceil(revenue + 2.01);
    auto squared <- revenue ** 2;
    auto random <- random(1);
    select
        order_id,
        inflated_order_value,
        order_nested,
        fixed_order_value,
        order_sub,
        order_add,
        rounded,
        rounded_default,
        floor,
        ceil,
        squared,
        random,
    ;
        """)

    executor = Dialects.BIGQUERY.default_executor(
        environment=environment, rendering=Rendering(parameters=False)
    )

    results = executor.execute_query(queries[-1])
    list_results = list(results.fetchall())
    assert len(list_results) == 1
    assert list_results[0].squared == 100.50**2
    assert list_results[0].ceil == 103
    assert list_results[0].floor == 102


@pytest.mark.gcp_credentials
def test_aggregate_functions():
    exec = Dialects.BIGQUERY.default_executor()

    results = exec.execute_text("""
key order_id int;
property order_id.revenue float;
property order_id.quantity int;
property order_id.is_premium bool;
key category string;

datasource orders (
    order_id,
    revenue,
    quantity,
    is_premium,
    category
)
grain (order_id)
query '''
select 1 as order_id, 100.50 as revenue, 2 as quantity, true as is_premium, 'A' as category
union all
select 2, 250.75, 1, false, 'B'
union all
select 3, 75.25, 3, true, 'A'
union all
select 4, 300.00, 1, false, 'C'
union all
select 5, 150.80, 4, true, 'B'
''';

auto total_revenue <- sum(revenue);
auto max_revenue <- max(revenue);
auto min_revenue <- min(revenue);
auto avg_revenue <- avg(revenue);
auto order_count <- count(order_id);
auto distinct_categories <- count(category);
auto total_quantity <- sum(quantity);
auto any_premium <- bool_or(is_premium);
auto all_premium <- bool_and(is_premium);
auto revenue_array <- array_agg(revenue);

select
    total_revenue,
    max_revenue,
    min_revenue,
    avg_revenue,
    order_count,
    distinct_categories,
    total_quantity,
    any_premium,
    all_premium,
    revenue_array,
;
""")

    result = next(iter(results[-1].fetchall()))

    # Test aggregate calculations
    assert result.total_revenue == 877.30
    assert result.max_revenue == 300.00
    assert result.min_revenue == 75.25
    assert abs(result.avg_revenue - 175.46) < 0.01
    assert result.order_count == 5
    assert result.distinct_categories == 3
    assert result.total_quantity == 11
    assert result.any_premium is True
    assert result.all_premium is False
    assert len(result.revenue_array) == 5


@pytest.mark.gcp_credentials
def test_array():
    test_executor = Dialects.BIGQUERY.default_executor()
    test_select = """
    const num_list <- [1,2,3,3,4,5];

    SELECT
        len(num_list) AS length,
        array_sum(num_list) AS total,
        array_distinct(num_list) AS distinct_values,
        array_sort(num_list, asc) AS sorted_values,
    ;"""
    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert len(results) == 1
    assert results[0][0] == 6  # length
    assert results[0][1] == 18  # total
    assert set(results[0][2]) == {1, 2, 3, 4, 5}, "distinct matches"  # distinct_values
    assert results[0][3] == [1, 2, 3, 3, 4, 5]  # sorted_values


@pytest.mark.gcp_credentials
def test_array_agg():
    test_executor = Dialects.BIGQUERY.default_executor()
    test_select = """
    const num_list <- unnest([1,2,3,3,4,5]);

    SELECT
        array_agg(num_list) AS aggregated_values,
    ;"""

    results = list(test_executor.execute_text(test_select)[0].fetchall())
    assert len(results) == 1
    assert results[0] == ([1, 2, 3, 3, 4, 5],)  # aggregated_values


@pytest.mark.skipif(
    sys.version_info >= UNSUPPORTED_TUPLE, reason="BigQuery not supported on 3.13"
)
def test_subselect_rendering():
    from trilogy.render import get_dialect_generator

    environment = Environment()
    environment.parse("""
key id int;
property id.val int;
datasource nums(
    id: id,
    val: val
)
grain (id)
address `project.dataset.nums`;

def table top_vals() -> select val order by val desc limit 3;
""")
    generator = get_dialect_generator(Dialects.BIGQUERY)
    _, queries = environment.parse("""select @top_vals() as top;""")
    processed = generator.generate_queries(environment, queries)
    sql = generator.compile_statement(processed[0])
    assert "array_agg" in sql.lower()
    assert "LIST(" not in sql


_ARRAY_SCHEMA = """
key tree_id int;
property tree_id.bloom_months array<int>;
property tree_id.tags array<string>;
property tree_id.city string;
datasource trees (
    tree_id: tree_id,
    bloom_months: bloom_months,
    tags: tags,
    city: city
)
grain (tree_id)
address `project.dataset.trees`;
"""


def _render_bigquery(query: str) -> str:
    from trilogy.render import get_dialect_generator

    environment = Environment()
    environment.parse(_ARRAY_SCHEMA)
    generator = get_dialect_generator(Dialects.BIGQUERY)
    _, queries = environment.parse(query)
    return generator.compile_statement(
        generator.generate_queries(environment, queries)[0]
    )


def test_contains_array_rendering():
    sql = _render_bigquery("select tree_id where contains(bloom_months, 9);")
    assert "IN UNNEST(`trees`.`bloom_months`)" in sql, sql
    assert "CONTAINS_SUBSTR" not in sql, sql

    string_sql = _render_bigquery("select tree_id where contains(city, 'SFO');")
    assert "CONTAINS_SUBSTR(`trees`.`city`, 'SFO')" in string_sql, string_sql


def test_array_to_string_casts_non_string_members():
    sql = _render_bigquery(
        "select tree_id, array_to_string(bloom_months, ',') as months;"
    )
    assert "CAST(element AS STRING)" in sql, sql

    string_sql = _render_bigquery("select tree_id, array_to_string(tags, ',') as t;")
    assert "ARRAY_TO_STRING(`trees`.`tags`, ',')" in string_sql, string_sql


def test_hash_column_value():
    dialect = BigqueryDialect()
    result = dialect.hash_column_value("my_column")
    assert result == "FARM_FINGERPRINT(CAST(`my_column` AS STRING))"

    result_special = dialect.hash_column_value("column with spaces")
    assert result_special == "FARM_FINGERPRINT(CAST(`column with spaces` AS STRING))"


def test_aggregate_checksum():
    dialect = BigqueryDialect()
    result = dialect.aggregate_checksum("FARM_FINGERPRINT(CAST(`id` AS STRING))")
    assert result == "BIT_XOR(FARM_FINGERPRINT(CAST(`id` AS STRING)))"


_GROUPING_SCHEMA = """
key gm_a int;
key gm_b int?;
property <gm_a, gm_b>.gm_x int;
datasource gm_data (
    gm_a: gm_a,
    gm_b: gm_b,
    gm_x: gm_x
)
grain (gm_a, gm_b)
query '''
select 1 as gm_a, 1 as gm_b, 10 as gm_x
union all
select 1 as gm_a, 2 as gm_b, 20 as gm_x
union all
select 2 as gm_a, 1 as gm_b, 30 as gm_x
union all
select 2 as gm_a, 2 as gm_b, 40 as gm_x
''';
"""


def _normalize_grouping_rows(rows):
    def key(row):
        return (row[0] is None, row[0], row[1] is None, row[1])

    return sorted(((row[0], row[1], int(row[2])) for row in rows), key=key)


@pytest.mark.gcp_credentials
def test_aggregate_grouping_modes_bigquery():
    environment = Environment()
    executor = Dialects.BIGQUERY.default_executor(
        environment=environment, rendering=Rendering(parameters=False)
    )
    # Pest backend doesn't yet ship with the rollup/cube grammar in the
    # installed wheel; force lark until it's regenerated.
    with _using_backend(ParserBackend.LARK):
        executor.parse_text(_GROUPING_SCHEMA)

        rollup_sql = executor.generate_sql(
            "select *rollup((select gm_a, gm_b, sum(gm_x) as sx), gm_a, gm_b);"
        )[-1]
        cube_sql = executor.generate_sql(
            "select *cube((select gm_a, gm_b, sum(gm_x) as sx), gm_a, gm_b);"
        )[-1]
        grouping_sets_sql = executor.generate_sql(
            "select *grouping_sets((select gm_a, gm_b, sum(gm_x) as sx), (gm_a, gm_b), (gm_a), ());"
        )[-1]

    assert "ROLLUP" in rollup_sql.upper(), rollup_sql
    assert "CUBE" in cube_sql.upper(), cube_sql
    assert "GROUPING SETS" in grouping_sets_sql.upper(), grouping_sets_sql

    rollup_rows = _normalize_grouping_rows(
        executor.execute_raw_sql(rollup_sql).fetchall()
    )
    assert rollup_rows == [
        (1, 1, 10),
        (1, 2, 20),
        (1, None, 30),
        (2, 1, 30),
        (2, 2, 40),
        (2, None, 70),
        (None, None, 100),
    ]

    cube_rows = _normalize_grouping_rows(executor.execute_raw_sql(cube_sql).fetchall())
    assert cube_rows == [
        (1, 1, 10),
        (1, 2, 20),
        (1, None, 30),
        (2, 1, 30),
        (2, 2, 40),
        (2, None, 70),
        (None, 1, 40),
        (None, 2, 60),
        (None, None, 100),
    ]

    grouping_sets_rows = _normalize_grouping_rows(
        executor.execute_raw_sql(grouping_sets_sql).fetchall()
    )
    assert grouping_sets_rows == [
        (1, 1, 10),
        (1, 2, 20),
        (1, None, 30),
        (2, 1, 30),
        (2, 2, 40),
        (2, None, 70),
        (None, None, 100),
    ]
