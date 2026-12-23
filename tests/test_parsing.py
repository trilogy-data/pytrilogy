from datetime import date, datetime
from decimal import Decimal

from pytest import mark, raises

from trilogy import Dialects
from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    FunctionType,
    JoinType,
    Purpose,
)
from trilogy.core.exceptions import MissingParameterException
from trilogy.core.functions.factory import (
    argument_to_purpose,
    function_args_to_output_purpose,
)
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    SubselectComparison,
)
from trilogy.core.models.author.grain_reduction import atom_is_relevant
from trilogy.core.models.build.conditions import BuildComparison
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    MapType,
    NumericType,
    TupleWrapper,
    arg_to_datatype,
)
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.environment.imports import (
    DictImportResolver,
    EnvironmentConfig,
)
from trilogy.core.statements.author import SelectStatement, ShowStatement
from trilogy.core.statements.execute import ProcessedQuery
from trilogy.dialect.base import BaseDialect
from trilogy.parsing.parse_engine_v2 import parse_text


def test_in():
    _, parsed = parse_text(
        "const order_id <- 3; SELECT order_id  WHERE order_id IN (1,2,3);"
    )
    query = parsed[-1]
    right = query.where_clause.conditional.right
    assert isinstance(
        right,
        TupleWrapper,
    ), type(right)
    assert right[0] == 1
    rendered = BaseDialect().render_expr(right)
    assert rendered.strip() == "(1,2,3)".strip()

    _, parsed = parse_text(
        "const order_id <- 3; SELECT order_id  WHERE order_id IN (1,);"
    )
    query = parsed[-1]
    right = query.where_clause.conditional.right
    assert isinstance(
        right,
        TupleWrapper,
    ), type(right)
    assert right[0] == 1
    rendered = BaseDialect().render_expr(right)
    assert rendered.strip() == "(1)".strip()


def test_not_in():
    _, parsed = parse_text(
        "const order_id <- 4; SELECT order_id  WHERE order_id NOT IN (1,2,3);"
    )
    query: SelectStatement = parsed[-1]
    right = query.where_clause.conditional.right
    assert isinstance(right, TupleWrapper), type(right)
    assert right[0] == 1
    rendered = BaseDialect().render_expr(right)
    assert rendered.strip() == "(1,2,3)".strip()


def test_parenthetical_bare_concept_alias():
    env, parsed = parse_text("const order_id <- 3; SELECT (order_id) as wk;")
    assert isinstance(parsed[-1], SelectStatement)
    concept = env.concepts["local.wk"]
    assert concept.lineage.operator == FunctionType.ALIAS
    assert concept.lineage.arguments[0].address == "local.order_id"


def test_datetime_lit_rendering():
    env, _parsed = parse_text("const order_id <- 4;")

    from datetime import datetime

    now = datetime.now()
    wrapper = TupleWrapper(
        (now,),
        type=DataType.DATETIME,
    )
    assert wrapper[0] == now, wrapper
    rendered = BaseDialect().render_expr(
        BuildComparison(
            left=env.materialize_for_select().concepts["order_id"],
            operator=ComparisonOperator.NOT_IN,
            right=wrapper,
        )
    )
    assert "not in (datetime '" in rendered, rendered
    rendered = BaseDialect().render_expr(
        BuildComparison(
            left=env.materialize_for_select().concepts["order_id"],
            operator=ComparisonOperator.IN,
            right=wrapper,
        )
    )
    assert "in (datetime '" in rendered, rendered


def test_is_not_null():
    _, parsed = parse_text(
        "const order_id <- 4; SELECT order_id  WHERE order_id is not null;"
    )
    query = parsed[-1]
    right = query.where_clause.conditional.right
    assert isinstance(right, MagicConstants), type(right)
    rendered = BaseDialect().render_expr(right)
    assert rendered == "null"


def test_sort():
    _, _parsed = parse_text(
        "const order_id <- 4; SELECT order_id  ORDER BY order_id desc;"
    )

    _, _parsed = parse_text(
        "const order_id <- 4; SELECT order_id  ORDER BY order_id DESC;"
    )
    _, _parsed = parse_text(
        "const order_id <- 4; SELECT order_id  ORDER BY order_id DesC;"
    )


def test_arg_to_datatype():
    assert arg_to_datatype(1.00) == DataType.FLOAT
    assert arg_to_datatype("test") == DataType.STRING
    assert arg_to_datatype(b"\x00\x01") == DataType.BYTES


def test_geo_from_text_accepts_bytes():
    env, _ = parse_text("""
import std.geography;
key id int;
property id.geometry_raw bytes;
auto geometry <- geo_from_text(geometry_raw);
""")
    assert env.concepts["geometry_raw"].datatype == DataType.BYTES
    assert env.concepts["geometry"].datatype == DataType.GEOGRAPHY


def test_argument_to_purpose(test_environment: Environment):
    assert (
        argument_to_purpose(
            1.00,
        )
        == Purpose.CONSTANT
    )
    assert argument_to_purpose("test") == Purpose.CONSTANT
    assert argument_to_purpose(test_environment.concepts["order_id"]) == Purpose.KEY
    assert (
        function_args_to_output_purpose(
            [
                "test",
                1.00,
            ],
            test_environment,
        )
        == Purpose.CONSTANT
    )
    assert (
        function_args_to_output_purpose(
            ["test", 1.00, test_environment.concepts["order_id"]], test_environment
        )
        == Purpose.PROPERTY
    )
    unnest_env, _parsed = parse_text("const random <- unnest([1,2,3,4]);")
    assert (
        function_args_to_output_purpose(
            [unnest_env.concepts["random"]], test_environment
        )
        == Purpose.PROPERTY
    )


def test_concept_from_comparison():
    """Declaring a concept whose lineage is a Comparison/FilterItem must not crash
    argument_to_purpose when the comparison gets wrapped (e.g. by ``not``)."""
    env, _ = parse_text("""
const x <- 'hello';
auto y <- x like 'h%';
auto y_neg <- not (x like 'h%');
auto z_neg <- not (x = 'hello');
""")
    assert env.concepts["y"].purpose == Purpose.CONSTANT
    assert env.concepts["y_neg"].purpose == Purpose.CONSTANT
    assert env.concepts["z_neg"].purpose == Purpose.CONSTANT

    env2, _ = parse_text("""
key id int;
property id.name string;
auto starts_with_a <- name like 'a%';
auto not_starts_with_a <- not (name like 'a%');
""")
    assert env2.concepts["starts_with_a"].purpose == Purpose.PROPERTY
    assert env2.concepts["not_starts_with_a"].purpose == Purpose.PROPERTY

    assert (
        argument_to_purpose(Comparison(left=1, right=2, operator=ComparisonOperator.EQ))
        == Purpose.PROPERTY
    )


def test_not_like_infix():
    """SQL-style ``x not like 'y'`` / ``x not ilike 'y'`` parse to first-class
    NOT_LIKE / NOT_ILIKE comparisons that round-trip back to the same syntax."""
    from trilogy.parsing.render import Renderer

    env, _ = parse_text("""
const x <- 'hello';
auto a <- x not like 'h%';
auto b <- x not ilike 'H%';
""")
    a = env.concepts["a"].lineage
    b = env.concepts["b"].lineage
    assert isinstance(a, Comparison) and a.operator == ComparisonOperator.NOT_LIKE
    assert isinstance(b, Comparison) and b.operator == ComparisonOperator.NOT_ILIKE
    assert Renderer().to_string(a) == "x not like 'h%'"
    assert Renderer().to_string(b) == "x not ilike 'H%'"


def test_show(test_environment):
    _, parsed = parse_text(
        "const order_id <- 4; SHOW SELECT order_id  WHERE order_id is not null;"
    )
    query = parsed[-1]
    assert isinstance(query, ShowStatement)
    assert (
        query.content.output_components[0].address
        == test_environment.concepts["order_id"].address
    )


def test_conditional(test_environment):
    _, parsed = parse_text(
        "const order_id <- 4; SELECT order_id  WHERE order_id =4 and order_id = 10;"
    )
    query = parsed[-1]
    assert isinstance(query, SelectStatement)
    assert query.where_clause.conditional.operator == BooleanOperator.AND


def test_as_transform(test_environment):
    _, parsed = parse_text("const order_id <- 4; SELECT order_id as new_order_id;")
    query = parsed[-1]
    assert isinstance(query, SelectStatement)


def test_bq_address():
    _, parsed = parse_text("""key user_pseudo_id int;
key event_time int;
property event_time.event_date string;

datasource fundiverse (
    event_date: event_date,
    user_pseudo_id: user_pseudo_id,
    event_time: event_time,
)
grain (event_time)
address `preqldata.analytics_411641820.events_*`
;""")
    query = parsed[-1]
    assert query.address.quoted is True
    assert query.address.location == "preqldata.analytics_411641820.events_*"


def test_purpose_and_keys():
    env, _parsed = parse_text("""key id int;
property id.name string;

auto name_alphabetical <- rank id order by name asc;


select
    id,
    name,
    rank id order by name asc -> name_alphabetical_2
    ;
""")

    for name in [
        "name_alphabetical",
    ]:
        assert f"local.{name}" in env.concepts
        assert env.concepts[name].purpose == Purpose.PROPERTY
        assert env.concepts[name].keys == {env.concepts["id"].address}


def test_purpose_and_derivation():
    env, _parsed = parse_text("""key id int;
key other_id int;
property <id, other_id>.join_id <- id*10+other_id;


select 
    join_id
;
""")

    for name in ["join_id"]:
        assert env.concepts[name].purpose == Purpose.PROPERTY
        assert env.concepts[name].keys == {
            env.concepts["id"].address,
            env.concepts["other_id"].address,
        }


def test_output_purpose():
    env, _parsed = parse_text("""key id int;
property id.name string;

auto name_alphabetical <- rank id order by name asc;


rowset test<- select
    name,
    rank id order by name asc -> name_alphabetical_2
    ;

auto test_name_count <- count(test.name);

select 
    test_name_count;
""")
    # assert output_purpose == Purpose.METRIC
    for name in ["test_name_count"]:
        assert env.concepts[name].purpose == Purpose.METRIC


def test_between():
    from trilogy.core.models.author.conditions import Between

    _, parsed = parse_text(
        "const order_id <- 4; SELECT order_id  WHERE order_id BETWEEN 3 and 5;"
    )
    query: ProcessedQuery = parsed[-1]
    cond = query.where_clause.conditional
    assert isinstance(cond, Between), type(cond)
    assert cond.low == 3
    assert cond.high == 5


def test_the_comments():
    _, parsed = parse_text("""const
         # comment here?
           order_id <- 4; SELECT 
        # TOOD - add in more columns?
        order_id   # this is the order id
        WHERE 
        # order_id should not be null
        order_id
        # in this comp
          is not 
        null; # nulls are the worst
        
        """)
    query = parsed[-1]
    right = query.where_clause.conditional.right
    assert isinstance(right, MagicConstants), type(right)
    rendered = BaseDialect().render_expr(right)
    assert rendered == "null"


def test_the_comment_multiline():
    env, parsed = parse_text("""const
         # comment here?
           order_id <- 4;  # this is the order id
        # order ids are important
           
           SELECT 
        # TOOD - add in more columns?
        order_id  
        WHERE 
        # order_id should not be null
        order_id
        # in this comp
          is not 
        null; # nulls are the worst
        
        """)
    parsed[-1]
    assert env.concepts["order_id"].metadata.description is not None
    assert " this is the order id" in env.concepts["order_id"].metadata.description
    assert " order ids are important" in env.concepts["order_id"].metadata.description


def test_the_comment_multiline_enter():
    # we should not associate it as a description if there is a newline
    env, _parsed = parse_text("""const
         # comment here?
           order_id <- 4;  
        # this is the order id
        # order ids are important
           
           SELECT 
        # TOOD - add in more columns?
        order_id  
        WHERE 
        # order_id should not be null
        order_id
        # in this comp
          is not 
        null; # nulls are the worst
        
        """)
    assert env.concepts["order_id"].metadata.description is None


def test_purpose_nesting():
    env, _parsed = parse_text("""key year int;
""")

    env2: Environment = Environment()
    env2.add_import("dates", env)

    env2, _ = parse_text(
        """
property <dates.year>.generation <-
CASE WHEN dates.year BETWEEN 1883 AND 1900 THEN 'Lost Generation'
        WHEN dates.year BETWEEN 1901 AND 1927 THEN 'The Greatest Generation'
        WHEN dates.year BETWEEN 1928 AND 1945 THEN 'The Silent Generation'
        WHEN dates.year BETWEEN 1946 AND 1964 THEN 'Baby Boomer'
        WHEN dates.year BETWEEN 1965 AND 1980 THEN 'Generation X'
        WHEN dates.year BETWEEN 1981 AND 1996 THEN 'Millennials'
        WHEN dates.year BETWEEN 1997 AND 2012 THEN 'Generation Z'
        ELSE 'Unknown'
    END;
    """,
        env2,
    )

    # the derived property lands in the declaring env's namespace, not pushed
    # up into the imported `dates` namespace of its grain key
    assert "dates.generation" not in env2.concepts
    generation = env2.concepts["generation"]
    assert generation.purpose == Purpose.PROPERTY
    assert generation.keys == {"dates.year"}


def test_rawsql():
    _env, parsed = parse_text("""
raw_sql('''select 1''');

select 1 as test;

""")
    assert parsed[0].text == "select 1"


def test_circular_aliasing():

    executor = Dialects.DUCK_DB.default_executor()
    test_case = """key composite_id string;

property composite_id.first <- split(composite_id, '-')[1];
property composite_id.second <- split(composite_id, '-')[2];

auto composite_id_alt <- concat(first, '-', second);

merge composite_id_alt into composite_id;

datasource random (
    first:first,
    second:second
)
grain (composite_id)
query '''
select '123' as first, 'abc' as second
'''
;

datasource metrics (
    composite_id: composite_id,
)
grain (composite_id)
query '''
select '123-abc' as composite_id
'''
;


select first, second;


"""
    executor.parse_text(test_case)

    results = executor.execute_text(test_case)[0].fetchall()

    assert results == [("123", "abc")]


def test_circular_aliasing_inverse():

    executor = Dialects.DUCK_DB.default_executor()
    test_case = """key composite_id string;

property composite_id.first <- split(composite_id, '-')[1];
property composite_id.second <- split(composite_id, '-')[2];

auto composite_id_alt <- concat(first, '-', second);

merge composite_id_alt into composite_id;


datasource metrics (
    first:first,
    second:second
)
grain (composite_id)
query '''
select '123' as first, 'abc' as second
'''
;


select composite_id;


"""
    executor.parse_text(test_case)

    assert (
        "local.composite_id_alt",
        "local.composite_id",
        JoinType.EQUAL,
    ) in executor.environment.merges
    assert executor.environment.alias_origin_lookup == {}
    results = executor.execute_text(test_case)[0].fetchall()

    assert results == [("123-abc",)]


def test_map_definition():
    env, _parsed = parse_text("""
key id int;
property id.labels map<string, int>;

""")
    assert env.concepts["labels"].datatype.key_type == DataType.STRING
    assert env.concepts["labels"].datatype.value_type == DataType.INTEGER


def test_map_concept_definition():
    env, _parsed = parse_text("""
key id int;
property id.label string;
key map_store map<id, string>;

""")
    assert env.concepts["map_store"].datatype.key_data_type == DataType.INTEGER
    assert env.concepts["map_store"].datatype.value_data_type == DataType.STRING


def test_map_string_access():
    env, _parsed = parse_text("""
const labels <- { 'a': 1, 'b': 2, 'c': 3 };


select
    labels['a'] as label_a,
;

""")
    assert env.concepts["labels"].datatype.key_type == DataType.STRING
    assert env.concepts["labels"].datatype.value_type == DataType.INTEGER


def test_empty_string():
    env, _parsed = parse_text("""
const labels <- '';


""")
    assert env.concepts["labels"].datatype == DataType.STRING


def test_struct_attr_access():
    text = """
const labels <- struct(1->a, 2->b, 3->c);


select
    labels,
    labels.a as label_a
;

"""
    env, _parsed = parse_text(text)
    assert env.concepts["labels"].datatype.fields_map["a"] == 1

    assert env.concepts["labels.a"].concept_arguments[0].name == "labels"

    results = Dialects.DUCK_DB.default_executor().execute_text(text)[0]

    assert results.fetchall()[0] == (
        {"a": 1, "b": 2, "c": 3},
        1,
    )


def test_datasource_colon():
    text = """
key x int;
key y int;

datasource test (
x:x,
y:y)
grain(x)
address `abc:def`
;


select x;
"""
    _env, _parsed = parse_text(text)

    results = Dialects.DUCK_DB.default_executor().generate_sql(text)[0]

    assert '"abc:def" as "test"' in results

    text = """
key x int;
key y int;

datasource test (
x:x,
y:y)
grain(x)
address abcdef
;


select x;
"""
    _env, _parsed = parse_text(text)

    results = Dialects.DUCK_DB.default_executor().generate_sql(text)[0]

    assert '"abcdef" as "test"' in results, results

    text = """
key x int;
key y int;

datasource test (
x,
y)
grain(x)
address abcdef
;


select x;
"""
    _env, _parsed = parse_text(text)

    results = Dialects.DUCK_DB.default_executor().generate_sql(text)[0]

    assert '"abcdef" as "test"' in results, results


def test_datasource_where_equivalent():
    text = """
key x int;
key y int;

datasource test (
x:x,
y:~y)
grain(x)
complete where y > 10
address `abc:def`
;


"""
    _env, parsed = parse_text(text)

    ds = parsed[-1]
    assert ds.non_partial_for.conditional.right == 10


def test_datasource_quoted():
    text = """
key x int;
key y int;

datasource test (
`x 2`:x,
`y`:~y)
grain(x)
complete where y > 10
address `abc:def`
;


"""
    _env, parsed = parse_text(text)

    ds = parsed[-1]
    assert ds.columns[0].alias == "x 2"


def test_datasource_from_persist():
    text = """
key x int;
key y int;

datasource test (
x:x,
y:y)
grain(x)
address `abc:def`
;

persist alias into tbl_alias from
select
x,
y
where y>10;



"""
    _env, parsed = parse_text(text)

    ds: Datasource = parsed[-1].datasource
    assert ds.non_partial_for.conditional.right == 10
    assert not ds.where


def test_filter_concise():
    text = """
key x int;
key y int;

datasource test (
x:x,
y:y)
grain(x)
address `abc:def`
;

auto filtered_test <- x ? y > 10;

select filtered_test;
"""
    _env, _parsed = parse_text(text)

    results = Dialects.DUCK_DB.default_executor().generate_sql(text)[0]

    assert "filtered_test" in results, results


def test_filter_inline_expression():
    """Inline `?` filter must accept arbitrary expressions on the LHS,
    not just identifiers/literals/static functions."""
    text = """
key x int;
key y int;
property x.return_amount float?;

datasource test (
x:x,
y:y,
ra:return_amount)
grain(x)
address `abc:def`
;

auto total_returns <- sum(coalesce(return_amount, 0) ? y > 10) by x;
auto case_filtered <- sum(case when y > 5 then return_amount else 0.0 end ? y > 10) by x;
auto cast_filtered <- sum(cast(return_amount as float) ? y > 10) by x;

select x, total_returns, case_filtered, cast_filtered;
"""
    _env, _parsed = parse_text(text)

    results = Dialects.DUCK_DB.default_executor().generate_sql(text)[0]

    assert "total_returns" in results, results
    assert "case_filtered" in results, results
    assert "cast_filtered" in results, results


def test_unnest_parsing():
    x = """
key scalar int;    
property scalar.int_array list<int>;

key split <- unnest(int_array);

datasource avalues (
    int_array: int_array,
	scalar: scalar
    ) 
grain (scalar) 
query '''(
select [1,2,3,4] as int_array, 2 as scalar
)''';
"""

    env, _parsed = parse_text(x)
    assert env.concepts["split"].datatype == DataType.INTEGER


def test_non_file_imports():

    env = Environment(
        config=EnvironmentConfig(
            import_resolver=DictImportResolver(
                content={
                    "test": """
import test_dep as test_dep;
key x int;

datasource test (
x: x)
grain(x)
query '''
select 1 as x
union all
select 11 as x
''';
""",
                    "test_dep": """
key x int;
""",
                }
            )
        )
    )
    assert isinstance(env.config.import_resolver, DictImportResolver)
    env.parse("""
import std.geography;
import test;

key fun_lat float::latitude;
               
select x % 10 -> x_mod_10;
               
            
""")


def test_dict_resolver():

    env = Environment(
        config=EnvironmentConfig(
            import_resolver=DictImportResolver(
                content={
                    "nested.import": """
import nested_dep as nested_dep;
key y int;

datasource nested (
y: y)
grain(y)
query '''
select 1 as y
union all
select 11 as y
''';
""",
                    "nested.nested_dep": """
key y int;
""",
                    "test": """
import test_dep as test_dep;
key x int;

datasource test (
x: x)
grain(x)
query '''
select 1 as x
union all
select 11 as x
''';
""",
                    "test_dep": """
key x int;
""",
                }
            )
        )
    )
    assert isinstance(env.config.import_resolver, DictImportResolver)
    env.parse("""
import std.geography;
import test;
import nested.import;

key fun_lat float::latitude;
               
select x % 10 -> x_mod_10;
               
            
""")


def test_is_atom():
    env = Environment()

    env.parse("""
key x int;
auto x_sum <- sum(x);
""")

    assert not atom_is_relevant(
        Comparison(left=env.concepts["x_sum"], right=0, operator=ComparisonOperator.GT),
        [env.concepts["x"]],
        env,
    )
    assert atom_is_relevant(
        Comparison(left=env.concepts["x"], right=0, operator=ComparisonOperator.GT),
        [env.concepts["x_sum"]],
        env,
    )

    assert not atom_is_relevant(
        Conditional(left=env.concepts["x_sum"], right=0, operator=BooleanOperator.AND),
        [env.concepts["x"]],
        env,
    )
    assert atom_is_relevant(
        Conditional(left=env.concepts["x"], right=0, operator=BooleanOperator.AND),
        [env.concepts["x_sum"]],
        env,
    )
    assert not atom_is_relevant(
        SubselectComparison(
            left=env.concepts["x_sum"],
            right=env.concepts["x"],
            operator=ComparisonOperator.IN,
        ),
        [env.concepts["x_sum"]],
        env,
    )


def test_params():
    with raises(MissingParameterException):
        parse_text("""
    parameter scale int;

    auto numbers <- generate_array(1, scale, 1);

    select count(unnest(numbers)) as cnt;
    """)
    parse_text("""
    parameter scale int default 1;

    auto numbers <- generate_array(1, scale, 1);

    select count(unnest(numbers)) as cnt;
    """)


def test_numeric_param():
    from decimal import Decimal

    from trilogy.core.models.core import DataType, NumericType

    for decl in ("numeric", "numeric(15,2)"):
        env, _ = parse_text(f"""
        parameter p {decl} default 4305.50;
        select p as x;
        """)
        concept = env.concepts["p"]
        assert concept.datatype == DataType.NUMERIC or isinstance(
            concept.datatype, NumericType
        )
        assert concept.lineage.arguments[0] == Decimal("4305.50")


@mark.parametrize(
    "value", ['["./a.parquet", "./b.parquet"]', ["./a.parquet", "./b.parquet"]]
)
def test_list_param_is_a_datasource_file_list(tmp_path, value):
    import duckdb

    for n, name in enumerate(["a", "b"], 1):
        duckdb.sql(f"copy (select {n} as x) to '{tmp_path / name}.parquet'")
    env = Environment(working_path=tmp_path, parameters={"files": value})
    executor = Dialects.DUCK_DB.default_executor(environment=env)
    executor.parse_text("""
    param files list<string>;
    key x int;
    datasource d (x: x) grain (x) file files;
    """)
    assert env.concepts["files"].lineage.arguments[0] == [
        "./a.parquet",
        "./b.parquet",
    ]
    rows = executor.execute_text("select x order by x asc;")[-1].fetchall()
    assert [r.x for r in rows] == [1, 2]


def test_list_param_converts_its_elements():
    env, _ = parse_text("""
    param ns list<int> default '[1, "2"]';
    select ns;
    """)
    assert list(env.concepts["ns"].lineage.arguments[0]) == [1, 2]


@mark.parametrize("parameters,expected", [({}, [(1,), (2,)]), ({"ns": "[3]"}, [(3,)])])
def test_list_param_default_written_as_a_list(parameters: dict, expected: list):
    env = Environment(parameters=parameters)
    rows = Dialects.DUCK_DB.default_executor(environment=env).execute_text("""
    param ns list<int> default [1, 2];
    key id int;
    datasource d (id) grain (id)
    query '''select unnest([1, 2, 3]) as id''';
    select id where id in ns order by id asc;
    """)[-1]
    assert [tuple(r) for r in rows.fetchall()] == expected


def test_list_param_rejects_a_scalar():
    with raises(Exception, match="Expected a list"):
        parse_text("""
        param ns list<int> default 'x';
        select ns;
        """)


def test_param_in_datasource_where_and_complete_where_reads_as_a_literal():
    def build(value: str) -> tuple[Datasource, str]:
        env = Environment(parameters={"code": "USSFO"})
        executor = Dialects.DUCK_DB.default_executor(environment=env)
        executor.parse_text(f"""
        param code string;
        param codes list<string> default '["USSFO", "USBEL"]';
        key city string;
        key id int;
        root partial datasource d (city: city, id: id) grain (id)
        complete where city = {value} and city in codes
        query \'\'\'select 'USSFO' as city, 1 as id union all select 'X', 2\'\'\'
        where city = {value};
        """)
        sql = executor.generate_sql("where city = 'USSFO' select id;")[-1]
        return env.datasources["d"], sql

    param_ds, param_sql = build("code")
    literal_ds, literal_sql = build("'USSFO'")
    assert param_sql == literal_sql
    assert str(param_ds.where) == str(literal_ds.where)
    assert str(param_ds.non_partial_for) == str(literal_ds.non_partial_for)
    assert "local.code" not in str(param_ds.non_partial_for)


def test_param_address_interpolation():
    env, _ = parse_text("""
    parameter version string default "v2";

    key id int;

    datasource my_source (
        id
    )
    address f`my_table_{version}`;
    """)
    assert env.datasources["my_source"].address.location == "my_table_v2"

    env2, _ = parse_text("""
    parameter fmt string default "parquet";

    key id int;

    datasource cloud_source (
        id
    )
    file f`gcs://bucket/data_{fmt}.parquet`:f`gcs://bucket/data_{fmt}.parquet`;
    """)
    assert "parquet" in env2.datasources["cloud_source"].address.location


def test_geography_type():
    env, _parsed = parse_text("""
key id int;
property id.geo geography;

datasource geos (
id,
geo)
grain (id)
query '''(
select 1 as id, 'POINT(1 1)'::geography as geo
)''';
""")
    assert env.concepts["geo"].datatype == DataType.GEOGRAPHY


def test_concepts_to_grain_concepts_str_local_concepts():
    """``concepts_to_grain_concepts`` accepts bare string addresses, and resolves
    them via ``local_concepts`` first when supplied — exercising the str+local
    branch that's distinct from the ConceptRef and Concept paths."""
    from trilogy.core.models.author.grain_reduction import concepts_to_grain_concepts

    env, _ = parse_text("""
key x int;
property x.val int;
""")
    x = env.concepts["x"]
    val = env.concepts["val"]
    local = {"local.val": val}
    # Pass the address as a bare string with local_concepts that contains it →
    # hits the local_concepts lookup branch rather than environment.concepts.
    result = concepts_to_grain_concepts(["local.x", "local.val"], env, local)
    assert "local.x" in result
    # val resolves to its grain key x, so result reduces to the single key.
    assert result == {x.address}


def test_aggregate_over_rowset_output_keeps_datatype():
    """``auto x <- sum(rs.col);`` must type off the rowset's real output.

    Concept declarations build during BIND, before rowset statements hydrate, so
    the reference would otherwise bind the UNKNOWN forward placeholder and type
    the derived metric UNKNOWN forever (breaking unit mocking and datasource
    binding). Such declarations defer to hydrate instead.
    """
    env, _ = parse_text("""
key day date;
property day.x float;

with ev as select day, sum(x) as amount;

auto total <- sum(ev.amount);
auto doubled <- total * 2;
""")
    assert env.concepts["ev.amount"].datatype == DataType.FLOAT
    assert env.concepts["total"].datatype == DataType.FLOAT
    assert env.concepts["doubled"].datatype == DataType.FLOAT


def test_aggregate_over_union_rowset_output_keeps_datatype():
    env, _ = parse_text("""
key a.day date;
property a.day.x float;
key b.day date;
property b.day.y float;

with events as union(
    (select a.day, sum(a.x) as amount),
    (select b.day, sum(b.y) as amount)
) -> (day, amount);

auto total <- sum(events.amount);
""")
    assert env.concepts["events.amount"].datatype == DataType.FLOAT
    assert env.concepts["total"].datatype == DataType.FLOAT


@mark.parametrize(
    "datatype, raw, expected",
    [
        (DataType.FLOAT, "1.5", 1.5),
        (DataType.BOOL, True, True),
        (DataType.DATE, "2024-01-02", date(2024, 1, 2)),
        (DataType.DATETIME, "2024-01-02T03:04:05", datetime(2024, 1, 2, 3, 4, 5)),
        (DataType.NUMERIC, "1.25", Decimal("1.25")),
        (
            ArrayType(type=NumericType(precision=10, scale=2)),
            ["1.25"],
            [Decimal("1.25")],
        ),
    ],
)
def test_parameter_value_of(datatype, raw, expected):
    from trilogy.parsing.v2.rules.concept_rules import parameter_value_of

    assert parameter_value_of(datatype, raw) == expected


def test_parameter_value_of_rejects_an_unsupported_type():
    from trilogy.parsing.v2.rules.concept_rules import parameter_value_of

    with raises(TypeError, match="Unsupported datatype"):
        parameter_value_of(
            MapType(key_type=DataType.STRING, value_type=DataType.STRING), "x"
        )
