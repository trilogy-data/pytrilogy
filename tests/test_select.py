# from trilogy.compiler import compile
from trilogy import Dialects
from trilogy.core.models.author.concept import Grain
from trilogy.core.models.author.functions import AggregateWrapper, Function
from trilogy.core.models.environment.environment import Environment
from trilogy.core.query_processor import process_query
from trilogy.core.statements.author import SelectStatement
from trilogy.dialect.bigquery import BigqueryDialect
from trilogy.parser import parse


def test_select():
    declarations = """
key user_id int metadata(description="the description");
property user_id.display_name string metadata(description="The display name ");
property user_id.about_me string metadata(description="User provided description");
key post_id int;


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
    about_me: about_me,
    )
    grain (user_id)
    address `bigquery-public-data.stackoverflow.users`
;

    auto post_count <- count(post_id);

    """
    env, _parsed = parse(declarations)

    q1 = """select
    # a comment
    user_id,
    about_me,
    post_count
;"""
    env, parse_one = parse(q1, environment=env)

    select: SelectStatement = parse_one[-1]
    assert select.grain == Grain(components=[env.concepts["user_id"]])

    q2 = """select
    about_me,
    post_count
;"""
    env, parse_two = parse(q2, environment=env)

    select: SelectStatement = parse_two[-1]
    assert (
        select.grain.components
        == Grain(components=[env.concepts["about_me"]]).components
    )

    assert str(select) == """select
    about_me,
    post_count,
;"""


def test_double_aggregate():
    declarations = """
    key user_id int metadata(description="the description");
    property user_id.display_name string metadata(description="The display name ");
    property user_id.about_me string metadata(description="User provided description");
    key post_id int;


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
        about_me: about_me,
        )
        grain (user_id)
        address `bigquery-public-data.stackoverflow.users`
    ;


        """
    env, parsed = parse(declarations)

    q1 = """
    metric post_count<- count(post_id);
    metric distinct_post_count <- count_distinct(post_id);
    
    metric user_count <- count(user_id);
    
    select
        post_count,
        distinct_post_count,
        user_count
    ;"""
    env, parsed = parse(q1, environment=env)
    select: SelectStatement = parsed[-1]

    query = process_query(statement=select, environment=env)

    generator = BigqueryDialect()
    generator.compile_statement(query)


def test_count_distinct_sql_alias():
    """`count(distinct x)` is accepted as an alias for `count_distinct(x)` (both
    grammars). Plain `count(x)` stays COUNT."""
    from trilogy.core.enums import FunctionType

    env, _ = parse(
        "key x int;\n"
        "auto a <- count(distinct x);\n"
        "auto b <- count_distinct(x);\n"
        "auto c <- count(x);\n"
    )

    def op(name: str) -> FunctionType:
        lineage = env.concepts[f"local.{name}"].lineage
        if isinstance(lineage, AggregateWrapper):
            return lineage.function.operator
        assert isinstance(lineage, Function)
        return lineage.operator

    assert op("a") == FunctionType.COUNT_DISTINCT
    assert op("b") == FunctionType.COUNT_DISTINCT
    assert op("c") == FunctionType.COUNT


def test_modifiers():

    q1 = """
    const a <- 1;
    const b <- 2;
    
    select
        a,
        --b,
    where b =2
    ;"""
    env, parsed = parse(q1)
    select: SelectStatement = parsed[-1]
    assert select.hidden_components == {env.concepts["b"].address}
    assert select.output_components == [env.concepts["a"], env.concepts["b"]]
    query = process_query(statement=select, environment=env)

    generator = BigqueryDialect()

    text = generator.compile_statement(query)
    assert "1 = 1" in text
    assert "as `b`" not in text


def test_having_without_select():
    # `b` is a single-row constant, so HAVING can filter on it without it being a
    # SELECT output: it is promoted to a hidden broadcast column. `b = 2` holds, so
    # the single `a = 1` row survives.
    from trilogy import Dialects
    from trilogy.core.models.environment.environment import Environment

    q1 = """
    const a <- 1;
    const b <- 2;

    select
        a,

    having b = 2
    ;"""
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    results = [tuple(r) for r in executor.execute_query(q1).fetchall()]
    assert results == [(1,)]


def test_local_select_concepts():
    q1 = """

key id int;
datasource local (

    id: id
    )
    grain (id)
query '''

SELECT 1 as id
''';


select id + 2 as three;

"""

    env, _parsed = parse(q1)

    result = Dialects.DUCK_DB.default_executor(environment=env).execute_text(q1)[-1]
    assert result.fetchone().three == 3


def test_select_from_components():
    env = Environment()
    q1 = """

key id int;
property id.class int;
property id.name string;

select
    class,
    upper(name)-> upper_name,
    count(id) ->class_id_count,
;
"""
    env, statements = env.parse(q1)

    select: SelectStatement = statements[-1]

    assert select.grain.components == {"local.class", "local.upper_name"}
    assert select.local_concepts["local.class_id_count"].grain.components == {
        "local.class",
        "local.upper_name",
    }


def test_select_nested_agg_grain():
    env = Environment()
    q1 = """

key id int;
property id.class int;
property id.name string;

auto class_count <- count(class);
auto name_count <- count(name) by class;

auto test_ratio <- name_count / sum(name_count) by class;

select
    class,
    name_count,
    sum(name_count) by class as test_bottom,
    test_ratio
;
"""
    env, statements = env.parse(q1)

    select: SelectStatement = statements[-1]
    assert select.grain.components == {
        "local.class",
    }
    benv = env.materialize_for_select()
    assert benv.concepts["name_count"].keys == {"local.class"}, benv.concepts[
        "name_count"
    ].keys
    assert benv.concepts["test_bottom"].keys == {"local.class"}, benv.concepts[
        "test_bottom"
    ].keys
    assert benv.concepts["test_ratio"].keys == {"local.class"}, benv.concepts[
        "test_ratio"
    ].keys
