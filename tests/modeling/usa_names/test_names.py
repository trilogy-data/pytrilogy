import re
from pathlib import Path

import pytest

from trilogy import Dialects, Environment
from trilogy.core.models.author.grain_reduction import concept_is_relevant


def test_ranking():
    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    query = """import names as names;

select
    names.year,
    names.name,
    rank names.name by sum(names.births) by names.name desc  as name_rank
order by
    names.year asc
limit 100
;"""

    sql = exec.generate_sql(query)[0]

    assert 'sum("names_usa_names"."number") as' in sql, sql


def test_ranking_inclusion():
    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    query = """import names as names;
select
    names.year,
    names.name,
    sum(names.births) ->total_births,
    rank names.name by sum(names.births) by names.name desc as name_rank
order by
    name_rank asc
;"""

    sql = exec.generate_sql(query)[0]

    assert env.concepts["name_rank"].keys == {"names.name"}, env.concepts[
        "name_rank"
    ].keys
    # Structural match: CTE names depend on a content hash and may shuffle.
    rank_pattern = re.compile(
        r'(\w+) as \(\s*SELECT\s+"(\w+)"\."names_name" as "names_name",\s*'
        r'rank\(\) over \(order by "\2"\."_virt_agg_sum_\d+(?:_wscope)?" desc \) as "name_rank"\s*'
        r'FROM\s+"\2"\)',
        re.MULTILINE,
    )
    m = rank_pattern.search(sql)
    assert m, sql
    rank_cte = m.group(1)
    join_pattern = re.compile(
        rf'INNER JOIN "{rank_cte}" on "(\w+)"\."names_name" = "{rank_cte}"\."names_name"'
    )
    assert join_pattern.search(sql), sql


# The aggregate-result predicate is relocated into the by-name group's HAVING
# (PredicatePushdown), so the qualifying-name filter runs during aggregation,
# before the join back to the base table, and no downstream WHERE copy remains.
# A `group(x) by name` is keyed on the name like the inline aggregate, so every
# spelling plans the same way. (Unanchored: v4 orders the HAVING group after a
# base-scan CTE.)
_HAVING_FILTER = r"""
[a-z_]+\s+as\s+\(
\s*SELECT
\s*"[^"]+"\."name"\s+as\s+"name"
\s*FROM
\s*"bigquery-public-data"\."usa_names"\."usa_1910_current"\s+as\s+"[^"]+"
\s*GROUP\s+BY
\s*1
\s*HAVING
\s*abs\(
\s*sum\(CASE\s+WHEN\s+".*?"\."gender"\s+=\s+'M'\s+THEN\s+".*?"\."number"\s+ELSE\s+NULL\s+END\)
\s*-\s*
\s*sum\(CASE\s+WHEN\s+".*?"\."gender"\s+=\s+'F'\s+THEN\s+".*?"\."number"\s+ELSE\s+NULL\s+END\)
\s*\)\s*<\s*\(\s*0\.05\s*\*\s*sum\(".*?"\."number"\)\s*\)
.*?
SELECT
\s*"[^"]+"\."state"\s+as\s+"state",
\s*cast\(\(".*?"\s*/\s*nullif\(".*?",\s*0\)\)\s+as\s+double\)\s+as\s+"percent_of_total"
"""


@pytest.mark.parametrize(
    "gap",
    [
        "sum(births? gender = 'M') by name - sum(births ? gender = 'F') by name",
        "group(male_births) by name - group(female_births) by name",
        "group male_births by name - group female_births by name",
    ],
    ids=["anonymous", "group()", "group"],
)
def test_aggregate_filter(gap: str):
    query = f"""
    import names;
    where abs({gap}) < (.05*sum(births) by name)
    select
    state,
    percent_of_total
    ;
    """
    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    sql = exec.generate_sql(query)[0]
    assert re.search(_HAVING_FILTER, sql, re.DOTALL | re.VERBOSE), sql
    assert "WHERE" not in sql, sql


def test_group_by_with_existing():
    query = """
    import names;
    select
    year,
    name,
    total_births,
    rank name by (group total_births by name) desc as name_rank
having 
    name_rank <6
order by
    year asc
;
    """
    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    sql = exec.generate_sql(query)[0]

    # the by-name total re-sums the (name, year) totals: one table scan
    assert sql.count('"usa_names"."usa_1910_current"') == 1, sql
    assert 'sum("quizzical"."total_births")' in sql, sql
    assert """FROM
    "quizzical"
GROUP BY
    1),""" in sql, sql


def test_multi_window():
    query = """
    import names;
    where year between 1940 and 1950
    select
        name,
        state,
        sum(births) as all_births,
        rank name over state by all_births desc as state_rank,
        rank name by sum(births) by name desc as all_rank
    having 
        state_rank != all_rank
        and all_rank <10
    order by
        all_rank asc;
        """
    env = Environment(working_path=Path(__file__).parent)

    exec = Dialects.DUCK_DB.default_executor(environment=env)
    sql = exec.generate_sql(query)[0]
    #     assert (
    #         """cooperative as (
    # SELECT
    #     thoughtful."_virt_agg_sum_6723478476084862" as "_virt_agg_sum_6723478476084862",
    #     thoughtful."name" as "name"
    #     rank() over (order by thoughtful."_virt_agg_sum_6723478476084862" desc ) as "all_rank",
    # FROM
    #     thoughtful)"""
    #         in sql
    #     ), sql
    pattern = r"""[a-z]+ as \(
SELECT
    (["a-z]+)\."name" as "name",
    rank\(\) over \(order by \1\."_virt_agg_sum_\d+(?:_wscope)?" desc \) as "all_rank"
FROM
    \1\)"""

    assert re.search(pattern, sql, re.DOTALL) is not None, sql


def test_row_number_proper_join():
    query = """
import names as names;

where names.year between 1980 and 1989
and names.state in ('AL','AR','FL','GA','KY','LA','MS','NC','OK','SC','TN','TX','VA','WV')
select
    names.name,
    names.state,
    sum(names.births) as total_births,
    rank names.name over names.state by sum(names.births) desc as rank_by_births,
    case when rank_by_births <= 5 then 'common' else 'unique' end as name_rarity
order by names.state asc, total_births desc;

    """
    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    sql = exec.generate_sql(query)[0]
    assert env.concepts["rank_by_births"].keys == {
        "names.state",
        "names.name",
    }, env.concepts["rank_by_births"].keys

    # the rank's sum is per (name, state), the select's own groups: no join
    # back (`Windows.order_aggregate_per_partition`)
    assert "JOIN" not in sql, sql
    assert re.search(r"GROUP BY\s+1,\s+2\)", sql), sql
    assert 'rank() over (partition by "quizzical"."names_state"' in sql, sql


def test_inline_filter_or():
    query = """
import names;

select
    year,
    sum(births ? name = 'Luke' or name = 'Leia' or name = 'Anakin') as star_wars_births,
    sum(births ? not (name = 'Luke' or name = 'Leia' or name = 'Anakin')) as other_births
order by
    year asc;
"""

    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    exec.generate_sql(query)[0]


def test_filter_with_expression():
    query = """
import names;

select
    year,
    sum(births ? name) as non_null_names
order by
    year asc;
"""

    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    exec.generate_sql(query)[0]


def test_filter_constant():
    query = """
import names;


where abs(sum(births? gender = 'M') by name - sum(births? gender = 'F') by name) < (.1*sum(births) by name)
SELECT [1,2,3,4] as value, 'example' as dim;
"""
    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    query = exec.generate_sql(query)[0]

    assert "< ( 0.1" in query


def test_filter_constant_with_constant():
    query = """
import names;

auto value <- unnest([1,2,3,4]);

where abs(sum(births? gender = 'M') by name - sum(births? gender = 'F') by name) < (.1*sum(births) by name) and value = 2
SELECT value, 'example' as dim;
"""
    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    query = exec.generate_sql(query)[0]

    assert '."value" = 2' in query, query


def test_aggregate_detection_handling():
    query = """
import names;


SELECT
    name,
    name_gender_neutrality_index
ORDER BY
    name_gender_neutrality_index desc
LIMIT 15
;"""

    env = Environment(working_path=Path(__file__).parent)
    exec = Dialects.DUCK_DB.default_executor(environment=env)
    query = exec.generate_sql(query)[0]
    assert (
        concept_is_relevant(
            env.concepts["name_gender_neutrality_index"],
            others=[env.concepts["name"].reference],
            environment=env,
        )
        is False
    )
    assert """GROUP BY
    1""" in query, query
