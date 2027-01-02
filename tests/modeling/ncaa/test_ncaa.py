import re
from pathlib import Path

from pytest import raises

from tests.bigquery_support import offline_bigquery_executor
from trilogy import Dialects, Executor
from trilogy.core.exceptions import (
    DisconnectedConceptsException,
    UndefinedConceptException,
)
from trilogy.core.models.build.datasource import BuildUnionDatasource
from trilogy.core.models.build.factory.factory import Factory
from trilogy.core.models.environment.environment import Environment
from trilogy.core.processing.node_generators.select_helpers.datasource_injection import (
    get_union_sources,
)
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    create_union_datasource_candidate,
)

working_path = Path(__file__).parent


def test_union_node():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc01.preql") as f:
        text = f.read()

    env.parse(text)

    factory = Factory(environment=env)

    datasources = [factory.build(x) for x in env.datasources.values()]
    team_name = factory.build(env.concepts["team_name"])
    union = get_union_sources(datasources)
    assert len(union) == 1, "Union sources should return a single source for team_name"
    datasource = union[0]
    build_env = factory.build(env)

    bcandidate, _group, _count = create_union_datasource_candidate(
        datasource=BuildUnionDatasource(children=datasource),
        all_concepts=[team_name],
        environment=build_env,
        datasources=datasources,
        depth=0,
        conditions=None,
    )

    assert bcandidate.partial_concepts == []


def test_adhoc01():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc01.preql") as f:
        text = f.read()

    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])

    sql = engine.generate_sql(text)[0]
    # is_home = true means the away source (complete where is_home = false) is mutually
    # exclusive with the query filter; only the home branch should appear in the SQL.
    assert (
        """bigquery-public-data"."ncaa_basketball"."mbb_games_sr" as "home_team_games_sr"""
        in sql
    )
    assert "away_team_games_sr" not in sql
    assert "'NCAA MEN'" in sql


def test_adhoc02():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc02.preql") as f:
        text = f.read()

    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    with raises(DisconnectedConceptsException):
        engine.generate_sql(text)[0]


def test_adhoc03():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc03.preql") as f:
        text = f.read()

    engine: Executor = offline_bigquery_executor(environment=env, hooks=[])
    env, queries = env.parse(text)

    select = queries[-1]
    for aggregate in [
        # 'home_wins',
        # 'away_wins',
        "local.home_games",
        "local.away_games",
    ]:
        print(select.local_concepts[aggregate])
        assert select.local_concepts[aggregate].grain.components == {
            "game_tall.team.name"
        }, env.concepts[aggregate]
    generated = engine.generate_sql(text)[0]
    assert "on 1=1" not in generated, generated


def test_adhoc04():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc04.preql") as f:
        text = f.read()

    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    env, _queries = env.parse(text)
    generated = engine.generate_sql(text)[0]

    assert '"game_tall_is_home" = False THEN 1 ELSE NULL END' in generated, generated


def test_adhoc05():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc05.preql") as f:
        text = f.read()

    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    env, queries = env.parse(text)
    assert env.concepts["team_id"].grain.components == {"game_tall.team.id"}
    assert env.concepts["win_rate_difference"].grain.components == {
        "game_tall.team.id"
    }, env.concepts["win_rate_difference"]
    assert queries[-1].grain.components == {
        "game_tall.team.id",
    }, queries[-1].grain.components
    engine.generate_sql(text)[0]


def test_adhoc06():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc06.preql") as f:
        text = f.read()

    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    env, _queries = env.parse(text)
    # the filter names `is_home` without its namespace
    with raises(UndefinedConceptException):
        engine.generate_sql(text)[0]


def test_adhoc07():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc07.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    env, _queries = env.parse(text)
    assert env.concepts["scoring_criteria"].grain.components == {
        "player.full_name"
    }, env.concepts["scoring_criteria"].grain.components
    generated = engine.generate_sql(text)[0]

    # Validate the window's order-by ranks by the `eligible` flag then the
    # sum/count ratio. The user-named `eligible` concept is materialized as an
    # upstream column and referenced by name; the column IS
    # `CASE WHEN count(game_id) > 10 THEN 1 ELSE 0 END`. Don't pin the upstream
    # CTE name (merge_aggregate may fold it).
    eligible_term = r'"\w+"\."eligible"'
    pattern = re.compile(
        r"rank\(\) over \(order by "
        + eligible_term
        + r'\s*desc,\s*"\w+"\."_virt_agg_sum_\d+"\s*/\s*nullif\("\w+"\."_virt_agg_count_\d+", 0\)'
        r'\s*desc\s*\) as "player_rank"',
        re.MULTILINE,
    )
    assert pattern.search(generated), generated.strip()


def test_adhoc08():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc08.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    env, _queries = env.parse(text)
    generated = engine.generate_sql(text)[0]
    # The planner used to construct a FULL JOIN between a "dimensions" branch
    # and a "counts" branch, joining on shot_display (nullable) with plain `=`,
    # which produced spurious duplicate rows for shot_display IS NULL combos.
    # The current planner sources both via a single GROUP BY, no FULL JOIN
    # required. Guard against re-introducing the buggy shape.
    assert "FULL JOIN" not in generated.upper(), generated


def test_adhoc9():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc09.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    env, _queries = env.parse(text)
    generated = engine.generate_sql(text)[0]
    pattern = r'"wakeful"."_virt_agg_sum_1889332829440409" as "_virt_agg_sum_1889332829440409"'

    assert not re.search(pattern, generated), generated


def test_adhoc10():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc10.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    env, _queries = env.parse(text)
    engine.generate_sql(text)[0]


def test_adhoc11():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc11.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    env, _queries = env.parse(text)
    generated = engine.generate_sql(text)[0]

    assert "UNION ALL" in generated, generated
