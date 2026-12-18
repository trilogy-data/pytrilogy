import re
from pathlib import Path

from pytest import raises

from trilogy import Dialects, Executor
from trilogy.core.exceptions import InvalidSyntaxException, UndefinedConceptException
from trilogy.core.models.environment.environment import Environment
from trilogy.dialect.bigquery import BigqueryDialect

working_path = Path(__file__).parent


def test_adhoc01():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc01.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])

    statement = engine.parse_text(text)[-1]
    generated = BigqueryDialect().compile_statement(statement)
    assert "WITH RECURSIVE" in generated


def test_adhoc02():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc02.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])

    statement = engine.parse_text(text)[-1]
    generated = BigqueryDialect().compile_statement(statement)
    assert "WITH RECURSIVE" in generated, generated
    # The recursive root must join back to the post on `id`, not cross-join: the
    # recursion's grain key `id` is also the post scan's key, so the connector
    # must emit it as the join column (v4 dropped it -> FULL JOIN ... on 1=1).
    assert "1=1" not in generated, generated


def test_adhoc03():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc03.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])

    statement = engine.parse_text(text)[-1]
    generated = BigqueryDialect().compile_statement(statement)
    # TODO: better test
    assert "WITH RECURSIVE" in generated, generated
    # root_parent.* properties join the re-import scan on the recursive root id;
    # the post columns join on the post id — neither should cross-join.
    assert "1=1" not in generated, generated


def test_adhoc04():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc04.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    with raises((InvalidSyntaxException, UndefinedConceptException)):
        engine.parse_text(text)[-1]


def test_adhoc05():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc05.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    engine.parse_text(text)[-1]


def test_adhoc06():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc06.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    engine.parse_text(text)[-1]


def test_adhoc07():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc07.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    statement = engine.parse_text(text)[-1]
    generated = BigqueryDialect().compile_statement(statement)
    # the rank's count is at the select grain, (language, year)
    # (`SelectGrain.bare_is_select_grain`), so it ranks the select's own rows
    assert re.search(
        r"`[a-z]+`\.`github_language` as `github_language`,(?:\s+`[a-z]+`\.`\w+` as `\w+`,)*\s+"
        r"rank\(\) over \(order by `[a-z]+`\.`_virt_agg_count_\d+` desc \) as `popularity_rank`",
        generated,
    ), generated


def test_adhoc08():
    env = Environment(working_path=working_path)
    with open(working_path / "adhoc08.preql") as f:
        text = f.read()
    engine: Executor = Dialects.DUCK_DB.default_executor(environment=env, hooks=[])
    statement = engine.parse_text(text)[-1]
    BigqueryDialect().compile_statement(statement)
