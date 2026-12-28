"""`count(1)` counts its one record. Agent mode raises on it unless
`Parsing.reject_constant_count` says otherwise."""

from dataclasses import replace
from pathlib import Path

import pytest
from click.testing import CliRunner

from trilogy import Dialects, Environment
from trilogy.constants import CONFIG, Parsing, agent_mode_from_env
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.scripts.trilogy import cli

MODEL = """key id int;
const one <- 1;
datasource t (id) grain (id) query '''select 1 as id union all select 2''';
"""
REFUSED = r"count\(grain\(key1, key2\)\)"
CONSTANTS = (
    "count(1)",
    "count(1) by *",
    "count(1) by id",
    "count(1 ? id > 0)",
    "count((1) ? id > 0)",
    "count(1 + 1)",
    "count(one)",
    "count(case when id = 1 then 1 end)",
)


def _count(expression: str, parsing: Parsing | None = None) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    query = executor.parse_text(
        f"{MODEL} select {expression} as c;", parse_config=parsing
    )[-1]
    return [tuple(r) for r in executor.execute_query(query).fetchall()]


@pytest.mark.parametrize("expression", CONSTANTS)
def test_the_setting_decides(expression):
    assert _count(expression, Parsing(reject_constant_count=False))
    with pytest.raises(InvalidSyntaxException, match=REFUSED):
        _count(expression, Parsing(reject_constant_count=True))


@pytest.mark.parametrize(
    "agent_mode,setting,refused",
    [
        (False, None, False),
        (True, None, True),
        (True, False, False),
        (False, True, True),
    ],
)
def test_unset_follows_agent_mode(monkeypatch, agent_mode, setting, refused):
    monkeypatch.setattr(CONFIG, "agent_mode", agent_mode)
    monkeypatch.setattr(
        CONFIG, "parsing", replace(CONFIG.parsing, reject_constant_count=setting)
    )
    if not refused:
        assert _count("count(1)") == [(1,)]
        return
    with pytest.raises(InvalidSyntaxException, match=REFUSED):
        _count("count(1)")


@pytest.mark.parametrize("value,expected", [("1", True), ("0", False), (None, False)])
def test_agent_mode_comes_from_the_environment(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("TRILOGY_AGENT_MODE", raising=False)
    else:
        monkeypatch.setenv("TRILOGY_AGENT_MODE", value)
    assert agent_mode_from_env() is expected


def test_counts_of_rows_pass():
    strict = Parsing(reject_constant_count=True)
    for expression in ("count(id)", "count(grain(id))", "count(id ? id > 1)"):
        assert _count(expression, strict)


def test_an_imported_model_is_not_the_agents(tmp_path: Path):
    (tmp_path / "model.preql").write_text(MODEL + "auto n <- count(1);")
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=tmp_path)
    )
    query = executor.parse_text(
        "import model; select n;", parse_config=Parsing(reject_constant_count=True)
    )[-1]
    assert executor.execute_query(query).fetchall() == [(1,)]


def test_the_agent_flag_refuses_for_its_own_run(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("TRILOGY_AGENT_MODE", raising=False)
    script = tmp_path / "q.preql"
    script.write_text(f"{MODEL} select count(1) as c;")
    refused = CliRunner().invoke(cli, ["--agent", "run", str(script), "duck_db"])
    assert refused.exit_code != 0
    assert "does not identify rows" in refused.output
    assert not CONFIG.agent_mode
    human = CliRunner().invoke(cli, ["run", str(script), "duck_db"])
    assert human.exit_code == 0, human.output
