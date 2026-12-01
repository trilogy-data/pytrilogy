import sys
from pathlib import Path

import pytest

from trilogy import Dialects, Environment
from trilogy.dialect import python_source
from trilogy.dialect.config import DuckDBConfig
from trilogy.dialect.python_source import (
    PythonDatasourceError,
    ask_contract,
    declared_contract,
    source_contract,
)
from trilogy.io.contract import CONTRACT_FLAG, REQUEST_FLAG
from trilogy.io.errors import ContractError

SCRIPT = Path(__file__).parent / "legacy_contract_source.py"

MODEL = """
key id int;
property id.state string;
property id.label string;

datasource legacy (id: id, state: state, label: label)
grain (id)
file `./legacy_contract_source.py`;
"""

NORTH = "where label = 'north side' select id, label order by id asc;"

DECLARING = """# /// script
# requires-python = ">=3.11"
# dependencies = ["pytrilogy"]
#
# [tool.trilogy]
# contract = 2
# ///
"""


@pytest.fixture(autouse=True)
def forgotten(monkeypatch):
    monkeypatch.setattr(python_source, "_DECLARED", {})
    monkeypatch.setattr(python_source, "_ANSWERED", {})


@pytest.fixture
def launches(monkeypatch) -> list[str]:
    """Run a tmp script with this interpreter rather than uv, counting runs."""
    seen: list[str] = []

    def command(script: str, args: str = "") -> list[str]:
        seen.append(args)
        return [sys.executable, script, args]

    monkeypatch.setattr(python_source, "build_script_command", command)
    return seen


def script(tmp_path: Path, body: str, name: str = "s.py") -> str:
    path = tmp_path / name
    path.write_text(body, encoding="utf-8")
    return str(path)


def test_a_script_declares_its_contract_in_its_inline_metadata(tmp_path: Path):
    assert declared_contract(script(tmp_path, DECLARING)) == 2


@pytest.mark.parametrize(
    "body",
    [
        "print('no metadata')\n",
        '# /// script\n# dependencies = ["pytrilogy"]\n# ///\n',
        "# /// script\n# [tool.trilogy]\n# contract = 'two'\n# ///\n",
        "# /// script\n# this is not toml\n# ///\n",
    ],
    ids=["no-block", "no-table", "not-an-int", "not-toml"],
)
def test_a_script_that_declares_nothing_usable_declares_nothing(
    tmp_path: Path, body: str
):
    assert declared_contract(script(tmp_path, body)) is None


def test_only_a_python_script_can_declare(tmp_path: Path):
    assert declared_contract(script(tmp_path, DECLARING, "source.exe")) is None
    assert declared_contract(str(tmp_path / "missing.py")) is None


def test_an_edited_script_is_read_again(tmp_path: Path):
    path = script(tmp_path, "print('contract 1')\n")
    assert declared_contract(path) is None
    script(tmp_path, DECLARING)
    assert declared_contract(path) == 2


def test_a_declared_contract_is_never_asked_for(tmp_path: Path, launches):
    assert source_contract(script(tmp_path, DECLARING)) == 2
    assert launches == []


def test_an_undeclared_python_script_is_contract_1_and_never_run(
    tmp_path: Path, launches
):
    assert source_contract(script(tmp_path, "print('{\"contract\":2}')")) == 1
    assert launches == []


@pytest.mark.parametrize(
    "body, expected",
    [
        ("print('{\"contract\":2}')", 2),
        ("print('{\"contract\":7}')", 7),
        ("raise SystemExit(2)", 1),
        ("print('rows, not an answer')", 1),
        ("print('[2]')", 1),
        ('print(\'{"contract":"2"}\')', 1),
        ("import sys; sys.stdout.buffer.write(b'\\xff\\xfe')", 1),
    ],
    ids=["answers", "newer", "refuses", "ignores", "not-object", "not-int", "binary"],
)
def test_a_source_is_asked_and_anything_but_the_answer_is_contract_1(
    tmp_path: Path, launches, body: str, expected: int
):
    assert ask_contract(script(tmp_path, body)) == expected
    assert launches == [CONTRACT_FLAG]


def test_a_source_that_cannot_start_is_contract_1(tmp_path: Path, monkeypatch):
    missing = str(tmp_path / "nowhere" / "source")
    monkeypatch.setattr(
        python_source, "build_script_command", lambda script, args="": [script, args]
    )
    assert ask_contract(missing) == 1


def test_a_binary_is_asked_once_per_version_of_its_file(tmp_path: Path, launches):
    path = script(tmp_path, "print('{\"contract\":2}')", "source")
    assert [source_contract(path), source_contract(path)] == [2, 2]
    assert len(launches) == 1
    script(tmp_path, "raise SystemExit(2)  # downgraded", "source")
    assert source_contract(path) == 1
    assert len(launches) == 2


@pytest.fixture
def executor():
    built = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=SCRIPT.parent),
        conf=DuckDBConfig(enable_python_datasources=True),
    )
    built.parse_text(MODEL)
    return built


def test_an_undeclared_source_is_not_asked_and_is_sent_plain_flags(
    executor, tmp_path: Path, monkeypatch
):
    log = tmp_path / "runs.log"
    monkeypatch.setenv("TRILOGY_TEST_INVOCATION_LOG", str(log))

    rows = executor.execute_text(NORTH)[-1].fetchall()
    assert rows == [(i, "north side") for i in range(0, 40, 2)]
    assert log.read_text().splitlines() == [""]
    assert REQUEST_FLAG not in "\n".join(executor.generate_sql(NORTH))


def test_a_limit_that_needed_the_envelope_stays_in_sql_with_its_filter(executor):
    query = "where label = 'north side' select id order by id desc limit 3;"
    assert executor.execute_text(query)[-1].fetchall() == [(38,), (36,), (34,)]
    sql = "\n".join(executor.generate_sql(query))
    assert "--limit" not in sql and REQUEST_FLAG not in sql


def test_an_undeclared_source_cannot_take_an_arg_no_shell_passes(executor):
    executor.parse_text(
        "key cid int;\ndatasource needs_args (id: cid) grain (cid) "
        "file `./legacy_contract_source.py`('north side');"
    )
    with pytest.raises(ContractError, match="contract = 2"):
        executor.execute_text("select cid;")


def test_the_reason_is_not_offered_for_a_failure_the_source_reported():
    stderr = 'trilogy-io-error: {"type":"ContractError","message":"--request x"}\n'
    reported = PythonDatasourceError("s.py", 65, stderr)
    assert "older trilogy.io" not in str(reported)
    refused = PythonDatasourceError("s.py", 2, "error: unrecognized: --request x")
    assert "older trilogy.io" in str(refused)
