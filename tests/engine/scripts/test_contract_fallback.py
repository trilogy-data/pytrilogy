from pathlib import Path

import pytest

from trilogy import Dialects, Environment
from trilogy.dialect import python_source
from trilogy.dialect.config import DuckDBConfig
from trilogy.dialect.python_source import (
    PythonDatasourceError,
    flag_refused,
    rejected_flag,
    stop_offering,
)
from trilogy.io.contract import ARG_B64_FLAG, FILTER_B64_FLAG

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


@pytest.mark.parametrize(
    "stderr",
    [
        f"usage: x\nx: error: unrecognized arguments: {FILTER_B64_FLAG} eyJ\n",
        f"error: unexpected argument '{FILTER_B64_FLAG}' found\n",
        f"Error: No such option: {FILTER_B64_FLAG}\n",
        f"ValueError: invalid source arguments: '{FILTER_B64_FLAG} eyJ'",
    ],
    ids=["argparse", "clap", "click", "vgi-resident"],
)
def test_every_parser_refusal_reads_as_a_rejected_flag(stderr: str):
    assert rejected_flag(stderr) == FILTER_B64_FLAG


def test_a_failure_that_only_mentions_the_flag_is_not_a_refusal():
    assert rejected_flag(f"KeyError: 'label' while handling {FILTER_B64_FLAG}") is None
    assert rejected_flag("x: error: unrecognized arguments: --some-other-flag") is None


@pytest.fixture
def refusals(monkeypatch):
    registry: dict = {}
    monkeypatch.setattr(python_source, "_REFUSED", registry)
    return registry


def refusal(script: Path, flag: str) -> PythonDatasourceError:
    return PythonDatasourceError(
        str(script), 2, f"error: unrecognized arguments: {flag} eyJ"
    )


def test_a_droppable_flag_is_withdrawn_once(refusals, tmp_path: Path):
    script = tmp_path / "s.py"
    script.write_text("")
    assert stop_offering(refusal(script, FILTER_B64_FLAG))
    assert flag_refused(str(script), FILTER_B64_FLAG)
    assert not stop_offering(refusal(script, FILTER_B64_FLAG))


def test_an_edited_script_is_offered_the_flag_again(refusals, tmp_path: Path):
    script = tmp_path / "s.py"
    script.write_text("")
    stop_offering(refusal(script, FILTER_B64_FLAG))
    script.write_text("# upgraded")
    assert not flag_refused(str(script), FILTER_B64_FLAG)


def test_a_missing_script_is_remembered_by_its_path(refusals, tmp_path: Path):
    script = tmp_path / "gone.py"
    assert stop_offering(refusal(script, FILTER_B64_FLAG))
    assert flag_refused(str(script), FILTER_B64_FLAG)


def test_a_required_flag_is_never_withdrawn(refusals, tmp_path: Path):
    script = tmp_path / "s.py"
    script.write_text("")
    error = refusal(script, ARG_B64_FLAG)
    assert not stop_offering(error)
    assert "older trilogy.io" in str(error)


@pytest.fixture
def executor(refusals):
    built = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=SCRIPT.parent),
        conf=DuckDBConfig(enable_python_datasources=True),
    )
    built.parse_text(MODEL)
    return built


def test_a_source_predating_encoded_filters_still_answers(
    executor, tmp_path: Path, monkeypatch
):
    log = tmp_path / "runs.log"
    monkeypatch.setenv("TRILOGY_TEST_INVOCATION_LOG", str(log))
    assert FILTER_B64_FLAG in "\n".join(executor.generate_sql(NORTH))

    rows = executor.execute_text(NORTH)[-1].fetchall()
    assert rows == [(i, "north side") for i in range(0, 40, 2)]
    first, retry = log.read_text().splitlines()
    assert FILTER_B64_FLAG in first and FILTER_B64_FLAG not in retry

    assert flag_refused(str(SCRIPT), FILTER_B64_FLAG)
    assert FILTER_B64_FLAG not in "\n".join(executor.generate_sql(NORTH))
    executor.execute_text(NORTH)
    assert len(log.read_text().splitlines()) == 3


def test_a_limit_that_rode_on_an_encoded_filter_comes_home_with_it(executor):
    query = "where label = 'north side' select id order by id desc limit 3;"
    assert executor.execute_text(query)[-1].fetchall() == [(38,), (36,), (34,)]
    sql = "\n".join(executor.generate_sql(query))
    assert "--limit" not in sql and FILTER_B64_FLAG not in sql


def test_a_source_predating_static_args_fails_with_the_reason(executor):
    executor.parse_text(
        "key cid int;\ndatasource needs_args (id: cid) grain (cid) "
        "file `./legacy_contract_source.py` args ('north side');"
    )
    with pytest.raises(PythonDatasourceError, match="older trilogy.io"):
        executor.execute_text("select cid;")
