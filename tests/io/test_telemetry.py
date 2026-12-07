import json
from pathlib import Path

import pytest

from trilogy.io import run
from trilogy.io.errors import SCRIPT_ERROR_EXIT_CODE
from trilogy.io.telemetry import SPOOL_ENV, reporting, write_record


def rows():
    return [{"id": 1}, {"id": 2}, {"id": 3}]


def boom():
    raise ValueError("no upstream")


def records(spool: Path) -> list[dict]:
    return [json.loads(p.read_text()) for p in sorted(spool.glob("*.json"))]


@pytest.fixture
def spool(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    directory = tmp_path / "spool"
    directory.mkdir()
    monkeypatch.setenv(SPOOL_ENV, str(directory))
    return directory


def test_a_run_reports_its_rows(spool: Path, tmp_path: Path):
    out = tmp_path / "out.arrow"
    assert run(rows, argv=["--limit", "2", "--output", str(out)]) == 0
    (record,) = records(spool)
    assert record["rows"] == 2 and record["error"] is None
    assert record["version"] == 1 and record["source"] is None
    assert 0 < record["start_ns"] <= record["end_ns"]
    assert list(spool.glob("*.part")) == []


def test_a_named_source_reports_its_name(spool: Path, tmp_path: Path):
    out = tmp_path / "out.arrow"
    assert run({"a": rows}, argv=["--source", "a", "--output", str(out)]) == 0
    assert records(spool)[0]["source"] == "a"


def test_a_failed_run_reports_its_error(spool: Path, tmp_path: Path, capsys):
    out = tmp_path / "out.arrow"
    assert run(boom, argv=["--output", str(out)]) == SCRIPT_ERROR_EXIT_CODE
    (record,) = records(spool)
    assert record["error"] == "ValueError: no upstream" and record["rows"] is None


def test_describe_and_contract_are_not_runs(spool: Path, capsys):
    assert run(rows, argv=["--describe"]) == 0
    assert run(rows, argv=["--contract"]) == 0
    assert records(spool) == []


def test_nothing_is_written_unasked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv(SPOOL_ENV, raising=False)
    with reporting("a") as report:
        report.rows = 1
    assert list(tmp_path.iterdir()) == []


def test_an_unwritable_spool_does_not_fail_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv(SPOOL_ENV, str(tmp_path / "missing"))
    assert run(rows, argv=["--output", str(tmp_path / "out.arrow")]) == 0
    write_record(str(tmp_path / "missing"), {"rows": 1})
