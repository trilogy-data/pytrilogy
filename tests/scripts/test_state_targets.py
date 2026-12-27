import json
import shutil
from pathlib import Path

import duckdb
import pytest
from click.testing import CliRunner

from trilogy.scripts import state_targets
from trilogy.scripts.state_targets import (
    THREADS_PER_PROCESS,
    process_count,
    read_targets,
)
from trilogy.scripts.trilogy import cli

PYTRILOGY_ROOT = Path(__file__).parents[2]

MODEL = """param part string;

key id int;
property id.ts datetime;

root datasource src (id: id, ts: ts)
grain (id)
file f`src_{part}.parquet`;

datasource built (id: id, ts: ts)
grain (id)
file f`built_{part}.parquet`
freshness by ts;
"""

SCRIPT_MODEL = """param part string;

key id int;
property id.ts datetime;
property <*>.through datetime;

root datasource probe (through: through)
file `./probe.py`(part);

root datasource src (id: id, ts: ts)
grain (id)
file f`src_{part}.parquet`;

datasource built (id: id, ts: ts, seen: through)
grain (id)
file f`seen_{part}.parquet`
freshness by through;
"""

SCRIPT = """# /// script
# requires-python = ">=3.10"
# dependencies = ["pyarrow"]
#
# [tool.trilogy]
# contract = 2
# ///
import os
from datetime import datetime

import pyarrow as pa
from trilogy.io import run

with open({log!r}, "a") as log:
    log.write(f"{{os.getpid()}}\\n")


def through(args):
    if args[0] == "bad":
        raise ValueError("no such part")
    return pa.table({{"through": [datetime(2024, 1, int(args[0]))]}})


if __name__ == "__main__":
    raise SystemExit(run(through))
"""


def write_parquet(path: Path, day: int, extra: str = "") -> None:
    duckdb.sql(
        f"copy (select 1::int as id, timestamp '2024-01-{day:02} 00:00:00' as ts{extra})"
        f" to '{path.as_posix()}' (format parquet)"
    )


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "trilogy.toml").write_text(
        '[engine]\ndialect = "duck_db"\n'
        "[engine.config]\nenable_python_datasources = true\n"
    )
    (tmp_path / "model.preql").write_text(MODEL)
    for part, built_day in (("same", 5), ("behind", 2)):
        write_parquet(tmp_path / f"src_{part}.parquet", 5)
        write_parquet(tmp_path / f"built_{part}.parquet", built_day)
    write_parquet(tmp_path / "src_missing.parquet", 5)
    return tmp_path


def target(part: str, entrypoint: str = "model.preql") -> dict:
    return {"key": part, "entrypoint": entrypoint, "params": {"part": part}}


def judge(workspace: Path, targets: list[dict], *flags: str) -> dict[str, dict]:
    (workspace / "targets.json").write_text(json.dumps(targets))
    result = CliRunner().invoke(
        cli,
        ["state", "--targets", "targets.json", "--verdicts", "out/v.jsonl", *flags],
    )
    assert result.exit_code == 0, result.output
    lines = (workspace / "out/v.jsonl").read_text().splitlines()
    return {line["key"]: line for line in map(json.loads, lines)}


def refresh_exit(target: dict) -> int:
    params = [f"--param={k}={v}" for k, v in target["params"].items()]
    return (
        CliRunner()
        .invoke(cli, ["refresh", "--dry-run", *params, target["entrypoint"]])
        .exit_code
    )


def test_verdicts_match_refresh(workspace):
    (workspace / "broken.preql").write_text("this is not trilogy")
    (workspace / "tree").mkdir()
    (workspace / "tree/a.preql").write_text(MODEL)
    for name in ("src_same", "built_same"):
        shutil.copy(workspace / f"{name}.parquet", workspace / "tree")
    targets = [
        target("same"),
        target("behind"),
        target("missing"),
        {**target("same", "tree"), "key": "directory"},
        {**target("same", "broken.preql"), "key": "broken"},
        {**target("same", "absent.preql"), "key": "absent"},
        {"key": "unset", "entrypoint": "model.preql"},
    ]
    verdicts = judge(workspace, targets, "-p", "2")
    assert {key: line["verdict"] for key, line in verdicts.items()} == {
        "same": "fresh",
        "behind": "stale",
        "missing": "stale",
        "directory": "fresh",
        "broken": "unknown",
        "absent": "unknown",
        "unset": "unknown",
    }, verdicts
    assert "built" in verdicts["behind"]["reason"]
    # 2 is refresh's "nothing was stale".
    for entry in targets[:5]:
        fresh = verdicts[entry["key"]]["verdict"] == "fresh"
        assert (refresh_exit(entry) == 2) is fresh, entry["key"]


def test_a_directory_with_nothing_to_judge_against_is_not_fresh(workspace):
    """What `refresh` refuses to call up to date. Read as fresh, its run is skipped."""
    (workspace / "tree").mkdir()
    model = MODEL.replace("root datasource", "datasource")
    (workspace / "tree/a.preql").write_text(model)
    for name in ("src_same", "built_same"):
        duckdb.sql(
            "copy (select 1::int as id, null::timestamp as ts where false)"
            f" to '{(workspace / 'tree' / name).as_posix()}.parquet' (format parquet)"
        )
    entry = {**target("same", "tree"), "key": "directory"}
    assert judge(workspace, [entry])["directory"]["verdict"] == "unknown"
    assert refresh_exit(entry) == 1


def test_one_target_does_not_leak_into_the_next(workspace):
    other = MODEL.replace("built", "other")
    (workspace / "other.preql").write_text(other)
    write_parquet(workspace / "other_same.parquet", 1)
    targets = [
        {**target("same", entrypoint), "key": f"{entrypoint}{i}"}
        for i in range(4)
        for entrypoint in ("model.preql", "other.preql")
    ]
    verdicts = judge(workspace, targets, "-p", "1")
    assert {k: v["verdict"] for k, v in verdicts.items()} == {
        t["key"]: "fresh" if t["entrypoint"] == "model.preql" else "stale"
        for t in targets
    }


@pytest.mark.skipif(shutil.which("uv") is None, reason="needs uv")
def test_a_script_is_loaded_once_for_many_targets(workspace, monkeypatch):
    # Stands in for the pytrilogy a script lists in its dependencies.
    monkeypatch.setenv("PYTHONPATH", str(PYTRILOGY_ROOT))
    log = workspace / "loads.log"
    (workspace / "probe.py").write_text(SCRIPT.format(log=str(log)))
    (workspace / "scripted.preql").write_text(SCRIPT_MODEL)
    seen = ", timestamp '2024-01-05 00:00:00' as seen"
    for part in ("3", "5", "9", "bad"):
        write_parquet(workspace / f"src_{part}.parquet", 5)
        write_parquet(workspace / f"seen_{part}.parquet", 5, seen)
    verdicts = judge(
        workspace,
        [target(part, "scripted.preql") for part in ("3", "bad", "5", "9")],
        "-p",
        "1",
    )
    assert {key: line["verdict"] for key, line in verdicts.items()} == {
        "3": "fresh",
        "5": "fresh",
        "9": "stale",
        "bad": "unknown",
    }
    assert "no such part" in verdicts["bad"]["reason"]
    assert len(log.read_text().splitlines()) == 1


def test_time_limit_leaves_the_rest_undecided(workspace):
    assert judge(workspace, [target("same")], "--time-limit", "0") == {}


@pytest.mark.parametrize(
    "flags",
    [["--targets", "targets.json"], ["--verdicts", "v"], ["--time-limit", "5"]],
)
def test_flags_go_together(workspace, flags):
    (workspace / "targets.json").write_text("[]")
    assert CliRunner().invoke(cli, ["state", *flags]).exit_code == 2


def test_targets_file_is_checked(tmp_path):
    path = tmp_path / "targets.json"
    path.write_text(json.dumps([target("a"), target("a")]))
    with pytest.raises(ValueError, match="repeats 1"):
        read_targets(path)
    path.write_text("{}")
    with pytest.raises(ValueError, match="JSON list"):
        read_targets(path)


def test_process_count(monkeypatch):
    monkeypatch.setattr(state_targets.os, "cpu_count", lambda: 4)
    assert process_count(1, 1) == 1
    assert process_count(THREADS_PER_PROCESS + 1, 100) == 2
    assert process_count(1000, 5000) == 4
    assert process_count(1000, 3) == 1
