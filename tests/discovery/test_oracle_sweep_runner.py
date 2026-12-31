import os
import shutil
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from local_scripts.oracle_sweep import runner
from trilogy.execution.validation.environment import validate_environment

OK = {"sql": "a", "summary": 1, "scans": 1, "joins": 2, "ctes": 3, "status": "ok"}


def test_parse_seeds():
    assert runner.parse_seeds("5,1:3,2") == [1, 2, 5]


def test_parse_seeds_file(tmp_path: Path):
    path = tmp_path / "seeds.txt"
    path.write_text("9 3\n3\n")
    assert runner.parse_seeds(f"@{path}") == [3, 9]


def test_shards_split_the_seeds_by_chunk():
    seeds = runner.parse_seeds("100:1100")
    shards = [runner.shard_seeds(seeds, f"{i}/3") for i in range(3)]
    assert sorted(s for shard in shards for s in shard) == seeds
    assert shards[0] == [*range(100, 250), *range(750, 1000)]
    assert all(len({s // runner.CHUNK % 3 for s in shard}) == 1 for shard in shards)


def test_an_export_is_joined_and_imported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(runner, "CACHE", tmp_path / "cache")
    monkeypatch.setattr(runner, "_git", lambda *args: "abc123")
    seeds = runner.parse_seeds("0:500")
    for i in range(2):
        records = {
            (s, "base"): {**OK, "seed": s, "model": "base"}
            for s in runner.shard_seeds(seeds, f"{i}/2")
        }
        runner.export_records(tmp_path / f"s{i}", "filters", "0:500", records, False)
    meta = runner.join_exports([tmp_path / "s0", tmp_path / "s1"], tmp_path / "all")
    assert meta["sha"] == "abc123"
    _, count = runner.import_records(tmp_path / "all")
    assert count == 500
    cached = next((tmp_path / "cache" / "results").glob("abc123-filters-*.jsonl"))
    assert set(runner.read_records(cached)) == {(s, "base") for s in seeds}

    monkeypatch.setattr(runner, "generator_probe", lambda family, seeds: "other")
    with pytest.raises(SystemExit, match="generators here differ"):
        runner.import_records(tmp_path / "all")


def test_compare_names_what_moved():
    base = {
        (1, "base"): OK,
        (2, "base"): OK,
        (3, "base"): {"status": "raise", "error": "x"},
        (4, "base"): {"status": "raise", "error": "x"},
    }
    new = {
        (1, "base"): {**OK, "sql": "b", "summary": 0, "scans": 2, "joins": 1},
        (2, "base"): {**OK, "status": "wrong"},
        (3, "base"): OK,
        (4, "base"): {"status": "raise", "error": "x"},
    }
    moved = runner.compare(base, new)
    assert moved["broken"] == [(2, "base")]
    assert moved["fixed"] == [(3, "base")]
    assert moved["still_bad"] == [(4, "base")]
    assert moved["sql_changed"] == [(1, "base")]
    assert moved["summary_lost"] == moved["summary_lost_more_scans"] == [(1, "base")]
    assert moved["fewer_joins"] == [(1, "base")]
    assert not runner.report(base, new)


@pytest.mark.skipif(
    not hasattr(signal, "SIGALRM"), reason="the deadline is a no-op without SIGALRM"
)
def test_deadline_ends_a_plan_that_loops():
    with pytest.raises(TimeoutError, match="no plan in 1s"), runner._deadline(1):
        while True:
            pass


def test_deadline_without_sigalrm_ends_a_plan_that_loops(
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.delattr(runner.signal, "SIGALRM", raising=False)
    with pytest.raises(TimeoutError, match="no plan in 1s"), runner._deadline(1):
        while True:
            pass


def test_records_round_trip(tmp_path: Path):
    records = {(2, "base"): {"seed": 2, "model": "base", **OK}}
    runner.write_records(tmp_path / "r.jsonl", records.values())
    assert runner.read_records(tmp_path / "r.jsonl") == records


def test_sweep_matches_the_oracle_whatever_the_jobs():
    seeds = [*range(24), 38477, 69075]
    one = runner.sweep("spellings", seeds, jobs=1, quiet=True, cache=False)
    two = runner.sweep("spellings", seeds, jobs=2, quiet=True, cache=False)
    assert one == two
    assert {r["status"] for r in one.values()} <= {"ok", "rejected"}
    assert one[(38477, "summary")]["summary"] and not one[(38477, "base")]["summary"]


@pytest.mark.skipif(
    not shutil.which("git") or not (runner.REPO / ".git").exists(),
    reason="needs the git checkout",
)
def test_a_ref_is_swept_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(runner, "CACHE", tmp_path)
    seeds = list(range(12))
    base = runner.sweep("first", seeds, ref="HEAD", jobs=1, quiet=True)
    new = runner.sweep("first", seeds, jobs=1, quiet=True, proven=base)
    assert runner.compare(base, new)["broken"] == []
    monkeypatch.setattr(runner, "_sweep", None)
    assert runner.sweep("first", seeds, ref="HEAD", jobs=1, quiet=True) == base
    assert runner.sweep("first", seeds, jobs=1, quiet=True) == new


def test_a_killed_sweep_resumes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(runner, "CACHE", tmp_path)
    monkeypatch.setattr(runner, "CHUNK", 4)
    whole = runner.sweep("first", list(range(8)), jobs=1, quiet=True, cache=False)
    append = runner.append_records

    def die_after_one_chunk(path: Path, records: list[runner.Record]) -> None:
        append(path, records)
        with path.open("a") as f:
            f.write('{"seed": 4, "mod')
        raise KeyboardInterrupt

    monkeypatch.setattr(runner, "append_records", die_after_one_chunk)
    with pytest.raises(KeyboardInterrupt):
        runner.sweep("first", list(range(8)), jobs=1, quiet=True)
    monkeypatch.setattr(runner, "append_records", append)
    ran: list[list[int]] = []
    inner = runner._sweep

    def record_seeds(family: str, seeds: list[int], *args: object) -> object:
        ran.append(seeds)
        return inner(family, seeds, *args)

    monkeypatch.setattr(runner, "_sweep", record_seeds)
    assert runner.sweep("first", list(range(8)), jobs=1, quiet=True) == whole
    assert ran == [[4, 5, 6, 7]]


def test_tree_states_are_pruned(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(runner, "TREE_STATES", 1)
    for name in ("tree-a-first-x.jsonl", "tree-b-first-x.jsonl", "abc-first-x.jsonl"):
        (tmp_path / name).write_text("")
    runner._prune_tree_states(tmp_path)
    assert len(list(tmp_path.glob("tree-*.jsonl"))) == 1
    assert (tmp_path / "abc-first-x.jsonl").exists()


def test_a_sweep_caches_without_a_lock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(runner, "CACHE", tmp_path)
    monkeypatch.setitem(sys.modules, "fcntl", None)
    seeds = list(range(4))
    first = runner.sweep("first", seeds, jobs=1, quiet=True)
    monkeypatch.setattr(runner, "_sweep", None)
    assert runner.sweep("first", seeds, jobs=1, quiet=True) == first


def test_a_run_names_its_bad_seeds(capsys: pytest.CaptureFixture[str]):
    records = {
        (3, "base"): {"seed": 3, "model": "base", **OK},
        (5, "summary"): {"seed": 5, "model": "summary", **OK, "status": "wrong"},
        (7, "base"): {"seed": 7, "model": "base", "status": "raise", "error": "boom"},
    }
    assert runner.print_bad("first", records) == 2
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("wrong 5:summary  select ")
    assert out[1].startswith("raise 7:base  ") and out[1].endswith("boom")


def test_more_work_fails_unless_accepted(tmp_path: Path):
    base = {
        (1, "base"): OK,
        (2, "base"): OK,
        (3, "base"): OK,
        (4, "base"): {**OK, "status": "wrong"},
    }
    new = {
        (4, "base"): {**OK, "sql": "e", "joins": OK["joins"] + 1},
        (1, "base"): {**OK, "sql": "b", "joins": OK["joins"] + 1},
        (2, "base"): {**OK, "sql": "c", "scans": OK["scans"] + 1},
        (3, "base"): {**OK, "sql": "d", "joins": OK["joins"] - 1},
    }
    assert not runner.report(base, new)
    moved = runner.compare(base, new)
    right = {(1, "base"), (2, "base"), (3, "base")}
    assert runner.unaccepted(moved, {}, right) == [(1, "base"), (2, "base")]
    path = tmp_path / "accepted.json"
    path.write_text('{"joins": {"1": "FINAL needs the side", "2": " "}}')
    accepted = runner.accepted_regressions("joins", path)
    assert accepted == {1: "FINAL needs the side"}
    assert runner.unaccepted(moved, accepted, right) == [(2, "base")]
    assert runner.accepted_regressions("filters", path) == {}


def test_the_accepted_regressions_parse():
    for family in runner.FAMILIES:
        runner.accepted_regressions(family)


def test_drift_names_what_the_hash_seed_changed(capsys: pytest.CaptureFixture[str]):
    first = {
        (1, "base"): OK,
        (2, "base"): OK,
        (3, "base"): {"status": "raise", "error": "x"},
        (4, "base"): {"status": "raise", "error": "y"},
    }
    second = {
        (1, "base"): OK,
        (2, "base"): {**OK, "sql": "b"},
        (3, "base"): OK,
        (4, "base"): {"status": "raise", "error": "z"},
    }
    assert runner.drift([first, second]) == [(2, "base"), (3, "base")]
    assert runner.print_drift("first", [first, second]) == 2
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("drift 2:base  ok a / ok b  select ")
    assert out[1].startswith("drift 3:base  raise - / ok a  select ")


def _child_hash() -> str:
    return subprocess.run(
        [sys.executable, "-c", "print(hash('trilogy'))"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def test_a_child_process_takes_the_hash_seed(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("PYTHONHASHSEED", raising=False)
    with runner._hash_seed("3"):
        three = _child_hash()
        assert _child_hash() == three
    with runner._hash_seed("4"):
        assert _child_hash() != three
    assert "PYTHONHASHSEED" not in os.environ


def test_hash_seed_sweeps_agree_on_main():
    runs = runner.hash_seed_sweeps(
        "first", list(range(6)), ["0", "7"], jobs=1, quiet=True
    )
    assert len(runs) == 2 and runs[0].keys() == runs[1].keys()
    assert runner.drift(runs) == []


@pytest.mark.parametrize(
    "family, model",
    [
        (f, m)
        for f in runner.FAMILIES
        for m in runner.family_models(f)
        if runner._model_text(f, m)
    ],
)
def test_a_family_model_holds_what_it_declares(family: str, model: str):
    executor, pristine = runner._executor(family, model)
    results = validate_environment(pristine, exec=executor, generate_only=True)
    assert results
    assert not [str(r.result) for r in results if r.result]
