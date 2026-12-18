"""A refresh reads each piece of state once.

The snapshot written when a run ends reuses what the run's own plan read and
re-reads only what the run built, so a run with nothing to do costs one look at
the warehouse, not two.
"""

import json
from datetime import datetime
from pathlib import Path

import duckdb
import pytest
from click.testing import CliRunner

import trilogy.execution.state as state_pkg
from trilogy import Dialects, Executor
from trilogy.core.enums import AddressType
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.environment import Environment
from trilogy.execution.state import (
    BaseStateStore,
    RefreshAssetError,
    StateSnapshot,
    create_refresh_plan,
    execute_refresh_plan,
    state_store,
)
from trilogy.execution.state.state_store import RunStores, _reads_from, run_stores
from trilogy.execution.state.watermarks import DatasourceWatermark
from trilogy.scripts.dependency import ScriptNode
from trilogy.scripts.refresh import _keep_root_readings, _reuse_root_readings
from trilogy.scripts.trilogy import cli

MODEL = """
key id int;
property id.city string;
property id.ts_a datetime;
property id.ts_b datetime;
auto latest <- greatest(ts_a, ts_b);

root datasource source (id, city, ts_a, ts_b)
grain (id)
file `{src}`;

datasource everything (id, city, ts_a, ts_b, latest)
grain (id)
file `{everything}`
freshness by latest;

partial datasource only_x (id, city, ts_a, ts_b, latest)
grain (id)
complete where city = 'X'
file `{only_x}`
freshness by latest;
"""


def _write_source(path: Path, x_day: int, y_day: int) -> None:
    rows = " UNION ALL ".join(
        f"SELECT {n} AS id, '{city}' AS city, TIMESTAMP '2024-01-{day:02}' AS ts_a, "
        f"TIMESTAMP '2024-01-01' AS ts_b"
        for n, (city, day) in enumerate((("X", x_day), ("Y", y_day)))
    )
    path.unlink(missing_ok=True)
    duckdb.sql(f"COPY ({rows}) TO '{path.as_posix()}' (FORMAT PARQUET)")


@pytest.fixture
def workspace(tmp_path):
    files = {
        name: tmp_path / f"{name}.parquet" for name in ("src", "everything", "only_x")
    }
    _write_source(files["src"], x_day=10, y_day=20)
    model = tmp_path / "model.preql"
    model.write_text(
        MODEL.format(**{k: v.as_posix() for k, v in files.items()}), encoding="utf-8"
    )
    return model, files


@pytest.fixture
def reads(monkeypatch) -> list[str]:
    """Every probe, as the table read or ``roots<scope>``."""
    seen: list[str] = []
    observe = state_store.get_freshness_watermarks
    expect = state_store.get_concept_max_watermarks_abstract

    def observed(ds, executor):
        seen.append(ds.identifier)
        return observe(ds, executor)

    def expected(concepts, executor, root_assets, where=""):
        seen.append(f"roots{where}")
        return expect(concepts, executor, root_assets, where)

    monkeypatch.setattr(state_store, "get_freshness_watermarks", observed)
    monkeypatch.setattr(state_store, "get_concept_max_watermarks_abstract", expected)
    return seen


def _refresh(model: Path, *args: str, exit_code: int = 0) -> StateSnapshot:
    out = model.parent / "state.json"
    result = CliRunner().invoke(
        cli, ["refresh", str(model), "duckdb", "--state-file", str(out), *args]
    )
    assert result.exit_code == exit_code, result.output
    return StateSnapshot.model_validate(json.loads(out.read_text(encoding="utf-8")))


def _entry(snapshot: StateSnapshot, name: str):
    return next(
        d
        for asset in snapshot.assets
        for d in asset.datasources
        if d.datasource_id == name
    )


def _values(entries) -> list[str]:
    return [str(e.value)[:10] for e in entries]


def test_a_run_with_nothing_to_do_reads_everything_once(workspace, reads):
    model, _ = workspace
    _refresh(model)
    reads.clear()

    snapshot = _refresh(model, exit_code=2)
    assert sorted(reads) == [
        "everything",
        "only_x",
        "roots",
        "roots where city = 'X'",
    ]
    for name in ("everything", "only_x"):
        assert _entry(snapshot, name).status == "fresh"


def test_after_a_build_only_what_was_built_is_read_again(workspace, reads):
    model, files = workspace
    _refresh(model)
    # Only Y moves, so only the table holding it is behind.
    _write_source(files["src"], x_day=10, y_day=25)
    reads.clear()

    snapshot = _refresh(model)
    everything, only_x = (_entry(snapshot, n) for n in ("everything", "only_x"))
    assert sorted(reads) == [
        "everything",
        "everything",
        "only_x",
        "roots",
        "roots where city = 'X'",
    ]
    assert everything.status == "fresh"
    assert _values(everything.observed_watermarks) == ["2024-01-25"]

    # Each reading is dated by when it was taken: the built table's after the
    # plan, the other's by the plan itself.
    began, ended = (
        next(o for o in everything.observations if o.phase == phase)
        for phase in ("begin", "end")
    )
    assert _values(began.observed_watermarks) == ["2024-01-20"]
    built_at = datetime.fromisoformat(ended.probed_at)
    untouched_at = datetime.fromisoformat(only_x.observations[-1].probed_at)
    assert untouched_at < datetime.fromisoformat(began.probed_at) < built_at


def test_a_scoped_target_reports_what_it_was_judged_against(workspace):
    model, _ = workspace
    _refresh(model)
    snapshot = _refresh(model, exit_code=2)
    # The whole source reaches the 20th; city X, all this table holds, the 10th.
    only_x = _entry(snapshot, "only_x")
    for observation in only_x.observations:
        assert _values(observation.expected_watermarks) == ["2024-01-10"]
    assert _values(_entry(snapshot, "everything").expected_watermarks) == ["2024-01-20"]


def test_a_scoped_target_never_asks_about_the_whole_source(workspace, reads):
    model, _ = workspace
    text = model.read_text(encoding="utf-8")
    start = text.index("datasource everything")
    model.write_text(
        text[:start] + text[text.index("partial datasource only_x") :], encoding="utf-8"
    )
    _refresh(model)
    reads.clear()
    _refresh(model, exit_code=2)
    assert sorted(reads) == ["only_x", "roots where city = 'X'"]


def test_recorded_state_is_checked_before_it_is_reported_again(workspace, reads):
    model, _ = workspace
    _refresh(model)
    recorded = model.parent / "recorded.json"
    (model.parent / "state.json").replace(recorded)
    reads.clear()

    _refresh(model, "--state-input", str(recorded), exit_code=2)
    # The plan trusts the record; the snapshot reads the tables itself, and
    # neither asks the roots twice.
    assert sorted(reads) == [
        "everything",
        "only_x",
        "roots",
        "roots where city = 'X'",
    ]


ROOT_OVER_OUTPUT = """
key id int;
property id.ts datetime;

root datasource source (id, ts)
grain (id)
query '''SELECT 1 as id, TIMESTAMP '2024-01-20' as ts''';

datasource built (id, ts)
grain (id)
address built_table
freshness by ts;

root datasource reread (id, ts)
grain (id)
query '''SELECT id, ts FROM built_table''';

CREATE IF NOT EXISTS DATASOURCE built;
"""


def test_building_what_a_root_reads_drops_the_roots_reading():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(ROOT_OVER_OUTPUT)
    store = BaseStateStore()
    store.get_stale_assets(executor.environment, executor)
    assert {"source", "reread"} <= set(store.watermarks)

    store.record_build(executor.environment, "built_table")
    assert not store.watermarks
    assert not store.concept_max_watermarks
    assert store._model_refreshed == {"built"}


def test_only_what_was_built_counts_as_rebuilt():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(ROOT_OVER_OUTPUT)
    store = BaseStateStore()
    plan = create_refresh_plan(executor, state_store=store)
    assert [a.datasource_id for a in plan.refresh_assets] == ["built"]
    execute_refresh_plan(executor, plan, state_store=store)
    assert store._model_refreshed == {"built"}


def _root(address: Address | str) -> Datasource:
    return Datasource(name="root", columns=[], address=address, is_root=True)


@pytest.mark.parametrize(
    "address, built, reads",
    [
        ("orders", "orders", True),
        ('"Orders"', "orders", True),
        ("analytics.orders", "orders", True),
        ("orders", "orders_archive", False),
        (
            Address(location="./data/*.parquet", type=AddressType.PARQUET),
            "data/x.parquet",
            True,
        ),
        (
            Address(location="data/y.parquet", type=AddressType.PARQUET),
            "data/x.parquet",
            False,
        ),
        (
            Address(location="SELECT * FROM ignored", type=AddressType.QUERY),
            "orders",
            True,
        ),
        (Address(location="load.py", type=AddressType.PYTHON_SCRIPT), "orders", True),
        (Address(location="load.sql", type=AddressType.SQL), "orders", True),
    ],
)
def test_what_a_root_reads(address, built, reads):
    assert _reads_from(_root(address), built) is reads


def test_a_failed_build_is_read_again(monkeypatch):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(ROOT_OVER_OUTPUT)
    store = BaseStateStore()
    plan = create_refresh_plan(executor, state_store=store)
    (asset,) = plan.refresh_assets
    assert asset.datasource_id in store.watermarks

    def fail(*args, **kwargs):
        raise RuntimeError("disk full")

    monkeypatch.setattr(executor, "update_datasource", fail)
    with pytest.raises(RefreshAssetError):
        execute_refresh_plan(executor, plan, state_store=store)
    assert asset.datasource_id not in store.watermarks
    # Nor does it count as rebuilt to its current definition.
    assert asset.datasource_id not in store._model_refreshed


def test_a_directory_with_nothing_to_do_reads_everything_once(workspace, reads):
    model, _ = workspace
    _refresh(model.parent)
    reads.clear()

    snapshot = _refresh(model.parent, exit_code=2)
    assert sorted(reads) == [
        "everything",
        "only_x",
        "roots",
        "roots where city = 'X'",
    ]
    for name in ("everything", "only_x"):
        assert _entry(snapshot, name).status == "fresh"


def test_a_directory_snapshot_reads_again_only_what_was_built(workspace, reads):
    model, files = workspace
    _refresh(model.parent)
    _write_source(files["src"], x_day=10, y_day=25)
    reads.clear()

    snapshot = _refresh(model.parent)
    # Planned, judged again live as the node runs, and read once built.
    assert reads.count("everything") == 3
    assert reads.count("roots where city = 'X'") == 1
    everything = _entry(snapshot, "everything")
    assert everything.status == "fresh"
    assert _values(everything.observed_watermarks) == ["2024-01-25"]


def _root_at(location: str) -> Datasource:
    return _root(Address(location=location, type=AddressType.PARQUET))


def test_root_readings_survive_only_what_they_do_not_read():
    stores = RunStores()
    reading = {"source": DatasourceWatermark(keys={})}
    stores.keep_roots("src.parquet", reading)
    stores.note_build("out.parquet")
    assert stores.root_readings("src.parquet", [_root_at("src.parquet")]) is reading

    stores.note_change("src.parquet")
    assert stores.root_readings("src.parquet", [_root_at("src.parquet")]) is None


def test_a_refresh_script_keeps_nothing():
    stores = RunStores()
    stores.keep_roots("src.parquet", {})
    stores.keep(Path("model.preql"), BaseStateStore())
    stores.note_script()
    assert stores.root_readings("src.parquet", [_root_at("src.parquet")]) is None
    assert stores.catch_up(Path("model.preql"), Environment()) is None


@pytest.mark.parametrize("directory", [False, True])
def test_a_dry_run_reports_a_changed_model_as_still_stale(workspace, directory):
    model, _ = workspace
    target = model.parent if directory else model
    _refresh(target)
    recorded = target.parent / "recorded.json"
    (target.parent / "state.json").replace(recorded)
    text = model.read_text(encoding="utf-8")
    model.write_text(text.replace("greatest(ts_a, ts_b)", "greatest(ts_b, ts_a)"))

    snapshot = _refresh(target, "--dry-run", "--state-input", str(recorded))
    for name in ("everything", "only_x"):
        assert _entry(snapshot, name).stale_reason == "model changed since last build"


@pytest.fixture
def root_reads(monkeypatch, reads) -> list[str]:
    """``reads``, plus each root a directory probes directly, as ``root:<id>``."""
    probe = state_pkg.get_concept_max_watermarks

    def counted(ds, refs, executor):
        reads.append(f"root:{ds.identifier}")
        return probe(ds, refs, executor)

    monkeypatch.setattr(state_pkg, "get_concept_max_watermarks", counted)
    return reads


MIRRORED = """
key id int;
property id.ts datetime;
property id.mirror_ts datetime;

root datasource source (id, ts)
grain (id)
file `src.parquet`;

datasource built (id, ts)
grain (id)
file `built.parquet`
freshness by ts;

root datasource mirror (id, ts: mirror_ts)
grain (id)
file `./buil*.parquet`;

datasource downstream (id, mirror_ts)
grain (id)
file `downstream.parquet`
freshness by mirror_ts;
"""


def _write_ts(path: Path, day: int) -> None:
    path.unlink(missing_ok=True)
    duckdb.sql(
        f"COPY (SELECT 1 AS id, TIMESTAMP '2024-01-{day:02}' AS ts) "
        f"TO '{path.as_posix()}' (FORMAT PARQUET)"
    )


@pytest.fixture
def mirrored(tmp_path) -> Path:
    """A root (``mirror``) whose glob covers a target the run builds."""
    project = tmp_path / "project"
    project.mkdir()
    _write_ts(project / "src.parquet", 20)
    _write_ts(project / "built.parquet", 10)
    (project / "model.preql").write_text(MIRRORED, encoding="utf-8")
    _refresh(project)
    return project


def test_a_directory_probes_each_root_once(mirrored, root_reads):
    root_reads.clear()
    _refresh(mirrored, exit_code=2)
    assert sorted(r for r in root_reads if r.startswith("root:")) == [
        "root:mirror",
        "root:source",
    ]


def test_a_root_reading_what_was_built_is_probed_again(mirrored, root_reads):
    _write_ts(mirrored / "src.parquet", 25)
    root_reads.clear()

    snapshot = _refresh(mirrored)
    # The source is reused; the mirror covers the rebuilt file, so it is not.
    assert sorted(r for r in root_reads if r.startswith("root:")) == [
        "root:mirror",
        "root:mirror",
        "root:source",
    ]
    downstream = _entry(snapshot, "downstream")
    assert downstream.status == "stale"
    assert _values(downstream.expected_watermarks) == ["2024-01-25"]


def test_a_directory_failed_build_is_read_again(workspace, reads, monkeypatch):
    model, files = workspace
    _refresh(model.parent)
    _write_source(files["src"], x_day=10, y_day=25)
    reads.clear()

    def fail(*args, **kwargs):
        raise RuntimeError("disk full")

    monkeypatch.setattr(Executor, "update_datasource", fail)
    snapshot = _refresh(model.parent, exit_code=1)
    # Planned, judged live as the node ran, and read again after it failed.
    assert reads.count("everything") == 3
    assert _entry(snapshot, "everything").status == "stale"


def test_a_directory_checks_recorded_state_before_reporting_it(workspace, reads):
    model, _ = workspace
    _refresh(model.parent)
    recorded = model.parent.parent / "recorded.json"
    (model.parent.parent / "state.json").replace(recorded)
    reads.clear()

    _refresh(model.parent, "--state-input", str(recorded), exit_code=2)
    assert sorted(reads) == [
        "everything",
        "only_x",
        "roots",
        "roots where city = 'X'",
    ]


def test_a_directory_keeps_nothing_once_a_refresh_script_runs(
    workspace, reads, monkeypatch
):
    model, files = workspace
    text = model.read_text(encoding="utf-8")
    model.write_text(
        text.replace(
            "file `" + files["src"].as_posix() + "`;",
            "file `" + files["src"].as_posix() + "`\n"
            "freshness by `probe.py`\nrefresh `load.py`;",
        ),
        encoding="utf-8",
    )
    loaded = {"done": True}

    def run_load(script, cwd=None):
        _write_source(files["src"], x_day=10, y_day=25)
        loaded["done"] = True

    monkeypatch.setattr(state_store, "run_freshness_probe", lambda _: loaded["done"])
    monkeypatch.setattr(state_store, "run_refresh_script", run_load)
    _refresh(model.parent)
    loaded["done"] = False
    reads.clear()

    snapshot = _refresh(model.parent)
    # Untouched by any build, but the script could have written it.
    assert reads.count("only_x") == 4
    assert _values(_entry(snapshot, "everything").observed_watermarks) == ["2024-01-25"]


def _store_over_output() -> tuple[Executor, BaseStateStore]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(ROOT_OVER_OUTPUT)
    store = BaseStateStore()
    store.get_stale_assets(executor.environment, executor)
    return executor, store


def test_catching_up_on_a_build_counts_it_as_rebuilt():
    executor, store = _store_over_output()
    stores = RunStores()
    stores.keep(Path("model.preql"), store)
    stores.note_build("built_table")
    assert stores.catch_up(Path("model.preql"), executor.environment) is store
    assert "built" not in store.watermarks
    assert store._model_refreshed == {"built"}


def test_catching_up_on_a_failed_build_reads_it_again():
    executor, store = _store_over_output()
    stores = RunStores()
    stores.keep(Path("model.preql"), store)
    stores.note_change("built_table")
    stores.catch_up(Path("model.preql"), executor.environment)
    assert "built" not in store.watermarks
    assert not store._model_refreshed


def test_a_dry_run_records_nothing():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(ROOT_OVER_OUTPUT)
    store = BaseStateStore()
    plan = create_refresh_plan(executor, state_store=store)
    reading = store.watermarks["built"]
    with run_stores() as stores:
        stores.keep_roots("source", {})
        execute_refresh_plan(executor, plan, dry_run=True, state_store=store)
        assert stores.root_readings("source", [_root("built_table")]) == {}
    assert store.watermarks["built"] is reading
    assert not store._model_refreshed


def test_root_readings_are_kept_and_reused_by_address():
    node = ScriptNode(path=Path("model.preql"))
    reading = DatasourceWatermark(keys={})
    roots = {"a": _root("a_table"), "b": _root("b_table")}
    address_map = {"a": "a_table", "b": "b_table"}
    with run_stores() as stores:
        _keep_root_readings(
            {"a_table": set(), "b_table": set()}, {"a": reading}, address_map
        )
        stores.note_build("b_table")
        plan = {node: {"a_table": {"ts"}, "b_table": {"ts"}}}
        reused = _reuse_root_readings(
            plan, {"a_table": ["a"], "b_table": ["b"]}, roots, {"a": True, "b": True}
        )
    assert reused == {"a": reading}
    assert plan == {node: {"b_table": {"ts"}}}


def test_root_readings_need_a_refresh():
    plan = {ScriptNode(path=Path("model.preql")): {"a_table": {"ts"}}}
    assert _reuse_root_readings(plan, {}, {}, {}) == {}
    assert plan == {ScriptNode(path=Path("model.preql")): {"a_table": {"ts"}}}
