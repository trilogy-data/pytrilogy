"""One probe asks the warehouse each question once, whichever script asks first."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import sleep

import duckdb
import pytest

from trilogy import Dialects, Executor
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.datasource.freshness import UpdateKey, UpdateKeyType
from trilogy.core.models.environment.environment import Environment
from trilogy.execution.state import state_store
from trilogy.execution.state.readings import SharedReadings
from trilogy.execution.state.state_store import BaseStateStore
from trilogy.execution.state.watermarks import (
    DatasourceWatermark,
    get_concept_max_watermarks,
    get_freshness_watermarks,
)

COMMON = """param floor int default 0;

key id int;
property id.ts datetime;

root datasource src (id: id, ts: ts)
grain (id)
file `src.parquet`
where id >= floor;

datasource built (id: id, ts: ts)
grain (id)
file `built.parquet`
freshness by ts;
"""


@pytest.fixture
def project(tmp_path: Path) -> Path:
    (tmp_path / "common.preql").write_text(COMMON)
    (tmp_path / "a.preql").write_text("import common as one;")
    (tmp_path / "b.preql").write_text("import common as two;")
    for name, day in (("src", 5), ("built", 5)):
        duckdb.sql(
            f"copy (select 1 as id, timestamp '2024-01-0{day}' as ts) to "
            f"'{(tmp_path / name).as_posix()}.parquet' (format parquet)"
        )
    return tmp_path


@pytest.fixture
def reads(monkeypatch) -> list[str]:
    """Every warehouse read, by the datasource it was made for."""
    made: list[str] = []
    for real in (get_freshness_watermarks, get_concept_max_watermarks):

        def counted(ds, *args, real=real):
            made.append(ds.name)
            return real(ds, *args)

        monkeypatch.setattr(state_store, real.__name__, counted)
    return made


def _parsed(project: Path, script: str, **params: int) -> Executor:
    environment = Environment(working_path=str(project))
    environment.set_parameters(**params)
    executor = Dialects.DUCK_DB.default_executor(environment=environment)
    path = project / script
    executor.parse_text(path.read_text(), root=path)
    return executor


def _stale(executor: Executor, readings: SharedReadings) -> list[str]:
    store = BaseStateStore(readings)
    return [
        a.datasource_id for a in store.get_stale_assets(executor.environment, executor)
    ]


def test_scripts_share_what_they_spell_differently(project, reads):
    readings = SharedReadings()
    assert _stale(_parsed(project, "a.preql"), readings) == []
    assert _stale(_parsed(project, "b.preql"), readings) == []
    assert sorted(reads) == ["built", "src"]


def test_only_a_parameter_that_moves_the_address_is_another_reading(project, reads):
    readings = SharedReadings()
    _stale(_parsed(project, "a.preql", floor=0), readings)
    _stale(_parsed(project, "b.preql", floor=1), readings)
    assert sorted(reads) == ["built", "src"]

    model = COMMON.replace("`built.parquet`", "f`built{floor}.parquet`")
    (project / "common.preql").write_text(model)
    for floor, day in ((0, 5), (1, 2)):
        duckdb.sql(
            f"copy (select 1 as id, timestamp '2024-01-0{day}' as ts) to "
            f"'{(project / f'built{floor}').as_posix()}.parquet' (format parquet)"
        )
    assert _stale(_parsed(project, "a.preql", floor=0), readings) == []
    assert _stale(_parsed(project, "b.preql", floor=1), readings) == ["two.built"]
    assert sorted(reads) == ["built", "built", "built", "src"]


def _script(name: str, argument: str) -> Datasource:
    environment = Environment()
    environment.set_parameters(part=argument)
    environment.parse(
        "param part string; key id int; property id.ts datetime;"
        f"root datasource {name} (id: id, ts: ts) grain (id) file `./p.py`(part);"
    )
    return environment.datasources[name]


def test_a_script_is_one_source_per_argument_value():
    """However many datasources declare it, and though every value of the
    argument is one asset."""
    readings = SharedReadings()
    ran: list[str] = []

    def ask(name: str, argument: str) -> object:
        ds = _script(name, argument)

        def read() -> DatasourceWatermark:
            ran.append(argument)
            value = UpdateKey("local.ts", UpdateKeyType.INCREMENTAL_KEY, argument)
            return DatasourceWatermark(keys={"local.ts": value})

        return readings.watermark(ds, "root", ["local.ts"], read).keys["local.ts"].value

    assert [ask("one", "x"), ask("two", "x"), ask("one", "y")] == ["x", "x", "y"]
    assert ran == ["x", "y"]


def test_scripts_asking_at_once_wait_for_one_reading(project, reads, monkeypatch):
    real = state_store.get_freshness_watermarks

    def slow(*args):
        sleep(0.2)
        return real(*args)

    monkeypatch.setattr(state_store, "get_freshness_watermarks", slow)
    readings = SharedReadings()
    parsed = [_parsed(project, name) for name in ("a.preql", "b.preql")]
    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(lambda e: _stale(e, readings), parsed)) == [[], []]
    assert sorted(reads) == ["built", "src"]


def test_a_failed_reading_is_tried_again(project, monkeypatch):
    real = state_store.get_freshness_watermarks

    def broken(*args):
        raise RuntimeError("no connection")

    readings = SharedReadings()
    monkeypatch.setattr(state_store, "get_freshness_watermarks", broken)
    with pytest.raises(RuntimeError):
        _stale(_parsed(project, "a.preql"), readings)
    monkeypatch.setattr(state_store, "get_freshness_watermarks", real)
    assert _stale(_parsed(project, "b.preql"), readings) == []


def test_a_store_told_of_a_change_stops_sharing(project):
    readings = SharedReadings()
    executor = _parsed(project, "a.preql")
    store = BaseStateStore(readings)
    store.get_stale_assets(executor.environment, executor)
    built = executor.environment.datasources["one.built"]
    duckdb.sql(
        "copy (select 1 as id, timestamp '2024-01-02' as ts) to "
        f"'{(project / 'built.parquet').as_posix()}' (format parquet)"
    )
    store.invalidate_address(executor.environment, built.safe_address)
    stale = store.get_stale_assets(executor.environment, executor)
    assert [asset.datasource_id for asset in stale] == ["one.built"]


def test_datasources_at_one_address_share_only_the_columns_they_both_ask_for(
    tmp_path, reads
):
    """One column under two concepts included."""
    built = (tmp_path / "built.parquet").as_posix()
    duckdb.sql(
        "copy (select 1 as id, timestamp '2024-01-05' as ts, "
        "timestamp '2024-01-02' as prior) "
        f"to '{built}' (format parquet)"
    )
    concepts = (
        "key id int; property id.ts datetime; property id.prior datetime;"
        "property id.seen datetime;"
        "root datasource src (id: id, ts: ts, ts: seen, ts: prior) grain (id) "
        "query '''select 1 as id, timestamp '2024-01-05' as ts''';"
    )
    declared = "datasource {} (id: id, ts: ts, prior: prior) grain (id) file `built.parquet` freshness by {};"
    (tmp_path / "a.preql").write_text(concepts + declared.format("one", "ts"))
    (tmp_path / "b.preql").write_text(concepts + declared.format("two", "ts, prior"))
    (tmp_path / "c.preql").write_text(
        concepts + declared.format("three", "seen").replace("ts: ts", "ts: seen")
    )
    readings = SharedReadings()
    assert _stale(_parsed(tmp_path, "a.preql"), readings) == []
    assert _stale(_parsed(tmp_path, "b.preql"), readings) == ["two"]
    assert _stale(_parsed(tmp_path, "c.preql"), readings) == []
    assert [name for name in reads if name != "src"] == ["one", "two"]
