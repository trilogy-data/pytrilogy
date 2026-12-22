from pathlib import Path

import duckdb
import pytest

from trilogy import Dialects
from trilogy.constants import BUILT_THROUGH_METADATA
from trilogy.core.models.environment.environment import Environment
from trilogy.execution.state.state_store import create_refresh_plan
from trilogy.execution.state.state_store import refresh_stale_assets as refresh

MODEL = """key id int;
property id.name string;
property <*>.through {type};

root datasource inputs (through: through)
query '''select {type} '{value}' as through''';

root datasource rows (id: id, name: name)
grain (id)
query '''select id, name from (values (1, 'a'), (2, 'b')) t(id, name)''';

datasource built (id: id, name: ?name, built_through: through)
grain (id)
file `{target}`
where name = '{name}'
freshness by through;
"""


@pytest.fixture
def target(tmp_path) -> Path:
    return tmp_path / "built.parquet"


def model(target: Path, value: str, name: str = "none", type: str = "datetime"):
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=target.parent)
    )
    executor.parse_text(
        MODEL.format(
            target=target.as_posix(),
            value=value,
            name=name,
            type=type,
        ).replace("select datetime", "select timestamp")
    )
    return executor


def rows(target: Path) -> int:
    return duckdb.sql(f"select count(*) from '{target.as_posix()}'").fetchall()[0][0]


@pytest.mark.parametrize(
    "type,first,later",
    [
        ("datetime", "2024-01-05 10:00:00", "2024-01-05 10:00:01"),
        ("date", "2024-01-05", "2024-01-06"),
    ],
)
def test_an_empty_build_is_fresh_until_its_inputs_move(target, type, first, later):
    assert refresh(model(target, first, type=type)).refreshed_count == 1
    assert rows(target) == 0
    assert refresh(model(target, first, type=type)).refreshed_count == 0
    assert refresh(model(target, later, type=type)).refreshed_count == 1
    assert refresh(model(target, later, type=type)).refreshed_count == 0


def test_an_unstamped_empty_file_is_rebuilt_once(target):
    duckdb.sql(
        "copy (select 1::int id, 'a' as name, timestamp '2024-01-05' built_through"
        f" where false) to '{target.as_posix()}' (format parquet)"
    )
    assert refresh(model(target, "2024-01-05 10:00:00")).refreshed_count == 1
    assert refresh(model(target, "2024-01-05 10:00:00")).refreshed_count == 0


def test_rows_are_judged_by_what_they_hold(target):
    """The stamp says what the build saw; a file with rows says so itself."""
    duckdb.sql(
        "copy (select 1::int id, 'a' as name, null::timestamp built_through)"
        f" to '{target.as_posix()}' (format parquet, KV_METADATA {{"
        f"{BUILT_THROUGH_METADATA}: "
        '\'{"built_through": {"type": "datetime", "value": "2030-01-01T00:00:00"}}\'})'
    )
    plan = create_refresh_plan(model(target, "2024-01-05 10:00:00", name="a"))
    assert [a.datasource_id for a in plan.refresh_assets] == ["built"]
