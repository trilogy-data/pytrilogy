"""A refresh target whose key set a sibling summary covers reads that summary
only once this run has written it (#1367).

`species` is distinct from the (city, species) summary as from the trees, and
the summary is the coarser scan (#1361). Within one refresh a pending sibling
is hidden, so the lookup reads the trees when it is built first and the
just-written summary when it is built second. The summary on disk before the
run is stale (it lists only oak), so a lookup that read it would drop species.
"""

from pathlib import Path

import pytest

from trilogy import Dialects
from trilogy.core.models.environment.environment import Environment
from trilogy.execution.state.isolation import hidden_datasources
from trilogy.execution.state.state_store import (
    RefreshPolicy,
    create_refresh_plan,
    execute_refresh_plan,
)

HEAD = """key tree_id int;
key species string;
property tree_id.city string;
key region_id int;
property region_id.region_name string;
property species.native_regions list<int>;

root datasource trees (tree_id, city, species)
grain (tree_id)
file `{path}/trees.parquet`;

root datasource enrichment (species: ~species, native_regions)
grain (species)
query '''select 'oak' as species, [1, 2] as native_regions union all select 'elm', [2] union all select 'ash', [3]''';

root datasource regions (region_id, region_name)
grain (region_id)
query '''select 1 as region_id, 'north' as region_name union all select 2, 'south' union all select 3, 'east' ''';

auto tree_count <- count(tree_id);
auto native_region <- unnest(native_regions);
merge native_region into region_id;
auto region_names <- array_sort(array_distinct(array_agg(region_name) by species));
"""

SUMMARY = """
datasource species_summary (city, species, tree_count)
grain (city, species)
file `{path}/summary.parquet`;
"""

LOOKUP = """
datasource species_range (species, ?native_regions, ?region_names)
grain (species)
file `{path}/range.parquet`;
"""

LOOKUP_QUERY = "select species, native_regions, region_names;"

EXPECTED = [
    ("ash", [3], ["east"]),
    ("elm", [2], ["south"]),
    ("oak", [1, 2], ["north", "south"]),
]

TREES = "(1, 'A', 'oak'), (2, 'A', 'elm'), (3, 'B', 'oak'), (4, 'B', 'ash')"


def _write(executor, rows: str, columns: str, path: Path) -> None:
    executor.execute_raw_sql(
        f"copy (select * from (values {rows}) t({columns})) to '{path.as_posix()}'"
    )


def _executor(tmp_path: Path, summary_first: bool):
    body = SUMMARY + LOOKUP if summary_first else LOOKUP + SUMMARY
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=tmp_path)
    )
    _write(executor, TREES, "tree_id, city, species", tmp_path / "trees.parquet")
    _write(
        executor,
        "('A', 'oak', 1)",
        "city, species, tree_count",
        tmp_path / "summary.parquet",
    )
    executor.parse_text((HEAD + body).format(path=tmp_path.as_posix()))
    return executor


def _refresh(executor, *targets: str) -> dict[str, str]:
    sql: dict[str, str] = {}
    plan = create_refresh_plan(
        executor, policy=RefreshPolicy(force_sources=frozenset(targets))
    )
    execute_refresh_plan(
        executor,
        plan,
        on_refresh_query=lambda ds_id, text: sql.__setitem__(ds_id, text),
    )
    return sql


def _rows(executor, path: Path) -> list[tuple]:
    return executor.execute_raw_sql(
        f"select * from '{path.as_posix()}' order by all"
    ).fetchall()


def test_the_lookup_key_set_reads_the_coarser_summary(tmp_path):
    executor = _executor(tmp_path, summary_first=True)
    with hidden_datasources(executor.environment, {"species_range"}):
        sql = executor.generate_sql(LOOKUP_QUERY)[-1]
    assert "summary.parquet" in sql
    assert "trees.parquet" not in sql


def test_a_hidden_summary_leaves_the_key_set_to_the_trees(tmp_path):
    executor = _executor(tmp_path, summary_first=True)
    with hidden_datasources(executor.environment, {"species_range", "species_summary"}):
        sql = executor.generate_sql(LOOKUP_QUERY)[-1]
        rows = sorted(executor.execute_text(LOOKUP_QUERY)[-1].fetchall())
    assert "summary.parquet" not in sql
    assert rows == EXPECTED


@pytest.mark.parametrize("summary_first", [True, False])
def test_a_refresh_reads_the_sibling_summary_only_once_written(tmp_path, summary_first):
    executor = _executor(tmp_path, summary_first)

    sql = _refresh(executor, "species_summary", "species_range")

    assert list(sql) == (
        ["species_summary", "species_range"]
        if summary_first
        else ["species_range", "species_summary"]
    )
    assert ("summary.parquet" in sql["species_range"]) == summary_first
    assert _rows(executor, tmp_path / "range.parquet") == EXPECTED
    assert _rows(executor, tmp_path / "summary.parquet") == [
        ("A", "elm", 1),
        ("A", "oak", 1),
        ("B", "ash", 1),
        ("B", "oak", 1),
    ]


def test_a_lookup_rebuilt_alone_reads_the_fresh_summary(tmp_path):
    executor = _executor(tmp_path, summary_first=False)
    _refresh(executor, "species_summary", "species_range")
    (tmp_path / "range.parquet").unlink()

    sql = _refresh(executor, "species_range")

    assert list(sql) == ["species_range"]
    assert "summary.parquet" in sql["species_range"]
    assert _rows(executor, tmp_path / "range.parquet") == EXPECTED


@pytest.mark.parametrize("summary_first", [True, False])
@pytest.mark.parametrize("entry", ["directory", "file"])
def test_a_cli_refresh_never_reads_the_stale_sibling(tmp_path, entry, summary_first):
    """Directory mode builds each output as a node of its own, so the pending
    sibling is hidden across nodes rather than within one plan."""
    from click.testing import CliRunner

    from trilogy.scripts.trilogy import cli

    ws = tmp_path / "ws"
    ws.mkdir()
    body = SUMMARY + LOOKUP if summary_first else LOOKUP + SUMMARY
    (ws / "model.preql").write_text(
        (HEAD + body).format(path=tmp_path.as_posix()), encoding="utf-8"
    )
    (ws / "trilogy.toml").write_text(
        '[engine]\ndialect = "duck_db"\n', encoding="utf-8"
    )
    executor = Dialects.DUCK_DB.default_executor()
    _write(executor, TREES, "tree_id, city, species", tmp_path / "trees.parquet")
    _write(
        executor,
        "('A', 'oak', 1)",
        "city, species, tree_count",
        tmp_path / "summary.parquet",
    )
    target = ws if entry == "directory" else ws / "model.preql"

    result = CliRunner().invoke(
        cli,
        ["refresh", str(target), "-f", "species_summary", "-f", "species_range"],
    )

    assert result.exit_code == 0, result.output
    assert _rows(executor, tmp_path / "range.parquet") == EXPECTED
