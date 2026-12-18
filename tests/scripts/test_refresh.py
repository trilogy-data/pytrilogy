from pathlib import Path
from unittest.mock import patch

import pytest
from click.exceptions import Exit
from click.testing import CliRunner

from trilogy import Dialects, parse
from trilogy.core import graph as nx
from trilogy.core.models.datasource.freshness import UpdateKey, UpdateKeyType
from trilogy.execution.state import (
    DatasourceWatermark,
    RefreshPolicy,
    StaleAsset,
    refresh_stale_assets,
)
from trilogy.execution.state.state_store import BaseStateStore
from trilogy.scripts.common import CLIRuntimeParams, RefreshParams
from trilogy.scripts.dependency import ManagedRefreshNode, ScriptNode
from trilogy.scripts.display import (
    ManagedDataGroup,
    StaleDataSourceEntry,
    is_rich_available,
    set_rich_mode,
    show_refresh_plan,
    show_stale_assets,
    show_watermarks,
)
from trilogy.scripts.refresh import (
    _managed_dependency_edges,
    _preview_directory_refresh,
    execute_managed_node_for_refresh,
)
from trilogy.scripts.single_execution import (
    execute_refresh_mode,
    execute_script_for_refresh,
)
from trilogy.scripts.trilogy import cli

requires_rich = pytest.mark.skipif(
    not is_rich_available(), reason="rich is not installed"
)


def _unwrapped(output: str) -> str:
    """CLI text rendered through rich is word-wrapped to the console width, so a
    phrase asserted verbatim can arrive split across a line break. Collapse the
    whitespace so these assertions read content rather than layout."""
    return " ".join(output.split())


def _sample_watermarks() -> dict[str, DatasourceWatermark]:
    return {
        "orders": DatasourceWatermark(
            keys={
                "order_date": UpdateKey(
                    concept_name="order_date",
                    type=UpdateKeyType.INCREMENTAL_KEY,
                    value="2024-01-15",
                )
            }
        ),
        "users": DatasourceWatermark(keys={}),
    }


def _sample_stale_assets() -> list[StaleAsset]:
    return [
        StaleAsset(
            datasource_id="target_orders",
            reason="incremental key 'order_date' behind: 2024-01-10 < 2024-01-15",
        ),
    ]


def _sample_grouped_assets() -> list[ManagedDataGroup]:
    return [
        ManagedDataGroup(
            data_address="target_orders",
            common_reason="forced rebuild",
            datasources=[
                StaleDataSourceEntry(
                    datasource_id="target_orders",
                    referenced_in=[Path("base.preql"), Path("consumer.preql")],
                ),
            ],
        )
    ]


def test_show_watermarks_empty(capsys):
    """Test formatting when watermarks dict is empty."""
    with set_rich_mode(False):
        watermarks: dict[str, DatasourceWatermark] = {}
        show_watermarks(watermarks)
    captured = capsys.readouterr()
    assert "Watermarks:" in captured.out


def test_show_watermarks_no_keys(capsys):
    """Test formatting when datasource has no watermark keys."""
    with set_rich_mode(False):
        watermarks = {"ds1": DatasourceWatermark(keys={})}
        show_watermarks(watermarks)
    captured = capsys.readouterr()
    assert "Watermarks:" in captured.out
    assert "ds1: (no watermarks)" in captured.out


def test_show_watermarks_with_keys(capsys):
    """Test formatting datasources with watermark keys."""
    with set_rich_mode(False):
        watermarks = {
            "orders": DatasourceWatermark(
                keys={
                    "order_date": UpdateKey(
                        concept_name="order_date",
                        type=UpdateKeyType.INCREMENTAL_KEY,
                        value="2024-01-15",
                    )
                }
            )
        }
        show_watermarks(watermarks)
    captured = capsys.readouterr()
    assert "Watermarks:" in captured.out
    assert "orders.order_date: 2024-01-15 (incremental_key)" in captured.out


def test_show_watermarks_multiple_datasources(capsys):
    """Test formatting multiple datasources with various watermark configurations."""
    with set_rich_mode(False):
        watermarks = {
            "users": DatasourceWatermark(keys={}),
            "events": DatasourceWatermark(
                keys={
                    "event_time": UpdateKey(
                        concept_name="event_time",
                        type=UpdateKeyType.UPDATE_TIME,
                        value="2024-06-01T12:00:00",
                    ),
                    "event_id": UpdateKey(
                        concept_name="event_id",
                        type=UpdateKeyType.INCREMENTAL_KEY,
                        value=12345,
                    ),
                }
            ),
        }
        show_watermarks(watermarks)
    captured = capsys.readouterr()
    assert "Watermarks:" in captured.out
    assert "users: (no watermarks)" in captured.out
    assert "events.event_id: 12345 (incremental_key)" in captured.out
    assert "events.event_time: 2024-06-01T12:00:00 (update_time)" in captured.out


def test_show_watermarks_sorted_output(capsys):
    """Test that datasources are printed in sorted order."""
    with set_rich_mode(False):
        watermarks = {
            "zebra": DatasourceWatermark(keys={}),
            "alpha": DatasourceWatermark(keys={}),
            "beta": DatasourceWatermark(keys={}),
        }
        show_watermarks(watermarks)
    captured = capsys.readouterr()
    alpha_pos = captured.out.find("alpha")
    beta_pos = captured.out.find("beta")
    zebra_pos = captured.out.find("zebra")
    assert alpha_pos < beta_pos < zebra_pos


@requires_rich
def test_show_watermarks_rich(capsys):
    with set_rich_mode(True):
        show_watermarks(_sample_watermarks())
    captured = capsys.readouterr()
    assert "Datasource Watermarks" in captured.out
    assert "orders" in captured.out
    assert "order_date" in captured.out
    assert "2024-01-15" in captured.out
    assert "users" in captured.out
    assert "(no watermarks)" in captured.out


def test_show_stale_assets_plain(capsys):
    with set_rich_mode(False):
        show_stale_assets(_sample_stale_assets())
    captured = capsys.readouterr()
    assert "Stale Assets to Refresh" in captured.out
    assert "target_orders" in captured.out
    assert "behind" in captured.out


@requires_rich
def test_show_stale_assets_rich(capsys):
    with set_rich_mode(True):
        show_stale_assets(_sample_stale_assets())
    captured = capsys.readouterr()
    assert "Stale Assets to Refresh" in captured.out
    assert "target_orders" in captured.out


def test_show_refresh_plan_plain(capsys):
    with set_rich_mode(False):
        show_refresh_plan(_sample_stale_assets(), _sample_watermarks())
    captured = capsys.readouterr()
    assert "Watermarks:" in captured.out
    assert "Stale Assets to Refresh" in captured.out
    assert "target_orders" in captured.out


def test_show_refresh_plan_grouped_plain(capsys):
    with set_rich_mode(False):
        show_refresh_plan(
            _sample_stale_assets(),
            _sample_watermarks(),
            grouped_assets=_sample_grouped_assets(),
        )
    captured = capsys.readouterr()
    assert "base.preql" in captured.out
    assert "consumer.preql" in captured.out
    assert "forced rebuild" in captured.out
    assert "target_orders" in captured.out


@requires_rich
def test_show_refresh_plan_rich(capsys):
    with set_rich_mode(True):
        show_refresh_plan(_sample_stale_assets(), _sample_watermarks())
    captured = capsys.readouterr()
    assert "Datasource Watermarks" in captured.out
    assert "Stale Assets to Refresh" in captured.out


def test_refresh_stale_assets_on_approval_declined():
    """on_approval returning False should skip refresh."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key item_id int;
        property item_id.name string;
        property item_id.updated_at datetime;

        root datasource source_items (
            item_id: item_id,
            name: name,
            updated_at: updated_at
        )
        grain (item_id)
        query '''
        SELECT 1 as item_id, 'Widget' as name, TIMESTAMP '2024-01-10 12:00:00' as updated_at
        ''';

        datasource target_items (
            item_id: item_id,
            name: name,
            updated_at: updated_at
        )
        grain (item_id)
        address target_items_table
        freshness by updated_at;

        CREATE IF NOT EXISTS DATASOURCE target_items;
        """)

    result = refresh_stale_assets(
        executor,
        on_approval=lambda assets, wm: False,
        policy=RefreshPolicy(force_sources=frozenset({"target_items"})),
    )
    assert result.stale_count == 1
    assert result.refreshed_count == 0


def test_refresh_stale_assets_on_approval_accepted():
    """on_approval returning True should proceed with refresh."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key item_id int;
        property item_id.name string;
        property item_id.updated_at datetime;

        root datasource source_items (
            item_id: item_id,
            name: name,
            updated_at: updated_at
        )
        grain (item_id)
        query '''
        SELECT 1 as item_id, 'Widget' as name, TIMESTAMP '2024-01-10 12:00:00' as updated_at
        ''';

        datasource target_items (
            item_id: item_id,
            name: name,
            updated_at: updated_at
        )
        grain (item_id)
        address target_items_table
        freshness by updated_at;

        CREATE IF NOT EXISTS DATASOURCE target_items;
        """)

    result = refresh_stale_assets(
        executor,
        on_approval=lambda assets, wm: True,
        policy=RefreshPolicy(force_sources=frozenset({"target_items"})),
    )
    assert result.stale_count == 1
    assert result.refreshed_count == 1


def test_refresh_stale_assets_forced():
    """Test that force_sources forces rebuild regardless of staleness."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key item_id int;
        property item_id.name string;
        property item_id.updated_at datetime;

        root datasource source_items (
            item_id: item_id,
            name: name,
            updated_at: updated_at
        )
        grain (item_id)
        query '''
        SELECT 1 as item_id, 'Widget' as name, TIMESTAMP '2024-01-10 12:00:00' as updated_at
        ''';

        datasource target_items (
            item_id: item_id,
            name: name,
            updated_at: updated_at
        )
        grain (item_id)
        address target_items_table
        freshness by updated_at;

        CREATE IF NOT EXISTS DATASOURCE target_items;

        RAW_SQL('''
        INSERT INTO target_items_table
        SELECT 1 as item_id, 'Widget' as name, TIMESTAMP '2024-01-10 12:00:00' as updated_at
        ''');
        """)

    refreshed_assets: list[tuple[str, str]] = []

    def track_refresh(asset_id: str, reason: str) -> None:
        refreshed_assets.append((asset_id, reason))

    # Without force, target_items should NOT be refreshed (it's up to date)
    result = refresh_stale_assets(executor, on_refresh=track_refresh)
    assert result.stale_count == 0
    assert result.refreshed_count == 0
    assert len(refreshed_assets) == 0

    # With force, target_items SHOULD be refreshed
    result = refresh_stale_assets(
        executor,
        on_refresh=track_refresh,
        policy=RefreshPolicy(force_sources=frozenset({"target_items"})),
    )
    assert result.stale_count == 1
    assert result.refreshed_count == 1
    assert len(refreshed_assets) == 1
    assert refreshed_assets[0][0] == "target_items"
    assert refreshed_assets[0][1] == "forced rebuild"


STALE_SCRIPT = """\
key item_id int;
property item_id.name string;
property item_id.updated_at datetime;

root datasource source_items (
    item_id: item_id,
    name: name,
    updated_at: updated_at
)
grain (item_id)
query '''
SELECT 1 as item_id, 'Widget' as name, TIMESTAMP '2024-01-10 12:00:00' as updated_at
''';

datasource target_items (
    item_id: item_id,
    name: name,
    updated_at: updated_at
)
grain (item_id)
address target_items_table
freshness by updated_at;

CREATE IF NOT EXISTS DATASOURCE target_items;
"""


def test_execute_script_for_refresh_with_watermarks(tmp_path, capsys):
    """Cover on_watermarks callback and refreshed success path."""
    script = tmp_path / "test.preql"
    script.write_text(STALE_SCRIPT)
    executor = Dialects.DUCK_DB.default_executor()
    node = ScriptNode(path=script)

    with set_rich_mode(False):
        stats = execute_script_for_refresh(
            executor,
            node,
            print_watermarks=True,
            policy=RefreshPolicy(force_sources=frozenset({"target_items"})),
        )

    assert stats.update_count == 1
    captured = capsys.readouterr()
    assert "Asset Status:" in captured.out
    assert "Refreshed 1 asset(s)" in captured.out


def test_execute_script_for_refresh_interactive_declined(tmp_path, capsys):
    """Cover interactive=True with user declining approval."""
    script = tmp_path / "test.preql"
    script.write_text(STALE_SCRIPT)
    executor = Dialects.DUCK_DB.default_executor()
    node = ScriptNode(path=script)

    with set_rich_mode(False), patch("click.confirm", return_value=False):
        stats = execute_script_for_refresh(
            executor,
            node,
            policy=RefreshPolicy(force_sources=frozenset({"target_items"})),
            interactive=True,
        )

    assert stats.update_count == 0
    captured = capsys.readouterr()
    assert "Refresh skipped by user" in captured.out


def test_execute_script_for_refresh_dry_run(tmp_path, capsys):
    """dry_run=True should print SQL without executing it."""
    script = tmp_path / "test.preql"
    script.write_text(STALE_SCRIPT)
    executor = Dialects.DUCK_DB.default_executor()
    node = ScriptNode(path=script)

    with set_rich_mode(False):
        stats = execute_script_for_refresh(
            executor,
            node,
            policy=RefreshPolicy(force_sources=frozenset({"target_items"})),
            dry_run=True,
        )

    captured = capsys.readouterr()
    assert "SELECT" in captured.out, captured.out
    assert "Dry run" in captured.out, captured.out
    assert stats.update_count == 1
    assert stats.compiled_queries, "Should have collected SQL"


def test_execute_refresh_mode_dry_run(capsys):
    """execute_refresh_mode with dry_run=True should print SQL and not execute."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(STALE_SCRIPT)

    with set_rich_mode(False):
        result = execute_refresh_mode(
            executor,
            policy=RefreshPolicy(force_sources=frozenset({"target_items"})),
            dry_run=True,
        )

    captured = capsys.readouterr()
    assert "SELECT" in captured.out, captured.out
    assert "Dry run" in captured.out, captured.out
    assert result.refreshed_count == 1


def test_execute_refresh_mode_with_watermarks(capsys):
    """Cover show_watermarks call in single_execution.execute_refresh_mode."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(STALE_SCRIPT)

    with set_rich_mode(False):
        result = execute_refresh_mode(
            executor,
            policy=RefreshPolicy(force_sources=frozenset({"target_items"})),
            print_watermarks=True,
        )

    assert result.refreshed_count == 1
    captured = capsys.readouterr()
    assert "Asset Status:" in captured.out


def test_refresh_directory_interactive_aggregates_plan(tmp_path):
    source_file = tmp_path / "source.preql"
    source_file.write_text("""
key event_id int;
property event_id.event_ts datetime;

root datasource source_events (
    event_id: event_id,
    event_ts: event_ts
)
grain (event_id)
query '''
SELECT 1 as event_id, TIMESTAMP '2024-01-10 12:00:00' as event_ts
UNION ALL
SELECT 2 as event_id, TIMESTAMP '2024-01-15 12:00:00' as event_ts
''';
""")

    base_file = tmp_path / "base.preql"
    base_file.write_text("""
import source;

datasource target_events (
    event_id: event_id,
    event_ts: event_ts
)
grain (event_id)
address target_events_table
incremental by event_ts;
""")

    consumer_file = tmp_path / "consumer.preql"
    consumer_file.write_text("""
import base;
""")

    runner = CliRunner()
    with set_rich_mode(False), patch("click.confirm", return_value=False) as confirm:
        result = runner.invoke(
            cli,
            ["refresh", str(tmp_path), "duckdb", "--interactive"],
        )

    assert result.exit_code == 2, result.output
    assert confirm.call_count == 1
    assert "target_events_table" in result.output
    assert "table not found" in result.output
    assert "Asset Status:" in result.output


def test_refresh_cli_splits_comma_separated_force_sources(tmp_path):
    script = tmp_path / "test.preql"
    script.write_text(STALE_SCRIPT)

    captured: dict[str, frozenset[str]] = {}

    def fake_run_parallel_execution(*, cli_params, **_kwargs):
        from trilogy.scripts.parallel_execution import ParallelExecutionSummary

        assert cli_params.refresh_params is not None
        captured["force_sources"] = cli_params.refresh_params.force_sources
        return ParallelExecutionSummary(
            total_scripts=1,
            successful=1,
            skipped=0,
            failed=0,
            total_duration=0.0,
            results=[],
        )

    runner = CliRunner()
    with (
        patch(
            "trilogy.scripts.refresh.run_parallel_execution",
            side_effect=fake_run_parallel_execution,
        ),
        set_rich_mode(False),
    ):
        result = runner.invoke(
            cli,
            [
                "refresh",
                str(script),
                "duckdb",
                "--force=target_items,target_events",
            ],
        )

    assert result.exit_code == 0, result.output
    assert captured["force_sources"] == frozenset({"target_items", "target_events"})


def test_refresh_directory_errors_for_unknown_force_source(tmp_path):
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "base.preql").write_text(
        _STALE_DS_SCRIPT.format(dep="source", name="base")
    )

    runner = CliRunner()
    with set_rich_mode(False):
        result = runner.invoke(
            cli,
            ["refresh", str(tmp_path), "duckdb", "--force=missing_datasource"],
        )

    assert result.exit_code == 1, result.output
    assert "Unknown datasource passed to --force: missing_datasource" in result.output


def test_refresh_stale_assets_excludes_peer_stale_from_planner():
    """When multiple datasources are stale, each refresh hides the not-yet-refreshed
    peers from the query planner so it cannot route through stale/missing sources."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text("""
        key rec_id int;
        property rec_id.rec_ts datetime;

        root datasource rec_root (
            rec_id: rec_id,
            rec_ts: rec_ts
        )
        grain (rec_id)
        query '''SELECT 1 as rec_id, TIMESTAMP '2024-01-20' as rec_ts''';

        datasource rec_stage (
            rec_id: rec_id,
            rec_ts: rec_ts
        )
        grain (rec_id)
        address rec_stage_table
        incremental by rec_ts;

        datasource rec_final (
            rec_id: rec_id,
            rec_ts: rec_ts
        )
        grain (rec_id)
        address rec_final_table
        incremental by rec_ts;
        """)

    # Snapshot which datasources are visible in the environment at each update call.
    env_at_each_refresh: list[set[str]] = []
    original_update = executor.update_datasource

    def tracking_update(datasource, keys=None, dry_run: bool = False, **kwargs):
        env_at_each_refresh.append(set(executor.environment.datasources.keys()))
        return original_update(datasource, keys, **kwargs)

    executor.update_datasource = tracking_update  # type: ignore[method-assign]

    result = refresh_stale_assets(executor)

    assert result.refreshed_count == 2
    assert len(env_at_each_refresh) == 2

    first_visible = env_at_each_refresh[0]
    second_visible = env_at_each_refresh[1]

    assert "rec_root" in first_visible
    assert "rec_root" in second_visible

    # During the first refresh, exactly one of the two stale peers is visible
    # (the other is hidden to prevent the planner routing through it).
    stale_visible_first = first_visible & {"rec_stage", "rec_final"}
    assert (
        len(stale_visible_first) == 1
    ), f"Expected one stale datasource visible during first refresh, got: {stale_visible_first}"

    # During the second refresh the first peer has been refreshed and is restored,
    # so both stale datasources are present again.
    stale_visible_second = second_visible & {"rec_stage", "rec_final"}
    assert (
        len(stale_visible_second) == 2
    ), f"Expected both stale datasources visible during second refresh, got: {stale_visible_second}"


# --- Helpers for physical graph tests ---

_SOURCE_SCRIPT = """\
key ev_id int;
property ev_id.ev_ts datetime;

root datasource src_events (
    ev_id: ev_id,
    ev_ts: ev_ts
)
grain (ev_id)
query '''SELECT 1 as ev_id, TIMESTAMP '2024-01-10 12:00:00' as ev_ts''';
"""

_STALE_DS_SCRIPT = """\
import {dep};

datasource {name} (
    ev_id: ev_id,
    ev_ts: ev_ts
)
grain (ev_id)
address {name}_table
incremental by ev_ts;
"""


def _make_cli_params(tmp_path) -> CLIRuntimeParams:
    return CLIRuntimeParams(
        input=str(tmp_path),
        dialect=Dialects.DUCK_DB,
        refresh_params=RefreshParams(force_sources=frozenset()),
    )


def test_phys_graph_independent_scripts_no_edges(tmp_path):
    """Two scripts with no import relationship → phys_graph has no edges."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "alpha.preql").write_text(
        _STALE_DS_SCRIPT.format(dep="source", name="alpha")
    )
    (tmp_path / "beta.preql").write_text(
        _STALE_DS_SCRIPT.format(dep="source", name="beta")
    )

    cli_params = _make_cli_params(tmp_path)
    with patch("click.confirm", return_value=True):
        approved, phys_graph = _preview_directory_refresh(cli_params, tmp_path)

    assert approved
    assert phys_graph is not None
    assert phys_graph.number_of_nodes() == 2
    assert phys_graph.number_of_edges() == 0


def test_phys_graph_dependent_scripts_edge_direction(tmp_path):
    """Script B imports A → phys_graph edge goes from node(A) to node(B)."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "base.preql").write_text(
        _STALE_DS_SCRIPT.format(dep="source", name="base")
    )
    (tmp_path / "derived.preql").write_text("""\
import base;

datasource derived (
    ev_id: ev_id,
    ev_ts: ev_ts
)
grain (ev_id)
address derived_table
incremental by ev_ts;
""")

    cli_params = _make_cli_params(tmp_path)
    with patch("click.confirm", return_value=True):
        approved, phys_graph = _preview_directory_refresh(cli_params, tmp_path)

    assert approved
    assert phys_graph is not None
    assert phys_graph.number_of_nodes() == 2
    assert phys_graph.number_of_edges() >= 1

    # Edge must go from base_table node → derived_table node.
    # phys_graph is string-keyed by physical address.
    addrs = set(phys_graph.nodes)
    assert "base_table" in addrs
    assert "derived_table" in addrs
    assert phys_graph.has_edge("base_table", "derived_table")
    assert not phys_graph.has_edge("derived_table", "base_table")


def test_phys_graph_no_stale_script_excluded(tmp_path):
    """A script with no stale assets does not appear in the phys_graph."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    # Only base has a stale datasource; consumer imports base but persists nothing stale
    (tmp_path / "base.preql").write_text(
        _STALE_DS_SCRIPT.format(dep="source", name="base")
    )
    (tmp_path / "consumer.preql").write_text("import base;\n")

    cli_params = _make_cli_params(tmp_path)
    with patch("click.confirm", return_value=True):
        approved, phys_graph = _preview_directory_refresh(cli_params, tmp_path)

    assert approved
    assert phys_graph is not None
    assert phys_graph.number_of_nodes() == 1
    assert next(iter(phys_graph.nodes)) == "base_table"


# Two scripts that define different ds_ids but share the same physical address
_SHARED_ADDR_SCRIPT = """\
import {dep};

datasource {name} (
    ev_id: ev_id,
    ev_ts: ev_ts
)
grain (ev_id)
address shared_physical_table
incremental by ev_ts;
"""


def test_preview_directory_probes_each_physical_asset_once(tmp_path):
    """When two scripts define datasources at the same physical address, the
    address is probed exactly once — not once per script."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "alpha.preql").write_text(
        _SHARED_ADDR_SCRIPT.format(dep="source", name="alpha")
    )
    (tmp_path / "beta.preql").write_text(
        _SHARED_ADDR_SCRIPT.format(dep="source", name="beta")
    )

    probe_calls: list[str] = []
    original = BaseStateStore.watermark_asset

    def counting(self, datasource, executor):  # type: ignore[override]
        probe_calls.append(datasource.identifier)
        return original(self, datasource, executor)

    cli_params = _make_cli_params(tmp_path)
    with patch.object(BaseStateStore, "watermark_asset", counting):
        _preview_directory_refresh(cli_params, tmp_path)

    # alpha and beta share the same physical address — only one should be probed
    assert probe_calls.count("alpha") + probe_calls.count("beta") == 1


def test_preview_directory_excludes_root_addresses_from_list(tmp_path):
    """Root datasources (marked with the 'root' modifier) must not appear in the
    physical-asset list — only non-root addresses should be shown and probed."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "alpha.preql").write_text(
        _STALE_DS_SCRIPT.format(dep="source", name="alpha")
    )

    import trilogy.scripts.display as display_mod

    listed: list[list[str]] = []
    original = display_mod.show_managed_asset_list

    def capturing(addresses: list[str]) -> None:
        listed.append(list(addresses))
        return original(addresses)

    cli_params = _make_cli_params(tmp_path)
    with patch.object(display_mod, "show_managed_asset_list", capturing):
        _preview_directory_refresh(cli_params, tmp_path)

    assert listed, "show_managed_asset_list should have been called"
    # Only the non-root address (alpha_table) should appear — the root datasource
    # (src_events) is used only for watermark comparison and must be excluded
    assert listed[0] == ["alpha_table"]


def test_preview_directory_import_only_script_does_not_reprobe(tmp_path):
    """A script that only imports another script should not trigger a second
    probe for the physical assets it inherits via that import."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "alpha.preql").write_text(
        _SHARED_ADDR_SCRIPT.format(dep="source", name="alpha")
    )
    # consumer only imports alpha — no new datasources, just inherits alpha's env
    (tmp_path / "consumer.preql").write_text("import alpha;\n")

    probe_calls: list[str] = []
    original = BaseStateStore.watermark_asset

    def counting(self, datasource, executor):  # type: ignore[override]
        probe_calls.append(datasource.identifier)
        return original(self, datasource, executor)

    cli_params = _make_cli_params(tmp_path)
    with patch.object(BaseStateStore, "watermark_asset", counting):
        _preview_directory_refresh(cli_params, tmp_path)

    # alpha owns shared_physical_table; consumer's import must not cause a second probe
    assert probe_calls.count("alpha") == 1


def test_preview_directory_root_probe_uses_matching_namespace(tmp_path):
    """Root probes must run in a script whose concept namespace matches the target."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "base.preql").write_text("""\
import source as src;

datasource target_events (
    ev_id: src.ev_id,
    ev_ts: src.ev_ts
)
grain (src.ev_id)
address target_events_table
incremental by src.ev_ts;
""")

    cli_params = _make_cli_params(tmp_path)
    approved, phys_graph = _preview_directory_refresh(cli_params, tmp_path)

    assert approved
    assert phys_graph is not None
    assert set(phys_graph.nodes) == {"target_events_table"}


def test_preview_directory_relative_input_matches_absolute_behavior(
    tmp_path, monkeypatch
):
    """Relative refresh paths should resolve to the same script ownership as absolute ones."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "base.preql").write_text("""\
import source as src;

datasource target_events (
    ev_id: src.ev_id,
    ev_ts: src.ev_ts
)
grain (src.ev_id)
address target_events_table
incremental by src.ev_ts;
""")

    monkeypatch.chdir(tmp_path.parent)
    relative_input = Path(tmp_path.name)
    cli_params = CLIRuntimeParams(
        input=str(relative_input),
        dialect=Dialects.DUCK_DB,
        refresh_params=RefreshParams(force_sources=frozenset()),
    )

    approved, phys_graph = _preview_directory_refresh(cli_params, relative_input)

    assert approved
    assert phys_graph is not None
    assert set(phys_graph.nodes) == {"target_events_table"}


def test_preview_directory_fails_when_root_probe_coverage_is_missing(tmp_path, capsys):
    """Silent root probe misses should fail validation instead of reporting up to date."""
    (tmp_path / "source.preql").write_text(_SOURCE_SCRIPT)
    (tmp_path / "base.preql").write_text("""\
import source as src;

datasource target_events (
    ev_id: src.ev_id,
    ev_ts: src.ev_ts
)
grain (src.ev_id)
address target_events_table
incremental by src.ev_ts;
""")

    cli_params = _make_cli_params(tmp_path)
    with (
        set_rich_mode(False),
        patch("trilogy.scripts.refresh._collect_root_watermarks", return_value={}),
        pytest.raises(Exit) as exc_info,
    ):
        _preview_directory_refresh(cli_params, tmp_path)

    assert exc_info.value.exit_code == 1
    captured = capsys.readouterr()
    assert "root watermark concepts were planned but never collected" in captured.err


def test_refresh_multiple_aggregate_persists_with_shared_count(tmp_path):
    """Regression: refreshing several persisted aggregate datasources that share
    the same `count` aggregate concept used to crash inside the planner with
    KeyError 'c~local._virt_agg_count_..._@Grain<Abstract>' because
    reinject_common_join_keys_v2 added a virtual aggregate concept node to the
    pruned graph via add_edge without a corresponding entry in g.concepts."""
    fixture_path = (
        Path(__file__).parent
        / "test_data"
        / "refresh_aggregate_count"
        / "aggregates.preql"
    )
    executor = Dialects.DUCK_DB.default_executor()
    executor.environment.working_path = str(fixture_path.parent)
    executor.parse_text(fixture_path.read_text(), root=fixture_path)

    result = refresh_stale_assets(
        executor,
        policy=RefreshPolicy(
            force_sources=frozenset(
                {
                    "flight_count_total",
                    "flight_count_by_year",
                    "flight_count_by_carrier",
                    "flight_count_by_origin",
                    "flight_count_by_date",
                }
            )
        ),
        dry_run=True,
    )
    assert result.refreshed_count == 5


def test_refresh_asset_error_includes_datasource_context():
    """A failure inside update_datasource is wrapped with the asset id and
    reason so users can tell which datasource broke without --debug."""
    from trilogy.execution.state import RefreshAssetError, execute_refresh_plan
    from trilogy.execution.state.state_store import RefreshPlan

    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(STALE_SCRIPT)

    boom = RuntimeError("planner exploded")

    def raising(self, *args, **kwargs):
        raise boom

    plan = RefreshPlan(
        stale_assets=[
            StaleAsset(datasource_id="target_items", reason="forced rebuild")
        ],
        forced_assets=[],
        watermarks={},
        concept_max_watermarks={},
        root_assets=0,
        all_assets=0,
    )

    with (
        patch(
            "trilogy.executor.Executor.update_datasource",
            new=raising,
        ),
        pytest.raises(RefreshAssetError) as info,
    ):
        execute_refresh_plan(executor, plan, dry_run=True)

    err = info.value
    assert err.datasource_id == "target_items"
    assert err.reason == "forced rebuild"
    assert err.original is boom
    assert "target_items" in str(err)
    assert "forced rebuild" in str(err)
    assert "planner exploded" in str(err)


def test_execute_physical_node_prints_refreshed_count(tmp_path, capsys):
    """execute_managed_node_for_refresh prints a summary after refreshing."""
    script = tmp_path / "test.preql"
    script.write_text(STALE_SCRIPT)
    executor = Dialects.DUCK_DB.default_executor()
    with open(script) as f:
        executor.parse_text(f.read(), root=script)

    from trilogy.execution.state import StaleAsset
    from trilogy.scripts.dependency import ManagedRefreshNode, ScriptNode

    node = ManagedRefreshNode(
        address="target_items_table",
        owner_script=ScriptNode(path=script),
        assets=[StaleAsset(datasource_id="target_items", reason="forced rebuild")],
    )

    with set_rich_mode(False):
        stats = execute_managed_node_for_refresh(
            executor,
            node,
            quiet=False,
            print_watermarks=False,
            interactive=False,
            dry_run=False,
        )

    assert stats.update_count == 1
    captured = capsys.readouterr()
    assert "Refreshed 1 asset(s)" in captured.out
    assert "target_items_table" in captured.out


def _managed_node(address: str, script_path: str) -> ManagedRefreshNode:
    return ManagedRefreshNode(
        address=address,
        owner_script=ScriptNode(path=Path(script_path)),
        assets=[],
    )


def test_managed_dependency_edges_same_script_orders_by_line():
    """Two assets in one script are ordered by definition line, not cyclic.

    nx.has_path(G, n, n) is trivially True, so without the same-owner handling both
    addresses would get edges to each other, leaving the executor with no
    in-degree-0 node and deadlocking the refresh. Instead the earlier-defined asset
    must run first, giving a single acyclic edge.
    """
    script = "data/raw/vehicle.preql"
    physical_nodes = {
        "lvs_info.parquet": _managed_node("lvs_info.parquet", script),
        "lv_info.parquet": _managed_node("lv_info.parquet", script),
    }
    script_graph = nx.DiGraph()
    script_graph.add_node(str(Path(script)))
    addr_line = {"lv_info.parquet": 10, "lvs_info.parquet": 40}

    edges = _managed_dependency_edges(physical_nodes, script_graph, addr_line)

    assert edges == [("lv_info.parquet", "lvs_info.parquet")]
    g = nx.DiGraph()
    g.add_nodes_from(physical_nodes)
    g.add_edges_from(edges)
    assert list(nx.simple_cycles(g)) == []
    assert any(g.in_degree(n) == 0 for n in g.nodes())


def test_managed_dependency_edges_same_script_missing_lines_no_cycle():
    """Missing line info still yields a single acyclic edge (address tie-break)."""
    script = "data/raw/vehicle.preql"
    physical_nodes = {
        "b.parquet": _managed_node("b.parquet", script),
        "a.parquet": _managed_node("a.parquet", script),
    }
    script_graph = nx.DiGraph()
    script_graph.add_node(str(Path(script)))

    edges = _managed_dependency_edges(physical_nodes, script_graph, {})

    assert edges == [("a.parquet", "b.parquet")]


def test_managed_dependency_edges_cross_script_dependency():
    """A real cross-script dependency still yields a directed edge."""
    upstream = "data/raw/source.preql"
    downstream = "data/derived/consumer.preql"
    physical_nodes = {
        "source.parquet": _managed_node("source.parquet", upstream),
        "consumer.parquet": _managed_node("consumer.parquet", downstream),
    }
    script_graph = nx.DiGraph()
    script_graph.add_edge(str(Path(upstream)), str(Path(downstream)))

    edges = _managed_dependency_edges(physical_nodes, script_graph, {})

    assert edges == [("source.parquet", "consumer.parquet")]


ROOTLESS_MODEL = """key id int;
property id.created_at datetime;

{root}datasource events (
    id: id,
    created_at: created_at,
)
grain (id)
query '''
SELECT 1 AS id, TIMESTAMP '2024-01-01 10:00:00' AS created_at
UNION ALL SELECT 2, TIMESTAMP '2024-01-02 11:00:00'
''';

auto daily_count <- count(id) by created_at.date;

datasource daily (
    date: created_at.date,
    daily_count: daily_count,
)
grain (created_at.date)
address daily
incremental by created_at.date
;
"""


def _rootless_workspace(
    tmp_path: Path, root: bool = False, empty_target: bool = False
) -> Path:
    (tmp_path / "model.preql").write_text(
        ROOTLESS_MODEL.format(root="root " if root else ""), encoding="utf-8"
    )
    (tmp_path / "trilogy.toml").write_text(
        '[engine]\ndialect = "duck_db"\n\n[engine.config]\npath = "'
        + (tmp_path / "w.duckdb").as_posix()
        + '"\n',
        encoding="utf-8",
    )
    if empty_target:
        assert CliRunner().invoke(cli, ["refresh", str(tmp_path)]).exit_code == 0
        import duckdb

        con = duckdb.connect(str(tmp_path / "w.duckdb"))
        try:
            con.execute("DELETE FROM daily")
        finally:
            con.close()
    return tmp_path


class TestRefreshWithoutASourceOfTruth:
    """A refresh that can never do anything must say so.

    With no `root datasource` there is no expected side, so every managed asset
    that exists reads fresh and refresh reports "all assets are up to date",
    even for a target table that holds nothing. That is indistinguishable from
    success.
    """

    def test_rootless_refresh_that_did_nothing_errors(self, tmp_path):
        ws = _rootless_workspace(tmp_path, empty_target=True)
        result = CliRunner().invoke(cli, ["refresh", str(ws)])

        assert result.exit_code == 1, result.output
        assert "no `root datasource`" in _unwrapped(result.output)
        # Actionable, not just a complaint.
        assert "--force" in result.output

    def test_a_single_file_refresh_errors_the_same_way(self, tmp_path):
        """The guard belongs to the verdict, not to directory mode. Refreshing
        the file directly reaches the same false "up to date"."""
        ws = _rootless_workspace(tmp_path, empty_target=True)
        result = CliRunner().invoke(cli, ["refresh", str(ws / "model.preql")])

        assert result.exit_code == 1, result.output
        assert "no `root datasource`" in _unwrapped(result.output)

    def test_a_single_file_refresh_with_a_built_target_is_not_an_error(self, tmp_path):
        ws = _rootless_workspace(tmp_path)
        model = str(ws / "model.preql")
        assert (
            CliRunner().invoke(cli, ["refresh", model, "--force", "daily"]).exit_code
            == 0
        )

        result = CliRunner().invoke(cli, ["refresh", model])
        assert result.exit_code in (0, 2), result.output
        assert "Nothing can be refreshed" not in result.output

    def test_an_asset_with_no_watermark_row_at_all_counts_as_empty(self, tmp_path):
        """The table is absent, so the plan holds no watermark entry for it —
        distinct from an entry whose values are all None, and the same verdict."""
        from trilogy.scripts.common import require_a_source_of_truth

        ws = _rootless_workspace(tmp_path)
        env, _ = parse(ROOTLESS_MODEL.format(root=""))
        with pytest.raises(Exit):
            require_a_source_of_truth(env.datasources.values(), {})
        assert ws.exists()

    def test_rootless_state_still_reports(self, tmp_path):
        """Observation is legitimate without roots — only refresh is impossible.
        `state` says `level: scan` rather than pretending to an expected side."""
        ws = _rootless_workspace(tmp_path)
        result = CliRunner().invoke(cli, ["state", str(ws)])

        assert result.exit_code == 0, result.output

    def test_rootless_missing_target_builds_without_force(self, tmp_path):
        ws = _rootless_workspace(tmp_path)
        result = CliRunner().invoke(cli, ["refresh", str(ws)])

        assert result.exit_code == 0, result.output
        import duckdb

        con = duckdb.connect(str(ws / "w.duckdb"))
        try:
            rows = con.execute("select count(*) from daily").fetchone()
        finally:
            con.close()
        assert rows == (2,)

    def test_rootless_refresh_with_force_still_builds(self, tmp_path):
        """--force is the escape hatch the error points at, so it must work."""
        ws = _rootless_workspace(tmp_path)
        result = CliRunner().invoke(cli, ["refresh", str(ws), "--force", "daily"])

        assert result.exit_code == 0, result.output
        import duckdb

        con = duckdb.connect(str(ws / "w.duckdb"))
        try:
            tables = con.execute(
                "select table_name from information_schema.tables"
            ).fetchall()
        finally:
            con.close()
        assert ("daily",) in tables

    def test_a_rooted_model_with_nothing_to_do_is_not_an_error(self, tmp_path):
        """The guard must not fire on the ordinary no-op: build it, then refresh
        again and get a plain 'up to date'."""
        ws = _rootless_workspace(tmp_path, root=True)
        assert CliRunner().invoke(cli, ["refresh", str(ws)]).exit_code in (0, 2)

        result = CliRunner().invoke(cli, ["refresh", str(ws)])
        assert result.exit_code in (0, 2), result.output
        assert "no `root datasource`" not in result.output

    def test_rootless_but_populated_is_not_an_error(self, tmp_path):
        """The line the guard draws. A rootless project whose target already
        holds data cannot be *judged* — uninformative, not a lie — so it stays a
        plain no-op. Only an empty target makes "up to date" false.
        """
        ws = _rootless_workspace(tmp_path)
        assert CliRunner().invoke(cli, ["refresh", str(ws)]).exit_code == 0

        result = CliRunner().invoke(cli, ["refresh", str(ws)])
        assert result.exit_code in (0, 2), result.output
        assert "Nothing can be refreshed" not in result.output

    def test_a_source_defined_by_an_inline_query_is_not_a_refresh_target(
        self, tmp_path
    ):
        """Not everything non-root is something refresh maintains. A datasource
        backed by an inline query is a source, not a table anyone builds, so a
        project of only those has legitimately nothing to do."""
        (tmp_path / "model.preql").write_text(
            "key x int;\n\n"
            "datasource x_source (\n    x,\n)\ngrain (x)\n"
            "query '''select 1 as x''';\n",
            encoding="utf-8",
        )
        (tmp_path / "trilogy.toml").write_text(
            '[engine]\ndialect = "duck_db"\n', encoding="utf-8"
        )
        result = CliRunner().invoke(cli, ["refresh", str(tmp_path)])

        assert result.exit_code in (0, 2), result.output
        assert "Nothing can be refreshed" not in result.output


def test_cli_params_derives_dry_run_from_refresh_params():
    """One flag, two carriers: a caller that fills in only the deep one must
    not produce an invocation that reports itself as a real run."""
    from trilogy.scripts.common import CLIRuntimeParams, RefreshParams

    params = CLIRuntimeParams(input=".", refresh_params=RefreshParams(dry_run=True))
    assert params.dry_run is True

    assert CLIRuntimeParams(input=".").dry_run is False
    assert CLIRuntimeParams(input=".", refresh_params=RefreshParams()).dry_run is False
