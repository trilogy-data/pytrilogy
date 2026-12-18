"""Parquet write options: `storage (...)` per datasource, `[parquet]` per
project, applied by DuckDB's `COPY` and by the client-side pyarrow writer."""

from pathlib import Path

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from trilogy import Dialects, Executor
from trilogy.core.enums import IOType
from trilogy.core.exceptions import ConfigurationException, InvalidSyntaxException
from trilogy.core.models.environment.environment import Environment
from trilogy.execution.client_copy import pyarrow_parquet_options, write_rows
from trilogy.execution.config import audit_config_file, load_config_file
from trilogy.parsing.render import Renderer
from trilogy.parsing.v2.lark_backend import parse_lark
from trilogy.parsing.v2.model import HydrationError
from trilogy.parsing.v2.pest_backend import parse_pest
from trilogy.scripts.trilogy import cli

MODEL = """
key id int;
property id.name string;
datasource raw (id, name) grain (id)
query '''select range::int as id, 'n' || range::varchar as name from range(5000)''';
"""


def _datasource(target: Path, storage: str = "") -> str:
    return (
        MODEL
        + f"datasource out (id, name) grain (id) file `{target.as_posix()}`{storage};"
    )


def _column(path: Path, index: int = 0):
    return pq.ParquetFile(path).metadata.row_group(0).column(index)


def _build(executor: Executor, target: Path, storage: str = "") -> None:
    executor.parse_text(_datasource(target, storage))
    executor.update_datasource(executor.environment.datasources["out"])


@pytest.mark.parametrize(
    "storage",
    [
        "parquet_version = 'v2'",
        "parquet_version = 'V1'",
        "compression = 'zstd', compression_level = 9",
        "compression = 'lz4_raw', row_group_size = 2048",
    ],
)
def test_storage_accepts_parquet_options(storage: str) -> None:
    env = Environment()
    env.parse(
        MODEL + f"datasource out (id) grain (id) file `o.parquet` storage ({storage});"
    )
    assert env.datasources["out"].storage


@pytest.mark.parametrize(
    "storage, message",
    [
        ("parquet_version = 'v3'", "must be one of: v1, v2"),
        ("compression = 'lzma'", "must be one of: uncompressed"),
        ("compression_level = 'high'", "must be int"),
        ("parquet_version = 2", "must be str"),
    ],
)
def test_storage_rejects_bad_parquet_options(storage: str, message: str) -> None:
    with pytest.raises((InvalidSyntaxException, HydrationError), match=message):
        Environment().parse(
            MODEL
            + f"datasource out (id) grain (id) file `o.parquet` storage ({storage});"
        )


def test_duckdb_writes_project_default_v2(tmp_path: Path) -> None:
    target = tmp_path / "out.parquet"
    executor = Dialects.DUCK_DB.default_executor()
    executor.parquet_options = {"parquet_version": "v2", "compression": "zstd"}
    _build(executor, target)
    column = _column(target)
    assert column.compression == "ZSTD"
    assert "DELTA_BINARY_PACKED" in column.encodings


def test_datasource_storage_overrides_project_default(tmp_path: Path) -> None:
    target = tmp_path / "out.parquet"
    executor = Dialects.DUCK_DB.default_executor()
    executor.parquet_options = {"parquet_version": "v2", "compression": "zstd"}
    _build(executor, target, " storage (compression = 'gzip', row_group_size = 2048)")
    column = _column(target)
    assert column.compression == "GZIP"
    assert "DELTA_BINARY_PACKED" in column.encodings
    assert pq.ParquetFile(target).metadata.num_row_groups == 3


def test_duckdb_default_is_v1(tmp_path: Path) -> None:
    target = tmp_path / "out.parquet"
    _build(Dialects.DUCK_DB.default_executor(), target)
    assert "DELTA_BINARY_PACKED" not in _column(target).encodings


def test_copy_statement_uses_project_default(tmp_path: Path) -> None:
    target = tmp_path / "adhoc.parquet"
    executor = Dialects.DUCK_DB.default_executor()
    executor.parquet_options = {"compression": "uncompressed"}
    executor.execute_text(
        MODEL + f"copy into parquet '{target.as_posix()}' from select id, name;"
    )
    assert _column(target).compression == "UNCOMPRESSED"


def test_project_default_not_applied_to_csv(tmp_path: Path) -> None:
    target = tmp_path / "adhoc.csv"
    executor = Dialects.DUCK_DB.default_executor()
    executor.parquet_options = {"parquet_version": "v2"}
    executor.execute_text(
        MODEL + f"copy into csv '{target.as_posix()}' from select id;"
    )
    assert target.read_text().startswith("id\n")


def test_client_side_copy_uses_project_default(tmp_path: Path) -> None:
    target = tmp_path / "client.parquet"
    executor = Dialects.SQLITE.default_executor()
    executor.parquet_options = {"compression": "zstd", "parquet_version": "v2"}
    executor.execute_text(
        "key id int; datasource raw (id) grain (id) query '''select 1 id''';"
        + f"copy into parquet '{target.as_posix()}' from select id;"
    )
    assert _column(target).compression == "ZSTD"
    assert pq.read_table(target).to_pylist() == [{"id": 1}]


def test_pyarrow_option_translation() -> None:
    assert pyarrow_parquet_options(
        {
            "parquet_version": "V2",
            "compression": "uncompressed",
            "compression_level": 3,
            "row_group_size": 10,
        }
    ) == {
        "data_page_version": "2.0",
        "compression": "none",
        "compression_level": 3,
        "row_group_size": 10,
    }
    assert pyarrow_parquet_options(
        {"parquet_version": "v1", "compression": "lz4_raw"}
    ) == {
        "data_page_version": "1.0",
        "compression": "lz4",
    }
    assert pyarrow_parquet_options(None) == {}


@pytest.mark.parametrize(
    "codec", ["uncompressed", "snappy", "gzip", "zstd", "brotli", "lz4", "lz4_raw"]
)
def test_write_rows_accepts_every_codec(tmp_path: Path, codec: str) -> None:
    target = tmp_path / "rows.parquet"
    write_rows(str(target), IOType.PARQUET, ["a"], [[1], [2]], {"compression": codec})
    assert pq.read_table(target).to_pylist() == [{"a": 1}, {"a": 2}]


def test_config_parquet_section(tmp_path: Path) -> None:
    toml_path = tmp_path / "trilogy.toml"
    toml_path.write_text(
        '[parquet]\nparquet_version = "v2"\ncompression = "zstd"\n'
        "compression_level = 9\nrow_group_size = 4096\n"
    )
    assert load_config_file(toml_path).parquet == {
        "parquet_version": "v2",
        "compression": "zstd",
        "compression_level": 9,
        "row_group_size": 4096,
    }
    assert audit_config_file(toml_path) == []


def test_config_parquet_defaults_empty(tmp_path: Path) -> None:
    toml_path = tmp_path / "trilogy.toml"
    toml_path.write_text('[engine]\ndialect = "duckdb"\n')
    assert load_config_file(toml_path).parquet == {}


@pytest.mark.parametrize(
    "body, message",
    [
        ('version = "v2"', "`version` is not an option"),
        ('parquet_version = "v9"', "must be one of"),
        ("row_group_size = 0", "must be positive"),
    ],
)
def test_config_parquet_rejects(tmp_path: Path, body: str, message: str) -> None:
    toml_path = tmp_path / "trilogy.toml"
    toml_path.write_text(f"[parquet]\n{body}\n")
    with pytest.raises(ConfigurationException, match=rf"\[parquet\]: .*{message}"):
        load_config_file(toml_path)


def test_audit_warns_unknown_parquet_key(tmp_path: Path) -> None:
    toml_path = tmp_path / "trilogy.toml"
    toml_path.write_text('[parquet]\nversion = "v2"\n')
    assert any("'version'" in w for w in audit_config_file(toml_path))


def test_cli_run_applies_parquet_section(tmp_path: Path) -> None:
    target = tmp_path / "cli.parquet"
    toml_path = tmp_path / "trilogy.toml"
    toml_path.write_text(
        '[engine]\ndialect = "duckdb"\n\n[parquet]\nparquet_version = "v2"\ncompression = "zstd"\n'
    )
    script = tmp_path / "write.preql"
    script.write_text(
        MODEL + f"copy into parquet '{target.as_posix()}' from select id, name;"
    )
    result = CliRunner().invoke(
        cli, ["run", str(script), "duckdb", "--config", str(toml_path)]
    )
    assert result.exit_code == 0, result.output
    column = _column(target)
    assert column.compression == "ZSTD"
    assert "DELTA_BINARY_PACKED" in column.encodings


TEMPLATE_STORAGE = (
    " storage (parquet_version = 'v2', compression = 'zstd', compression_level = 9)"
)


def _templated(target: Path) -> str:
    return (
        MODEL
        + f"template datasource out_base (id, name) grain (id){TEMPLATE_STORAGE};\n"
        + f"datasource out extends out_base () file `{target.as_posix()}`;"
    )


@pytest.mark.parametrize("backend", [parse_lark, parse_pest])
def test_storage_parquet_options_parse_on_both_backends(backend) -> None:
    backend(_templated(Path("out.parquet")))


def test_datasource_storage_alone_writes_zstd_v2(tmp_path: Path) -> None:
    target = tmp_path / "out.parquet"
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(_templated(target))
    datasource = executor.environment.datasources["out"]
    assert datasource.storage == {
        "parquet_version": "v2",
        "compression": "zstd",
        "compression_level": 9,
    }
    executor.update_datasource(datasource)
    column = _column(target)
    assert column.compression == "ZSTD"
    assert "DELTA_BINARY_PACKED" in column.encodings


def test_client_side_build_honors_datasource_storage(tmp_path: Path) -> None:
    target = tmp_path / "client.parquet"
    executor = Dialects.SQLITE.default_executor()
    executor.parse_text(
        "key id int; datasource raw (id) grain (id) query '''select 1 id''';"
        + f"datasource out (id) grain (id) file `{target.as_posix()}`"
        + " storage (compression = 'brotli');"
    )
    executor.update_datasource(executor.environment.datasources["out"])
    assert _column(target).compression == "BROTLI"


def test_storage_parquet_options_round_trip() -> None:
    env = Environment()
    env.parse(_templated(Path("out.parquet")))
    rendered = Renderer().to_string(env.datasource_templates["out_base"])
    again = Environment()
    again.parse(MODEL + rendered)
    assert (
        again.datasource_templates["out_base"].storage
        == env.datasource_templates["out_base"].storage
    )


def test_storage_parquet_options_change_the_fingerprint() -> None:
    from trilogy.core.fingerprint import _Canonicalizer

    def digest(storage: str) -> str:
        env = Environment()
        env.parse(MODEL + f"datasource out (id) grain (id) file `o.parquet`{storage};")
        return _Canonicalizer(env, deep=False).datasource_hash(env.datasources["out"])

    assert (
        len(
            {
                digest(""),
                digest(" storage (parquet_version = 'v2')"),
                digest(" storage (compression = 'zstd')"),
            }
        )
        == 3
    )
