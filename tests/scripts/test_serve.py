"""Integration tests for the serve command."""

import json
import socket
import tempfile
import textwrap
import threading
import time
import traceback
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from click.testing import CliRunner

from trilogy.execution.state.snapshot import StateSnapshot
from trilogy.scripts.serve_helpers import REMOTE_STORE_CONTRACT_VERSION, StudioBundle
from trilogy.scripts.trilogy import cli

pytest.importorskip("fastapi")
pytest.importorskip("uvicorn")

from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.logs import get_logger_provider

from trilogy.scripts.serve import (
    build_hosted_studio_link,
    build_local_studio_link,
    build_store_id,
    create_app,
    is_loopback_studio,
)


def create_test_app(
    directory_path: Path,
    base_url: str = "testserver",
    engine: str = "generic",
    port: int = 80,
    startup_scripts: list[Path] | None = None,
):
    """Create a test FastAPI app using the same logic as serve.py."""
    app = FastAPI(title="Trilogy Model Server", version="1.0.0")
    app = create_app(
        app,
        engine,
        directory_path,
        base_url,
        port,
        startup_scripts=startup_scripts,
    )

    return app


def test_serve_first_request_with_logging(tmp_path: Path) -> None:
    app = FastAPI(telemetry={"logger_provider": get_logger_provider()})
    create_app(app, "generic", tmp_path, "testserver", 80)
    with TestClient(app) as client:
        assert client.get("/").status_code == 200


def test_serve_root_endpoint():
    """Test the root endpoint returns server information."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        test_file = tmppath / "test.preql"
        test_file.write_text("select 1;")

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.get("/")
        assert response.status_code == 200
        data = response.json()
        assert data["message"] == "Trilogy Model Server"
        assert "with 1 files" in data["description"]
        assert "/index.json" in data["endpoints"]
        assert data["contract_version"] == REMOTE_STORE_CONTRACT_VERSION


def test_serve_index_endpoint_empty():
    """Test index endpoint with no files still shows the directory as a model."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.get("/index.json")
        assert response.status_code == 200
        data = response.json()
        assert "name" in data
        # Even with no files, we still have one model (the directory itself)
        assert len(data["models"]) == 1


def test_serve_index_endpoint_with_files():
    """Test index endpoint with directory represented as single model."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()

        file1 = tmppath / "model1.preql"
        file1.write_text("select 1;")

        subdir = tmppath / "nested"
        subdir.mkdir()
        file2 = subdir / "model2.preql"
        file2.write_text("select 2;")

        app = create_test_app(tmppath, "testserver")
        client = TestClient(app)

        response = client.get("/index.json")
        assert response.status_code == 200
        data = response.json()

        # Now we should only have one model (the directory)
        assert len(data["models"]) == 1
        assert data["models"][0]["name"] == "my_model"
        assert data["models"][0]["url"] == "http://testserver/models/my_model.json"


def test_serve_get_model_not_found():
    """Test getting a model that doesn't exist returns 404."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.get("/models/nonexistent.json")
        assert response.status_code == 404


def test_serve_get_model_success():
    """Test getting a model successfully - directory as model with components."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "customer"
        tmppath.mkdir()
        test_file = tmppath / "base.preql"
        test_file.write_text("# Customer data model\nkey customer_id int;")

        app = create_test_app(tmppath, "testserver")
        client = TestClient(app)

        response = client.get("/models/customer.json")
        assert response.status_code == 200
        data = response.json()

        assert data["name"] == "customer"
        assert data["description"] == "Customer data model"
        assert data["engine"] == "generic"
        assert len(data["components"]) == 1
        assert data["components"][0]["url"] == "http://testserver/files/base.preql"
        assert data["components"][0]["name"] == "base"
        assert data["components"][0]["type"] == "trilogy"
        assert data["components"][0]["purpose"] == "source"


def test_serve_get_model_with_multiple_components():
    """Test getting a model with multiple component files."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "finance"
        tmppath.mkdir()

        file1 = tmppath / "aaa_revenue.preql"
        file1.write_text("# Revenue calculations\nkey revenue_id int;")

        file2 = tmppath / "expenses.preql"
        file2.write_text("key expense_id int;")

        app = create_test_app(tmppath, "http://testserver")
        client = TestClient(app)

        response = client.get("/models/finance.json")
        assert response.status_code == 200
        data = response.json()

        assert data["name"] == "finance"
        # Description comes from first file alphabetically (aaa_revenue)
        assert data["description"] == "Revenue calculations"
        assert len(data["components"]) == 2

        # Check both components are included
        component_names = {c["name"] for c in data["components"]}
        assert component_names == {"aaa_revenue", "expenses"}


def test_serve_get_file_not_found():
    """Test getting a file that doesn't exist returns 404."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.get("/files/nonexistent.preql")
        assert response.status_code == 404


def test_serve_get_file_success():
    """Test getting a file successfully."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        test_file = tmppath / "query.preql"
        content = "select customer_id, sum(revenue)\nfrom sales\ngroup by customer_id;"
        test_file.write_text(content)

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.get("/files/query.preql")
        assert response.status_code == 200
        assert response.text == content
        assert response.headers["content-type"] == "text/plain; charset=utf-8"


def test_serve_get_sql_file_success():
    """Test getting a SQL file successfully."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        test_file = tmppath / "setup.sql"
        content = "CREATE TABLE customers (id INT, name VARCHAR(100));"
        test_file.write_text(content)

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.get("/files/setup.sql")
        assert response.status_code == 200
        assert response.text == content
        assert response.headers["content-type"] == "text/plain; charset=utf-8"


def test_serve_get_file_nested():
    """Test getting a nested file."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        subdir = tmppath / "models" / "core"
        subdir.mkdir(parents=True)
        test_file = subdir / "base.preql"
        content = "key id int;\nproperty id.name string;"
        test_file.write_text(content)

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.get("/files/models/core/base.preql")
        assert response.status_code == 200
        assert response.text == content


def test_serve_model_with_sql_files():
    """Test that SQL files are included as components with type='sql'."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "mymodel"
        tmppath.mkdir()

        preql_file = tmppath / "data.preql"
        preql_file.write_text("key id int;")

        sql_file = tmppath / "setup.sql"
        sql_file.write_text("CREATE TABLE test (id INT);")

        app = create_test_app(tmppath, "testserver")
        client = TestClient(app)

        response = client.get("/models/mymodel.json")
        assert response.status_code == 200
        data = response.json()

        assert len(data["components"]) == 2

        # Check both file types are included
        types = {c["type"] for c in data["components"]}
        assert types == {"trilogy", "sql"}

        # Verify SQL file has correct type
        sql_component = next(c for c in data["components"] if c["name"] == "setup")
        assert sql_component["type"] == "sql"
        assert sql_component["url"] == "http://testserver/files/setup.sql"


def test_serve_cors_headers():
    """Test that CORS headers are set correctly."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.options("/", headers={"Origin": "http://example.com"})
        assert response.headers["access-control-allow-origin"] == "*"


def test_serve_index_urls_use_base_url():
    """Test that index URLs use the provided base_url correctly."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "mymodel"
        tmppath.mkdir()
        test_file = tmppath / "test.preql"
        test_file.write_text("select 1;")

        # Test with custom base URL
        app = create_test_app(tmppath, "myserver.com", port=9000)
        client = TestClient(app)

        response = client.get("/index.json")
        assert response.status_code == 200
        data = response.json()

        assert len(data["models"]) == 1
        assert (
            data["models"][0]["url"] == "http://myserver.com:9000/models/mymodel.json"
        )


def test_serve_model_components_use_base_url():
    """Test that model components use the provided base_url correctly."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "mymodel"
        tmppath.mkdir()
        test_file = tmppath / "model.preql"
        test_file.write_text("select 1;")

        # Test with custom base URL
        app = create_test_app(tmppath, "myserver.com", port=9000)
        client = TestClient(app)

        response = client.get("/models/mymodel.json")
        assert response.status_code == 200
        data = response.json()

        assert len(data["components"]) == 1
        assert (
            data["components"][0]["url"] == "http://myserver.com:9000/files/model.preql"
        )


def test_serve_with_real_test_files():
    """Test serve with actual test files from the project."""
    test_dir = Path(__file__).parent.parent / "modeling" / "aggregates"

    if not test_dir.exists():
        pytest.skip("Test modeling directory not found")

    app = create_test_app(test_dir, "testserver")
    client = TestClient(app)

    # Test root
    response = client.get("/")
    assert response.status_code == 200

    # Test index - should have one model (the directory)
    response = client.get("/index.json")
    assert response.status_code == 200
    data = response.json()
    assert len(data["models"]) == 1

    # Test getting the model
    model_name = data["models"][0]["name"]
    safe_name = model_name.replace("/", "-")
    response = client.get(f"/models/{safe_name}.json")
    assert response.status_code == 200
    model_data = response.json()

    # The model should have components (the individual files)
    assert len(model_data["components"]) > 0

    # Test getting a file
    first_component = model_data["components"][0]
    file_url = first_component["url"].replace("http://testserver/files/", "")
    response = client.get(f"/files/{file_url}")
    assert response.status_code == 200
    assert len(response.text) > 0


def test_serve_localhost_url_when_host_is_0_0_0_0():
    """Test that URLs use localhost instead of 0.0.0.0 for proper resolution."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "testmodel"
        tmppath.mkdir()
        test_file = tmppath / "test.preql"
        test_file.write_text("select 1;")

        # Simulate what serve.py does when host is 0.0.0.0
        host = "0.0.0.0"
        port = 8100
        url_host = "localhost" if host == "0.0.0.0" else host

        app = create_test_app(tmppath, url_host, port=port)
        client = TestClient(app)

        # Check index URLs use localhost
        response = client.get("/index.json")
        assert response.status_code == 200
        data = response.json()
        assert len(data["models"]) == 1
        assert data["models"][0]["url"] == "http://localhost:8100/models/testmodel.json"

        # Check model component URLs use localhost
        response = client.get("/models/testmodel.json")
        assert response.status_code == 200
        data = response.json()
        assert data["components"][0]["url"] == "http://localhost:8100/files/test.preql"


def test_serve_index_startup_scripts_empty_by_default():
    """/index.json omits startup scripts when trilogy.toml has no [setup] section."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()
        (tmppath / "model.preql").write_text("key id int;")

        app = create_test_app(tmppath)
        client = TestClient(app)

        data = client.get("/index.json").json()
        assert data["startup_scripts"] == []


def test_serve_index_startup_scripts_populated():
    """/index.json advertises setup scripts as posix paths relative to the served dir."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()
        setup_dir = tmppath / "setup"
        setup_dir.mkdir()
        setup_file = setup_dir / "init.sql"
        setup_file.write_text("CREATE TABLE base (id INT);")
        (tmppath / "model.preql").write_text("key id int;")

        # Exercise both absolute and relative inputs — relative paths are
        # resolved against the served directory, matching how RuntimeConfig
        # stores `startup_sql` / `startup_trilogy` after load_config_file.
        app = create_test_app(
            tmppath,
            startup_scripts=[Path("setup/init.sql"), setup_file.resolve()],
        )
        client = TestClient(app)

        data = client.get("/index.json").json()
        # Both inputs resolve to the same posix-relative path; the client
        # matches this string against editor `remotePath`.
        assert data["startup_scripts"] == ["setup/init.sql", "setup/init.sql"]


def test_serve_index_startup_scripts_unlisted_files_skipped():
    """An entry only means something if it also appears in /files, so a missing
    file or an extension the store doesn't serve is dropped."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()
        (tmppath / "notes.md").write_text("not a script")
        (tmppath / "real.sql").write_text("select 1;")

        app = create_test_app(
            tmppath,
            startup_scripts=[
                Path("missing.sql"),
                Path("notes.md"),
                Path("real.sql"),
            ],
        )
        client = TestClient(app)

        assert client.get("/index.json").json()["startup_scripts"] == ["real.sql"]


def test_serve_index_startup_scripts_outside_dir_skipped():
    """Startup paths that resolve outside the served directory are dropped."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()
        outside = Path(tmpdir) / "sibling.sql"
        outside.write_text("select 1;")

        app = create_test_app(tmppath, startup_scripts=[outside])
        client = TestClient(app)

        data = client.get("/index.json").json()
        assert data["startup_scripts"] == []


def test_serve_with_trilogy_toml_setup():
    """Test that setup scripts from trilogy.toml are marked with purpose='setup'."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "mymodel"
        tmppath.mkdir()

        # Create setup directory and script
        setup_dir = tmppath / "setup"
        setup_dir.mkdir()
        setup_file = setup_dir / "init.sql"
        setup_file.write_text("CREATE TABLE base (id INT);")

        # Create regular model file
        model_file = tmppath / "model.preql"
        model_file.write_text("key id int;")

        # Create trilogy.toml with setup script
        toml_content = """[engine]
dialect = "duck_db"

[setup]
sql = ['setup/init.sql']
"""
        toml_file = tmppath / "trilogy.toml"
        toml_file.write_text(toml_content)

        app = create_test_app(tmppath, "http://testserver", "duckdb")
        client = TestClient(app)

        response = client.get("/models/mymodel.json")
        assert response.status_code == 200
        data = response.json()

        # Should have 2 components
        assert len(data["components"]) == 2

        # Find setup and source components
        setup_components = [c for c in data["components"] if c["purpose"] == "setup"]
        source_components = [c for c in data["components"] if c["purpose"] == "source"]

        assert len(setup_components) == 1
        assert len(source_components) == 1

        # Verify setup component
        setup = setup_components[0]
        assert setup["name"] == "setup/init"
        assert setup["type"] == "sql"
        assert "setup/init.sql" in setup["url"]

        # Verify source component
        source = source_components[0]
        assert source["name"] == "model"
        assert source["type"] == "trilogy"


def test_serve_with_engine_parameter():
    """Test that the engine parameter is used in the model."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "duckdb_model"
        tmppath.mkdir()
        test_file = tmppath / "data.preql"
        test_file.write_text("key id int;")

        app = create_test_app(tmppath, "http://testserver", "duckdb")
        client = TestClient(app)

        response = client.get("/models/duckdb_model.json")
        assert response.status_code == 200
        data = response.json()

        assert data["engine"] == "duckdb"


def test_serve_with_readme_description():
    """Test that README.md is used for model description."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()

        # Create README.md
        readme_content = """# My Model

This is a comprehensive data model for customer analytics.

It includes various metrics and dimensions.
"""
        readme_file = tmppath / "README.md"
        readme_file.write_text(readme_content)

        # Create a model file with its own comment
        model_file = tmppath / "model.preql"
        model_file.write_text("# This comment should be ignored\nkey id int;")

        app = create_test_app(tmppath, "http://testserver")
        client = TestClient(app)

        response = client.get("/models/my_model.json")
        assert response.status_code == 200
        data = response.json()

        # Should use README.md title as description
        assert data["description"] == "My Model"


def test_serve_readme_with_content_before_header():
    """Test README.md with content before any headers."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()

        # Create README.md with content before header
        readme_content = """A simple model for tracking user events.

# Details

More information here.
"""
        readme_file = tmppath / "README.md"
        readme_file.write_text(readme_content)

        model_file = tmppath / "model.preql"
        model_file.write_text("key id int;")

        app = create_test_app(tmppath, "http://testserver")
        client = TestClient(app)

        response = client.get("/models/my_model.json")
        assert response.status_code == 200
        data = response.json()

        # Should use first non-empty line
        assert data["description"] == "A simple model for tracking user events."


def test_serve_fallback_to_file_comment_when_no_readme():
    """Test that file comments are used when README.md doesn't exist."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()

        model_file = tmppath / "zzz_model.preql"
        model_file.write_text("# Customer analytics model\nkey id int;")

        app = create_test_app(tmppath, "http://testserver")
        client = TestClient(app)

        response = client.get("/models/my_model.json")
        assert response.status_code == 200
        data = response.json()

        # Should use file comment since no README
        assert data["description"] == "Customer analytics model"


def test_serve_with_csv_files():
    """Test that CSV files are included as components with purpose='data'."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "mymodel"
        tmppath.mkdir()

        # Create a model file
        preql_file = tmppath / "model.preql"
        preql_file.write_text("key id int;")

        # Create a CSV file
        csv_file = tmppath / "data.csv"
        csv_file.write_text("id,name\n1,Alice\n2,Bob")

        app = create_test_app(tmppath, "testserver")
        client = TestClient(app)

        response = client.get("/models/mymodel.json")
        assert response.status_code == 200
        data = response.json()

        assert len(data["components"]) == 2

        # Find the CSV component
        csv_component = next(c for c in data["components"] if c["type"] == "csv")
        assert csv_component["name"] == "data"
        assert csv_component["alias"] == "data"
        assert csv_component["purpose"] == "data"
        assert csv_component["url"] == "http://testserver/files/data.csv"


def test_serve_get_csv_file():
    """Test getting a CSV file successfully."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        csv_file = tmppath / "customers.csv"
        content = "id,name,email\n1,Alice,alice@example.com\n2,Bob,bob@example.com"
        csv_file.write_text(content)

        app = create_test_app(tmppath)
        client = TestClient(app)

        response = client.get("/files/customers.csv")
        assert response.status_code == 200
        assert response.text == content
        assert response.headers["content-type"] == "text/plain; charset=utf-8"


def test_serve_model_with_multiple_file_types():
    """Test a model with preql, sql, and csv files."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "full_model"
        tmppath.mkdir()

        # Create different file types
        preql_file = tmppath / "model.preql"
        preql_file.write_text("key id int;")

        sql_file = tmppath / "setup.sql"
        sql_file.write_text("CREATE TABLE test (id INT);")

        csv_file = tmppath / "data.csv"
        csv_file.write_text("id,value\n1,100")

        app = create_test_app(tmppath, "http://testserver")
        client = TestClient(app)

        response = client.get("/models/full_model.json")
        assert response.status_code == 200
        data = response.json()

        assert len(data["components"]) == 3

        # Check all file types are present
        types = {c["type"] for c in data["components"]}
        assert types == {"trilogy", "sql", "csv"}

        # Check purposes
        purposes = {c["purpose"] for c in data["components"]}
        assert purposes == {"source", "data"}

        # Verify CSV component has correct purpose
        csv_component = next(c for c in data["components"] if c["type"] == "csv")
        assert csv_component["purpose"] == "data"


def test_serve_nested_csv_file():
    """Test CSV files in subdirectories."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "mymodel"
        tmppath.mkdir()

        # Create nested directory structure
        data_dir = tmppath / "data"
        data_dir.mkdir()
        csv_file = data_dir / "sales.csv"
        csv_file.write_text("date,amount\n2024-01-01,100")

        app = create_test_app(tmppath, "testserver")
        client = TestClient(app)

        response = client.get("/models/mymodel.json")
        assert response.status_code == 200
        data = response.json()

        # Find the nested CSV
        csv_component = next(c for c in data["components"] if c["type"] == "csv")
        assert csv_component["name"] == "data/sales"
        assert csv_component["url"] == "http://testserver/files/data/sales.csv"

        response = client.get("/files/data/sales.csv")
        assert response.status_code == 200
        assert "2024-01-01,100" in response.text


@pytest.fixture
def stop_servers(monkeypatch):
    """Ends a `serve --timeout` run once the test is done with it, instead of
    idling out the rest of the timeout. Startup skips the studio bundle fetch:
    a cold runner's download outlasts `_wait_for_server`."""
    import uvicorn

    monkeypatch.setattr(
        "trilogy.scripts.serve_helpers.resolve_studio_bundle", lambda *a, **k: None
    )
    servers: list[uvicorn.Server] = []
    original_init = uvicorn.Server.__init__

    def recording_init(self, *args, **kwargs):
        original_init(self, *args, **kwargs)
        servers.append(self)

    monkeypatch.setattr(uvicorn.Server, "__init__", recording_init)

    def stop():
        for server in servers:
            server.should_exit = True

    return stop


def _wait_for_server(base_url, get_cli_result, thread, max_wait=10.0):
    """Poll until the server answers. On failure, surface the CLI thread's
    output/exception instead of a bare "did not start" so CI is debuggable."""
    deadline = time.time() + max_wait
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            urllib.request.urlopen(f"{base_url}/", timeout=1)
            return
        except (urllib.error.URLError, ConnectionRefusedError) as e:
            last_err = e
            time.sleep(0.1)

    cli_result = get_cli_result()
    details = [
        f"Server at {base_url} did not start within {max_wait}s",
        f"last connection error: {last_err!r}",
        f"cli thread alive: {thread.is_alive()}",
    ]
    if cli_result is None:
        details.append("CLI produced no result yet (still starting or hung)")
    else:
        details.append(f"CLI exit_code={cli_result.exit_code}")
        if cli_result.output:
            details.append(f"CLI output:\n{cli_result.output}")
        if cli_result.exception:
            details.append(
                "CLI exception:\n"
                + "".join(
                    traceback.format_exception(
                        type(cli_result.exception),
                        cli_result.exception,
                        cli_result.exception.__traceback__,
                    )
                )
            )
    raise AssertionError("\n".join(details))


def test_serve_cli(stop_servers):

    path = Path(__file__).parent
    config_dir = path / "config_directory"

    # Find an available port
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("", 0))
        port = s.getsockname()[1]

    runner = CliRunner()
    cli_result = None

    def run_cli():
        nonlocal cli_result
        cli_result = runner.invoke(
            cli,
            [
                "serve",
                str(config_dir),
                "generic",
                "--port",
                str(port),
                "--host",
                "127.0.0.1",
                "--timeout",
                "12",
                "--no-browser",
                "--no-auth",
            ],
        )

    # Run CLI in background thread
    thread = threading.Thread(target=run_cli, daemon=True)
    thread.start()

    # Wait for server to start (server --timeout is set above max_wait so it
    # stays up for the whole poll window on slow CI runners)
    base_url = f"http://127.0.0.1:{port}"
    _wait_for_server(base_url, lambda: cli_result, thread)

    # Test root endpoint
    with urllib.request.urlopen(f"{base_url}/") as response:
        assert response.status == 200

    # Test index endpoint
    with urllib.request.urlopen(f"{base_url}/index.json") as response:
        assert response.status == 200
        data = json.loads(response.read().decode())
        assert "models" in data

    stop_servers()
    thread.join(timeout=20.0)
    assert cli_result is not None
    if cli_result.exception:
        raise cli_result.exception
    assert cli_result.exit_code == 0


def test_serve_cli_uses_trilogy_toml_connection(stop_servers):
    """Serving a directory whose trilogy.toml has [serve.connection] should
    surface that connection through /index.json."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "model.preql").write_text("select 1;")
        (tmppath / "trilogy.toml").write_text(
            "[engine]\n"
            'dialect = "duckdb"\n\n'
            "[serve.connection]\n"
            'type = "snowflake"\n\n'
            "[serve.connection.options]\n"
            'account = "acme"\n'
            'warehouse = "wh"\n'
        )

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("", 0))
            port = s.getsockname()[1]

        runner = CliRunner()
        cli_result = None

        def run_cli():
            nonlocal cli_result
            cli_result = runner.invoke(
                cli,
                [
                    "serve",
                    str(tmppath),
                    "--port",
                    str(port),
                    "--host",
                    "127.0.0.1",
                    "--timeout",
                    "12",
                    "--no-browser",
                    "--no-auth",
                ],
            )

        thread = threading.Thread(target=run_cli, daemon=True)
        thread.start()

        base_url = f"http://127.0.0.1:{port}"
        _wait_for_server(base_url, lambda: cli_result, thread)

        with urllib.request.urlopen(f"{base_url}/index.json") as response:
            data = json.loads(response.read().decode())

        assert data["connection"] == {
            "type": "snowflake",
            "options": {"account": "acme", "warehouse": "wh"},
        }

        stop_servers()
        thread.join(timeout=20.0)
        assert cli_result is not None
        if cli_result.exception:
            raise cli_result.exception


def test_serve_cli_advertises_bigquery_project_from_engine_config(stop_servers):
    """A plain `trilogy init`-shaped BigQuery config — no [serve.connection] —
    should hand the client the project it needs, not an optionless bigquery
    connection it cannot query with."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "model.preql").write_text("select 1;")
        (tmppath / "trilogy.toml").write_text(
            "[engine]\n"
            'dialect = "bigquery"\n\n'
            "[engine.config]\n"
            'project = "preqldata"\n'
            'staging_dataset = "scratch"\n'
        )

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("", 0))
            port = s.getsockname()[1]

        runner = CliRunner()
        cli_result = None

        def run_cli():
            nonlocal cli_result
            cli_result = runner.invoke(
                cli,
                [
                    "serve",
                    str(tmppath),
                    "--port",
                    str(port),
                    "--host",
                    "127.0.0.1",
                    "--timeout",
                    "12",
                    "--no-browser",
                    "--no-auth",
                ],
            )

        thread = threading.Thread(target=run_cli, daemon=True)
        thread.start()

        base_url = f"http://127.0.0.1:{port}"
        _wait_for_server(base_url, lambda: cli_result, thread)

        with urllib.request.urlopen(f"{base_url}/index.json") as response:
            data = json.loads(response.read().decode())

        # staging_dataset is a server-side execution detail and stays put.
        assert data["connection"] == {
            "type": "bigquery",
            "options": {"projectId": "preqldata"},
        }

        stop_servers()
        thread.join(timeout=20.0)
        assert cli_result is not None
        if cli_result.exception:
            raise cli_result.exception


def test_serve_cli_raises_on_invalid_trilogy_toml():
    """Invalid trilogy.toml surfaces the error instead of silently starting
    with defaults — misconfiguration should be loud, not swallowed."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "model.preql").write_text("select 1;")
        (tmppath / "trilogy.toml").write_text(
            "[serve.connection.options]\n" 'account = "acme"\n'
        )

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "serve",
                str(tmppath),
                "--port",
                "0",
                "--host",
                "127.0.0.1",
                "--timeout",
                "0.1",
                "--no-browser",
                "--no-auth",
            ],
        )
        assert result.exit_code != 0
        assert isinstance(result.exception, ValueError)


# ── helpers ────────────────────────────────────────────────────────────────────

_TOKEN = "test-secret-token-abc"

SIMPLE_PREQL = textwrap.dedent("""\
    key id int;

    root datasource raw (
        id
    )
    grain (id)
    query '''select 1 as id''';
""")


def _app_with_token(directory_path: Path, engine: str = "generic") -> TestClient:
    from fastapi import FastAPI

    app = FastAPI()
    create_app(app, engine, directory_path, "localhost", 80, token=_TOKEN)
    return TestClient(app, raise_server_exceptions=False)


def _app_no_token(
    directory_path: Path, engine: str = "generic", enable_state_cache: bool = True
) -> TestClient:
    from fastapi import FastAPI

    app = FastAPI()
    create_app(
        app,
        engine,
        directory_path,
        "localhost",
        80,
        enable_state_cache=enable_state_cache,
    )
    return TestClient(app, raise_server_exceptions=False)


# ── token auth ─────────────────────────────────────────────────────────────────


def test_token_auth_rejects_missing_token():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_with_token(Path(tmpdir))
        assert client.get("/").status_code == 401


def test_token_auth_rejects_wrong_token():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_with_token(Path(tmpdir))
        assert client.get("/", headers={"X-Trilogy-Token": "wrong"}).status_code == 401


def test_token_auth_accepts_correct_token():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_with_token(Path(tmpdir))
        assert client.get("/", headers={"X-Trilogy-Token": _TOKEN}).status_code == 200


# ── _validate_target helpers ──────────────────────────────────────────────────


def test_validate_target_path_traversal_returns_400():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        response = client.post("/run", json={"target": "../../etc/passwd"})
        assert response.status_code == 400


def test_validate_target_not_found_returns_404():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        response = client.post("/run", json={"target": "missing_file.preql"})
        assert response.status_code == 404


# ── _build_cmd ────────────────────────────────────────────────────────────────


def test_build_cmd_no_config_generic_engine():
    from trilogy.scripts.serve import _build_cmd

    cmd = _build_cmd("run", Path("/tmp/f.preql"), None, "generic")
    assert "run" in cmd
    assert str(Path("/tmp/f.preql")) in cmd
    # no engine appended for generic
    assert "generic" not in cmd


def test_build_cmd_no_config_specific_engine():
    from trilogy.scripts.serve import _build_cmd

    cmd = _build_cmd("run", Path("/tmp/f.preql"), None, "duck_db")
    assert "duck_db" in cmd


def test_build_cmd_with_config_path():
    from trilogy.scripts.serve import _build_cmd

    cmd = _build_cmd("run", Path("/tmp/f.preql"), Path("/tmp/trilogy.toml"), "generic")
    assert "--config" in cmd
    assert str(Path("/tmp/trilogy.toml")) in cmd
    # engine not appended when config is present
    assert "generic" not in cmd


# ── get_trilogy_cmd ───────────────────────────────────────────────────────────


def test_get_trilogy_cmd_returns_list():
    from trilogy.scripts.serve import get_trilogy_cmd

    cmd = get_trilogy_cmd()
    assert isinstance(cmd, list)
    assert len(cmd) >= 1


# ── /files list endpoint ──────────────────────────────────────────────────────


def test_files_list_endpoint():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "a.preql").write_text("select 1;")
        client = _app_no_token(tmppath)
        response = client.get("/files")
        assert response.status_code == 200
        data = response.json()
        assert "directories" in data


# ── /run and /refresh ─────────────────────────────────────────────────────────


def test_run_endpoint_returns_job_id():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "test.preql").write_text("select 1;")
        client = _app_no_token(tmppath)
        response = client.post("/run", json={"target": "test.preql"})
        assert response.status_code == 200
        data = response.json()
        assert "job_id" in data
        assert data["status"] in ("running", "success", "error")


def test_refresh_endpoint_returns_job_id():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "test.preql").write_text("select 1;")
        client = _app_no_token(tmppath)
        response = client.post("/refresh", json={"target": "test.preql"})
        assert response.status_code == 200
        data = response.json()
        assert "job_id" in data


# ── /jobs ─────────────────────────────────────────────────────────────────────


def test_jobs_get_after_run():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "test.preql").write_text("select 1;")
        client = _app_no_token(tmppath)

        run_resp = client.post("/run", json={"target": "test.preql"})
        job_id = run_resp.json()["job_id"]

        poll_resp = client.get(f"/jobs/{job_id}")
        assert poll_resp.status_code == 200
        assert poll_resp.json()["job_id"] == job_id


def test_jobs_get_unknown_returns_404():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        assert client.get("/jobs/no-such-job-id").status_code == 404


def test_jobs_cancel_unknown_returns_404():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        assert client.post("/jobs/no-such-job-id/cancel").status_code == 404


def test_jobs_cancel_existing_job():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "test.preql").write_text("select 1;")
        client = _app_no_token(tmppath)

        run_resp = client.post("/run", json={"target": "test.preql"})
        job_id = run_resp.json()["job_id"]

        cancel_resp = client.post(f"/jobs/{job_id}/cancel")
        assert cancel_resp.status_code == 200
        assert cancel_resp.json()["job_id"] == job_id


# ── /state endpoint ───────────────────────────────────────────────────────────


def test_state_serves_a_directory_as_one_project_snapshot():
    """A directory target is probed as a whole project — cross-script ownership
    resolved and assets deduplicated by physical address."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        subdir = tmppath / "subdir"
        subdir.mkdir()
        (subdir / "a.preql").write_text(SIMPLE_PREQL)
        (subdir / "b.preql").write_text(SIMPLE_PREQL)
        client = _app_no_token(tmppath, engine="duck_db")
        response = client.get("/state", params={"target": "subdir"})
        assert response.status_code == 200, response.text
        snapshot = StateSnapshot.model_validate(response.json())
        assert snapshot.target == "subdir"
        # Both scripts bind the same physical address: one asset, not two.
        assert len(snapshot.assets) == 1
        assert snapshot.summary.total == 1


def test_state_no_dialect_returns_400():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "test.preql").write_text(SIMPLE_PREQL)
        client = _app_no_token(tmppath, engine="generic")
        response = client.get("/state", params={"target": "test.preql"})
        assert response.status_code == 400


def test_state_returns_the_interchange_snapshot():
    """`/state` returns the same StateSnapshot the CLI writes to a file — serve
    has no state shape of its own."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "test.preql").write_text(SIMPLE_PREQL)
        client = _app_no_token(tmppath, engine="duck_db")
        response = client.get("/state", params={"target": "test.preql"})
        assert response.status_code == 200, response.text
        snapshot = StateSnapshot.model_validate(response.json())
        assert snapshot.target == "test.preql"
        assert snapshot.dialect == "duck_db"
        assert snapshot.assets
        for asset in snapshot.assets:
            for ds_state in asset.datasources:
                assert ds_state.columns  # column -> concept bindings ride along


def test_state_matches_what_the_cli_would_write(tmp_path):
    """The served payload and `trilogy state -o` are the same object, because
    they are the same computation."""
    (tmp_path / "test.preql").write_text(SIMPLE_PREQL)
    served = StateSnapshot.model_validate(
        _app_no_token(tmp_path, engine="duck_db")
        .get("/state", params={"target": "test.preql"})
        .json()
    )

    state_file = tmp_path / "state.json"
    result = CliRunner().invoke(
        cli, ["state", str(tmp_path / "test.preql"), "duckdb", "-o", str(state_file)]
    )
    assert result.exit_code == 0, result.output
    from_cli = StateSnapshot.model_validate(
        json.loads(state_file.read_text(encoding="utf-8"))
    )

    def shape(snapshot):
        return {
            asset.address: {ds.datasource_id: ds.status for ds in asset.datasources}
            for asset in snapshot.assets
        }

    assert shape(served) == shape(from_cli)
    assert served.summary.model_dump() == from_cli.summary.model_dump()


# ── project_name in index ─────────────────────────────────────────────────────


def test_index_uses_project_name_when_set():
    from fastapi import FastAPI

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        app = FastAPI()
        create_app(app, "generic", tmppath, "localhost", 80, project_name="My Project")
        client = TestClient(app, raise_server_exceptions=False)
        data = client.get("/index.json").json()
        assert data["name"] == "My Project"
        assert data["project_name"] == "My Project"


def test_index_falls_back_to_dir_name_without_project_name():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "my_model"
        tmppath.mkdir()
        app = create_test_app(tmppath)
        client = TestClient(app)
        data = client.get("/index.json").json()
        assert "my_model" in data["name"]
        assert data["project_name"] is None


def test_index_defaults_connection_to_serving_engine():
    """When no explicit `[serve.connection]` is configured, the index should
    still advertise a connection derived from the engine dialect the server is
    running, so the Studio client can run queries locally instead of landing
    in the browse-only fallback."""
    with tempfile.TemporaryDirectory() as tmpdir:
        app = create_test_app(Path(tmpdir), engine="duck_db")
        client = TestClient(app)
        data = client.get("/index.json").json()
        assert data["connection"] == {"type": "duckdb", "options": {}}


def test_index_omits_connection_for_generic_engine():
    """`generic` isn't a runtime the Studio client can construct, so we leave
    `connection` null rather than advertise something nonexistent."""
    with tempfile.TemporaryDirectory() as tmpdir:
        app = create_test_app(Path(tmpdir), engine="generic")
        client = TestClient(app)
        data = client.get("/index.json").json()
        assert data["connection"] is None


def test_index_emits_connection_when_configured():
    from fastapi import FastAPI

    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        app = FastAPI()
        create_app(
            app,
            "generic",
            tmppath,
            "localhost",
            80,
            connection_type="snowflake",
            connection_options={"account": "acme", "warehouse": "wh"},
        )
        client = TestClient(app, raise_server_exceptions=False)
        data = client.get("/index.json").json()
        assert data["connection"] == {
            "type": "snowflake",
            "options": {"account": "acme", "warehouse": "wh"},
        }


def test_index_omits_connection_for_engine_without_client_runtime():
    """postgres/presto/sql_server have no client-side constructor, so the store
    stays browse-only rather than advertising a runtime that fails on first
    query."""
    with tempfile.TemporaryDirectory() as tmpdir:
        app = create_test_app(Path(tmpdir), engine="postgres")
        client = TestClient(app)
        assert client.get("/index.json").json()["connection"] is None


def test_index_advertises_motherduck():
    """motherduck is a client runtime with no dialect behind it; the token is a
    secret so no options ride along."""
    from fastapi import FastAPI

    with tempfile.TemporaryDirectory() as tmpdir:
        app = FastAPI()
        create_app(
            app,
            "duck_db",
            Path(tmpdir),
            "localhost",
            80,
            connection_type="motherduck",
            connection_options={"token": "secret"},
        )
        client = TestClient(app, raise_server_exceptions=False)
        assert client.get("/index.json").json()["connection"] == {
            "type": "motherduck",
            "options": {},
        }


def test_index_connection_options_drop_secrets_and_unknowns():
    from fastapi import FastAPI

    with tempfile.TemporaryDirectory() as tmpdir:
        app = FastAPI()
        create_app(
            app,
            "generic",
            Path(tmpdir),
            "localhost",
            80,
            connection_type="snowflake",
            connection_options={
                "account": "acme",
                "username": "u",
                "privateKey": "-----BEGIN PRIVATE KEY-----",
                "nonsense": "x",
            },
        )
        client = TestClient(app, raise_server_exceptions=False)
        assert client.get("/index.json").json()["connection"] == {
            "type": "snowflake",
            "options": {"account": "acme", "username": "u"},
        }


# ── file CRUD endpoints ───────────────────────────────────────────────────────


def test_create_file_success():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        client = _app_no_token(tmppath)
        response = client.post(
            "/files", json={"path": "new.preql", "content": "key id int;"}
        )
        assert response.status_code == 201
        assert (tmppath / "new.preql").read_text() == "key id int;"


def test_create_file_nested_dirs():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        client = _app_no_token(tmppath)
        response = client.post(
            "/files", json={"path": "sub/dir/model.preql", "content": "select 1;"}
        )
        assert response.status_code == 201
        assert (tmppath / "sub" / "dir" / "model.preql").exists()


def test_create_file_conflict_returns_409():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "exists.preql").write_text("original")
        client = _app_no_token(tmppath)
        response = client.post(
            "/files", json={"path": "exists.preql", "content": "new"}
        )
        assert response.status_code == 409


def test_create_file_disallowed_extension_returns_400():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        response = client.post("/files", json={"path": "bad.sh", "content": "rm -rf /"})
        assert response.status_code == 400


def test_create_file_path_traversal_returns_400():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        response = client.post(
            "/files", json={"path": "../../evil.preql", "content": ""}
        )
        assert response.status_code == 400


def test_update_file_success():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "model.preql").write_text("original")
        client = _app_no_token(tmppath)
        response = client.put("/files/model.preql", json={"content": "updated"})
        assert response.status_code == 200
        assert (tmppath / "model.preql").read_text() == "updated"


def test_update_file_not_found_returns_404():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        response = client.put("/files/missing.preql", json={"content": "x"})
        assert response.status_code == 404


def test_update_file_disallowed_extension_returns_400():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        response = client.put("/files/bad.sh", json={"content": "x"})
        assert response.status_code == 400


def test_delete_file_success():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        target = tmppath / "to_delete.preql"
        target.write_text("key id int;")
        client = _app_no_token(tmppath)
        response = client.delete("/files/to_delete.preql")
        assert response.status_code == 204
        assert not target.exists()


def test_delete_file_not_found_returns_404():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        assert client.delete("/files/ghost.preql").status_code == 404


def test_delete_file_disallowed_extension_returns_400():
    with tempfile.TemporaryDirectory() as tmpdir:
        client = _app_no_token(Path(tmpdir))
        assert client.delete("/files/bad.sh").status_code == 400


def test_python_file_served_as_component():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir) / "mymodel"
        tmppath.mkdir()
        (tmppath / "model.preql").write_text("key id int;")
        (tmppath / "helper.py").write_text("def foo(): pass")
        client = TestClient(create_test_app(tmppath, "testserver"))
        data = client.get("/models/mymodel.json").json()
        py_component = next(c for c in data["components"] if c["type"] == "python")
        assert py_component["name"] == "helper"
        assert py_component["purpose"] == "source"
        assert py_component["url"] == "http://testserver/files/helper.py"


def test_python_file_get_content():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "script.py").write_text("print('hello')")
        client = _app_no_token(tmppath)
        response = client.get("/files/script.py")
        assert response.status_code == 200
        assert response.text == "print('hello')"


def test_create_and_update_python_file():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        client = _app_no_token(tmppath)
        assert (
            client.post(
                "/files", json={"path": "new.py", "content": "x = 1"}
            ).status_code
            == 201
        )
        assert (tmppath / "new.py").read_text() == "x = 1"
        assert client.put("/files/new.py", json={"content": "x = 2"}).status_code == 200
        assert (tmppath / "new.py").read_text() == "x = 2"


# ── --no-auth warning ─────────────────────────────────────────────────────────


def test_no_auth_with_non_localhost_prints_warning():
    with tempfile.TemporaryDirectory() as tmpdir:
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "serve",
                tmpdir,
                "--no-auth",
                "--host",
                "0.0.0.0",
                "--timeout",
                "0.1",
                "--no-browser",
            ],
            catch_exceptions=False,
        )
        assert "WARNING" in result.output


def test_no_auth_with_localhost_no_warning():
    with tempfile.TemporaryDirectory() as tmpdir:
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "serve",
                tmpdir,
                "--no-auth",
                "--host",
                "127.0.0.1",
                "--timeout",
                "0.1",
                "--no-browser",
            ],
            catch_exceptions=False,
        )
        assert "WARNING" not in result.output


# ── /state caching ─────────────────────────────────────────────────────────────


def test_state_second_call_is_served_from_cache(tmp_path):
    (tmp_path / "test.preql").write_text(SIMPLE_PREQL)
    client = _app_no_token(tmp_path, engine="duck_db")

    first = client.get("/state", params={"target": "test.preql"})
    assert first.headers["X-Trilogy-Cached"] == "false"

    second = client.get("/state", params={"target": "test.preql"})
    assert second.headers["X-Trilogy-Cached"] == "true"
    # Same observation, not merely a same-shaped one.
    assert (
        second.headers["X-Trilogy-Computed-At"]
        == first.headers["X-Trilogy-Computed-At"]
    )
    assert second.json() == first.json()


def test_state_cache_persists_across_app_instances(tmp_path):
    """The cache is on disk, so a restarted server reuses it."""
    (tmp_path / "test.preql").write_text(SIMPLE_PREQL)
    first = _app_no_token(tmp_path, engine="duck_db").get(
        "/state", params={"target": "test.preql"}
    )

    revived = _app_no_token(tmp_path, engine="duck_db").get(
        "/state", params={"target": "test.preql"}
    )
    assert revived.headers["X-Trilogy-Cached"] == "true"
    assert (
        revived.headers["X-Trilogy-Computed-At"]
        == first.headers["X-Trilogy-Computed-At"]
    )


def test_state_refresh_param_forces_a_reprobe(tmp_path):
    (tmp_path / "test.preql").write_text(SIMPLE_PREQL)
    client = _app_no_token(tmp_path, engine="duck_db")
    client.get("/state", params={"target": "test.preql"})

    forced = client.get("/state", params={"target": "test.preql", "refresh": "true"})
    assert forced.headers["X-Trilogy-Cached"] == "false"
    # And the fresh result replaces the entry rather than being discarded.
    assert (
        client.get("/state", params={"target": "test.preql"}).headers[
            "X-Trilogy-Computed-At"
        ]
        == forced.headers["X-Trilogy-Computed-At"]
    )


def test_state_cache_is_busted_by_a_model_edit(tmp_path):
    """An edit changes what the target *means*, so the snapshot is discarded."""
    model = tmp_path / "test.preql"
    model.write_text(SIMPLE_PREQL)
    client = _app_no_token(tmp_path, engine="duck_db")
    client.get("/state", params={"target": "test.preql"})
    assert (
        client.get("/state", params={"target": "test.preql"}).headers[
            "X-Trilogy-Cached"
        ]
        == "true"
    )

    model.write_text(SIMPLE_PREQL + "\nproperty id.extra int;\n")
    assert (
        client.get("/state", params={"target": "test.preql"}).headers[
            "X-Trilogy-Cached"
        ]
        == "false"
    )


def test_state_cache_can_be_disabled(tmp_path):
    (tmp_path / "test.preql").write_text(SIMPLE_PREQL)
    client = _app_no_token(tmp_path, engine="duck_db", enable_state_cache=False)

    client.get("/state", params={"target": "test.preql"})
    assert (
        client.get("/state", params={"target": "test.preql"}).headers[
            "X-Trilogy-Cached"
        ]
        == "false"
    )
    assert not (tmp_path / ".trilogy").exists()


def test_state_cache_headers_are_exposed_to_browsers(tmp_path):
    """A browser hides non-safelisted headers from JS unless CORS names them."""
    (tmp_path / "test.preql").write_text(SIMPLE_PREQL)
    client = _app_no_token(tmp_path, engine="duck_db")
    response = client.get(
        "/state", params={"target": "test.preql"}, headers={"Origin": "http://ui.local"}
    )
    exposed = response.headers["access-control-expose-headers"]
    assert "X-Trilogy-Cached" in exposed
    assert "X-Trilogy-Computed-At" in exposed


# ── hosted studio bundle ──────────────────────────────────────────────────────


def _bundle_dir(root: Path, base_path: str = "/trilogy-studio-core/") -> StudioBundle:
    directory = root / "bundle"
    (directory / "assets").mkdir(parents=True)
    (directory / "index.html").write_text("<html>studio</html>")
    (directory / "assets" / "app.js").write_text("//app")
    return StudioBundle(directory=directory, base_path=base_path, version="1.2.3")


def test_studio_bundle_is_served_at_its_base_path():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "model.preql").write_text("key id int;")
        app = FastAPI()
        create_app(
            app, "duck_db", tmppath, "localhost", 80, studio_bundle=_bundle_dir(tmppath)
        )
        client = TestClient(app)

        index = client.get("/trilogy-studio-core/")
        assert index.status_code == 200
        assert "studio" in index.text
        assert client.get("/trilogy-studio-core/assets/app.js").status_code == 200


def test_studio_bundle_assets_do_not_require_the_token():
    """A <script src> can't send X-Trilogy-Token; the token guards the store."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        (tmppath / "model.preql").write_text("key id int;")
        app = FastAPI()
        create_app(
            app,
            "duck_db",
            tmppath,
            "localhost",
            80,
            token="secret",
            studio_bundle=_bundle_dir(tmppath),
        )
        client = TestClient(app)

        assert client.get("/trilogy-studio-core/").status_code == 200
        assert client.get("/files").status_code == 401


def test_studio_bundle_honors_a_non_default_base_path():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        app = FastAPI()
        create_app(
            app,
            "duck_db",
            tmppath,
            "localhost",
            80,
            studio_bundle=_bundle_dir(tmppath, base_path="/elsewhere/"),
        )
        client = TestClient(app)

        assert client.get("/elsewhere/").status_code == 200
        assert client.get("/trilogy-studio-core/").status_code == 404


def test_local_studio_link_omits_import_and_connection():
    link = build_local_studio_link(
        "http://localhost:8100",
        "/trilogy-studio-core/",
        "analytics/common",
        "user analytics",
        "user_analytics",
        "tok",
    )
    assert link.startswith("http://localhost:8100/trilogy-studio-core/#")
    assert "store=http%3A//localhost%3A8100" in link
    assert "storeId=user_analytics" in link
    assert "remote=true" in link
    assert "assetName=analytics/common" in link
    assert link.endswith("&token=tok")
    assert "import=" not in link
    assert "connection=" not in link


def test_local_studio_link_without_token():
    link = build_local_studio_link(
        "http://localhost:8100", "/trilogy-studio-core/", "a", "m", "m", None
    )
    assert "token" not in link


def test_hosted_studio_link_shape_is_unchanged():
    link = build_hosted_studio_link(
        "https://trilogydata.dev/trilogy-studio-core/",
        "http://localhost:8100/models/m.json",
        "hello_world",
        "bigquery",
        "bigquery",
        "http://localhost:8100",
        "tok",
    )
    assert link.startswith("https://trilogydata.dev/trilogy-studio-core/#import=")
    assert "connection=bigquery" in link
    assert link.endswith("&token=tok")


def _serve_without_running(monkeypatch, tmp_path: Path, extra_args: list[str]):
    """Invoke `trilogy serve` far enough to print its studio link, then stop.

    uvicorn is stubbed out rather than given a --timeout so the test never
    binds a port or waits on a real server; everything under test happens
    before the server starts.
    """
    import uvicorn

    (tmp_path / "test.preql").write_text(SIMPLE_PREQL)
    monkeypatch.setattr(uvicorn, "run", lambda *args, **kwargs: None)
    return CliRunner().invoke(
        cli,
        ["serve", str(tmp_path), "--no-browser", "--no-auth"] + extra_args,
    )


def test_studio_url_links_back_to_that_studio(monkeypatch, tmp_path):
    """--studio-url points the printed link at an already-running studio."""
    result = _serve_without_running(
        monkeypatch, tmp_path, ["--studio-url", "http://localhost:5173/"]
    )

    assert result.exit_code == 0, result.output
    assert "http://localhost:5173/#import=" in result.output
    # A named studio replaces the bundled one rather than being served next to it.
    assert "Fetching Trilogy Studio" not in result.output
    # ...and a studio on this machine is not subject to the Local Network Access
    # block, so it must not carry that warning.
    assert "your browser may block it" not in result.output


def test_studio_url_keeps_the_local_network_caveat_for_a_public_studio(
    monkeypatch, tmp_path
):
    result = _serve_without_running(
        monkeypatch,
        tmp_path,
        ["--studio-url", "https://trilogydata.dev/trilogy-studio-core/"],
    )

    assert result.exit_code == 0, result.output
    assert "https://trilogydata.dev/trilogy-studio-core/#import=" in result.output
    assert "your browser may block it" in result.output


def test_studio_url_overrides_the_config_file(monkeypatch, tmp_path):
    (tmp_path / "trilogy.toml").write_text(
        '[serve]\nstudio_url = "https://from-config.example/studio/"\n'
    )
    result = _serve_without_running(
        monkeypatch, tmp_path, ["--studio-url", "http://localhost:5173/"]
    )

    assert result.exit_code == 0, result.output
    assert "http://localhost:5173/#import=" in result.output
    assert "from-config.example" not in result.output


def test_studio_url_and_studio_bundle_are_mutually_exclusive(monkeypatch, tmp_path):
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    result = _serve_without_running(
        monkeypatch,
        tmp_path,
        ["--studio-url", "http://localhost:5173/", "--studio-bundle", str(bundle)],
    )

    assert result.exit_code == 1
    assert "mutually exclusive" in result.output


@pytest.mark.parametrize(
    "url,expected",
    [
        ("http://localhost:5173/", True),
        ("http://127.0.0.1:8100/studio/", True),
        ("http://[::1]:5173/", True),
        ("https://trilogydata.dev/trilogy-studio-core/", False),
        ("https://localhost.evil.example/", False),
    ],
)
def test_is_loopback_studio(url, expected):
    assert is_loopback_studio(url) is expected


def test_store_id_is_unique_per_served_directory():
    with tempfile.TemporaryDirectory() as tmpdir:
        first = Path(tmpdir) / "a" / "analytics"
        second = Path(tmpdir) / "b" / "analytics"
        first.mkdir(parents=True)
        second.mkdir(parents=True)

        left = build_store_id(first, None)
        right = build_store_id(second, None)
        assert left != right
        assert left.startswith("analytics-")
        assert right.startswith("analytics-")


def test_store_id_is_stable_across_spellings_of_the_same_directory():
    with tempfile.TemporaryDirectory() as tmpdir:
        served = Path(tmpdir) / "project"
        served.mkdir()
        assert build_store_id(served, None) == build_store_id(
            Path(tmpdir) / "project" / ".", None
        )


def test_store_id_sanitizes_the_project_name():
    with tempfile.TemporaryDirectory() as tmpdir:
        served = Path(tmpdir)
        store_id = build_store_id(served, "Example BigQuery Model!")
        label, _, digest = store_id.rpartition("-")
        assert label == "example-bigquery-model"
        assert len(digest) == 8
        assert store_id == store_id.lower()
        assert " " not in store_id


def test_store_id_survives_a_nameless_label():
    with tempfile.TemporaryDirectory() as tmpdir:
        store_id = build_store_id(Path(tmpdir), "***")
        assert len(store_id) == 8
        assert store_id.isalnum()


def test_mcp_requires_a_dialect(monkeypatch, tmp_path):
    pytest.importorskip("mcp")
    result = _serve_without_running(
        monkeypatch, tmp_path, ["--mcp", "--no-local-studio"]
    )
    assert result.exit_code == 1
    assert "--mcp runs queries, so it needs a dialect" in result.output


def test_mcp_announces_its_endpoint(monkeypatch, tmp_path):
    pytest.importorskip("mcp")
    result = _serve_without_running(
        monkeypatch, tmp_path, ["duck_db", "--mcp", "--no-local-studio"]
    )
    assert result.exit_code == 0, result.output
    assert "MCP endpoint (streamable HTTP): http://localhost:8100/mcp" in result.output


def test_config_override_supplies_the_dialect(monkeypatch, tmp_path):
    pytest.importorskip("mcp")
    config = tmp_path.parent / f"{tmp_path.name}-alt.toml"
    config.write_text('[engine]\ndialect = "duck_db"\n')
    result = _serve_without_running(
        monkeypatch,
        tmp_path,
        ["--mcp", "--no-local-studio", "--config", str(config)],
    )
    assert result.exit_code == 0, result.output
    assert "Engine: duck_db" in result.output
