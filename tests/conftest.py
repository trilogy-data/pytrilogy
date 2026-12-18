import copy
import os
from pathlib import Path

import pytest
from pytest import fixture

from trilogy.constants import CONFIG, logger
from trilogy.core.enums import (
    ComparisonOperator,
    FunctionType,
    Purpose,
    WindowType,
)
from trilogy.core.env_processor import generate_graph
from trilogy.core.functions.factory import FunctionFactory
from trilogy.core.models.author.concept import Concept, Grain
from trilogy.core.models.author.conditions import Comparison, WhereClause
from trilogy.core.models.author.functions import (
    FilterItem,
    Function,
    NumberingWindowItem,
    OrderItem,
)
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource.columns import ColumnAssignment
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.environment import Environment
from trilogy.scripts import display_core

# On Windows OpenBLAS commits a buffer per thread at numpy import (~520MB on a
# 16-core box vs ~40MB single-threaded) and no test does heavy linear algebra.
# numpy is first imported lazily during collection, after this runs.
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")

# A full gc per executor close walks the whole heap, so its cost grows with the
# session: a CLI test file that takes 3s alone took 21s after a few thousand
# tests. The interpreter's own collections reclaim the same cycles here.
CONFIG.collect_on_close = False

# Every planned query doubles as a check of the optimizer's fixpoint contract.
CONFIG.optimizations.enforce_fixpoint_contract = True

#: Ambient terminal state the rich consoles read. `COLUMNS`/`LINES` size them,
#: `FORCE_COLOR`/`CLICOLOR_FORCE` make them emit ANSI, and
#: `TRILOGY_OUTPUT_FORMAT` swaps rendering for JSON events.
_AMBIENT_CONSOLE_ENV = (
    "FORCE_COLOR",
    "CLICOLOR_FORCE",
    "COLUMNS",
    "LINES",
    "TRILOGY_OUTPUT_FORMAT",
)

#: Whether rich was importable, read once before any test can toggle it.
_RICH_AVAILABLE = display_core.RICH_AVAILABLE


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item, call):
    """Drop captured stdout/stderr/log from the report of a passing phase.

    pytest keeps every TestReport for the whole session (the terminal
    reporter's stats), and each one carries the text its phase printed or
    logged. For a failure that text is the diagnosis; for a pass it is never
    read, but with the planner logging at INFO under a DebuggingHook it is
    hundreds of KB per test, held until the run ends. Kept when the run asks
    to see passed output (`-rP` / `-rA`)."""
    report = yield
    if report.passed and not _SHOW_PASSED_OUTPUT.intersection(
        item.config.getoption("reportchars", "")
    ):
        report.sections = []
    return report


_SHOW_PASSED_OUTPUT = frozenset("PAa")


#: Set by CI where no Google Cloud credentials are available (a fork's pull
#: request).
_SKIP_GCP_CREDENTIAL_TESTS = bool(os.environ.get("TRILOGY_SKIP_GCP_CREDENTIAL_TESTS"))
#: CI must have the credentials it was given: a run that lost them fails there
#: instead of skipping. Elsewhere missing credentials skip.
_DETECT_GCP_CREDENTIALS = not os.environ.get("CI")


def _has_application_default_credentials() -> bool:
    try:
        import google.auth

        google.auth.default()
    except Exception:
        return False
    return True


def _has_gcs_hmac_credentials() -> bool:
    return bool(load_secret("GOOGLE_HMAC_KEY") and load_secret("GOOGLE_HMAC_SECRET"))


def _missing_gcp_credentials(items) -> dict[bool, bool]:
    """Per kind (hmac or not) of gcp_credentials test, whether its credentials are missing."""
    kinds = {
        bool(marker.kwargs.get("hmac"))
        for item in items
        for marker in item.iter_markers("gcp_credentials")
    }
    if _SKIP_GCP_CREDENTIAL_TESTS:
        return {kind: True for kind in kinds}
    if not _DETECT_GCP_CREDENTIALS:
        return {}
    checks = {
        True: _has_gcs_hmac_credentials,
        False: _has_application_default_credentials,
    }
    return {kind: not checks[kind]() for kind in kinds}


def pytest_collection_modifyitems(config, items):
    missing = _missing_gcp_credentials(items)
    if not any(missing.values()):
        return
    reasons = {
        True: "no GCS HMAC credentials (GOOGLE_HMAC_KEY/GOOGLE_HMAC_SECRET)",
        False: "no Google Cloud application default credentials",
    }
    for item in items:
        marker = item.get_closest_marker("gcp_credentials")
        if marker is None:
            continue
        kind = bool(marker.kwargs.get("hmac"))
        if missing.get(kind):
            item.add_marker(pytest.mark.skip(reason=reasons[kind]))


@fixture(autouse=True)
def _pin_console_to_ci_defaults(monkeypatch):
    """Contain ambient terminal state leaking into CLI output assertions.

    `display_core` builds its rich consoles at import -- which for
    `tests/cli/conftest.py` is collection time -- from whatever the developer's
    shell advertises. `FORCE_COLOR` then wraps every rendered string in ANSI
    codes and a narrow `COLUMNS` re-wraps tables, so assertions matching plain
    substrings miss: 28 failures in tests/cli and 19 in tests/scripts on a
    terminal, none of them in CI, which sets neither. Colour is re-read per
    render, but width is captured in the constructor, so clearing the
    environment is not enough -- the consoles have to be rebuilt behind it.

    `set_rich_mode` is restored here for the same reason: a test that leaves it
    off drops every later test to unstyled `click.echo`, which wraps nothing, so
    the wrapping bugs above stop reproducing and the suite reads green over
    them."""
    for var in _AMBIENT_CONSOLE_ENV:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(display_core, "OUTPUT_FORMAT", "rich")
    monkeypatch.setattr(display_core, "RICH_AVAILABLE", _RICH_AVAILABLE)
    if _RICH_AVAILABLE:
        monkeypatch.setattr(display_core, "console", display_core._make_console())
        monkeypatch.setattr(
            display_core, "error_console", display_core._make_error_console()
        )


@fixture(autouse=True)
def _restore_logger_state():
    """Contain cross-test logger leakage. `DebuggingHook.__init__` sets the shared
    trilogy logger to DEBUG and attaches a StreamHandler, and never undoes either
    -- so one test constructing a hook left every later test in the session
    rendering at DEBUG onto stderr. That is invisible until something fails, at
    which point pytest attaches the whole session's records to the report: the
    run this was written for emitted ~440k log lines for a single failure, the
    same content twice (the leaked StreamHandler, plus pytest's own capture).
    Snapshot level and handlers before each test and restore after, so a hook
    stays scoped to the test that asked for it."""
    prior_level = logger.level
    prior_handlers = list(logger.handlers)
    try:
        yield
    finally:
        logger.setLevel(prior_level)
        logger.handlers[:] = prior_handlers


@fixture(autouse=True)
def _restore_global_config():
    """Contain cross-test CONFIG leakage. CONFIG is a process-global singleton and
    many tests toggle its planner knobs (`optimizations.*`) -- a single test that
    restored to a hardcoded value instead of the prior one silently reconfigured
    EVERY later test, masking real failures under a green sweep. Snapshot the
    mutable knobs before each test and restore after."""
    prior_opts = copy.copy(CONFIG.optimizations)
    try:
        yield
    finally:
        CONFIG.optimizations = prior_opts


def load_secret(key: str) -> str | None:
    """A secret from the environment, else .env.secrets in the working directory."""
    if os.getenv(key):
        return os.getenv(key)
    secrets_path = Path.cwd() / ".env.secrets"

    if secrets_path.exists():
        with open(secrets_path, "r") as f:
            for line in f:
                line = line.strip()
                if line.startswith(f"{key}="):
                    rval = line.split("=", 1)[1].strip().strip('"').strip("'")
                    os.environ[key] = rval
                    return rval

    # Fallback to environment variable
    return os.getenv(key)


@fixture(scope="session")
def test_environment():
    env = Environment()
    ff = FunctionFactory(env)
    order_id = Concept(name="order_id", datatype=DataType.INTEGER, purpose=Purpose.KEY)

    order_timestamp = Concept(
        name="order_timestamp",
        datatype=DataType.TIMESTAMP,
        purpose=Purpose.PROPERTY,
        keys={"local.order_id"},
    )

    order_count = Concept(
        name="order_count",
        datatype=DataType.INTEGER,
        purpose=Purpose.METRIC,
        lineage=ff.create_function([order_id], FunctionType.COUNT),
    )

    distinct_order_count = Concept(
        name="distinct_order_count",
        datatype=DataType.INTEGER,
        purpose=Purpose.METRIC,
        lineage=ff.create_function([order_id], FunctionType.COUNT_DISTINCT),
    )

    max_order_id = Concept(
        name="max_order_id",
        datatype=DataType.INTEGER,
        purpose=Purpose.METRIC,
        lineage=ff.create_function([order_id], FunctionType.MAX),
    )

    min_order_id = Concept(
        name="min_order_id",
        datatype=DataType.INTEGER,
        purpose=Purpose.METRIC,
        lineage=ff.create_function([order_id], FunctionType.MIN),
    )

    revenue = Concept(
        name="revenue",
        datatype=DataType.FLOAT,
        purpose=Purpose.PROPERTY,
        keys={order_id.address},
        grain=Grain(components=[order_id]),
    )

    total_revenue = Concept(
        name="total_revenue",
        datatype=DataType.FLOAT,
        purpose=Purpose.METRIC,
        lineage=Function(
            arguments=[revenue],
            output_datatype=DataType.FLOAT,
            output_purpose=Purpose.METRIC,
            operator=FunctionType.SUM,
        ),
    )
    product_id = Concept(
        name="product_id", datatype=DataType.INTEGER, purpose=Purpose.KEY
    )

    assert product_id.grain.components == {"local.product_id"}

    category_id = Concept(
        name="category_id", datatype=DataType.INTEGER, purpose=Purpose.KEY
    )
    category_name = Concept(
        name="category_name",
        datatype=DataType.STRING,
        purpose=Purpose.PROPERTY,
        grain=category_id,
        keys={category_id.address},
    )

    category_name_length = Concept(
        name="category_name_length",
        datatype=DataType.INTEGER,
        purpose=Purpose.PROPERTY,
        grain=category_id,
        lineage=Function(
            arguments=[category_name],
            output_datatype=DataType.INTEGER,
            output_purpose=Purpose.PROPERTY,
            operator=FunctionType.LENGTH,
        ),
        keys={category_id.address},
    )

    category_name_length_sum = Concept(
        name="category_name_length_sum",
        datatype=DataType.INTEGER,
        purpose=Purpose.METRIC,
        grain=category_id,
        lineage=Function(
            arguments=[category_name_length],
            output_datatype=DataType.INTEGER,
            output_purpose=Purpose.METRIC,
            operator=FunctionType.SUM,
        ),
    )

    product_revenue_rank = Concept(
        name="product_revenue_rank",
        datatype=DataType.INTEGER,
        purpose=Purpose.PROPERTY,
        lineage=NumberingWindowItem(
            type=WindowType.RANK,
            arguments=[product_id],
            order_by=[
                OrderItem(expr=total_revenue.with_grain(product_id), order="desc")
            ],
        ),
        grain=product_id,
        keys={product_id.address},
    )
    product_revenue_rank_by_category = Concept(
        name="product_revenue_rank_by_category",
        datatype=DataType.INTEGER,
        purpose=Purpose.PROPERTY,
        lineage=NumberingWindowItem(
            type=WindowType.RANK,
            arguments=[product_id],
            over=[category_id],
            order_by=[OrderItem(expr=total_revenue, order="desc")],
        ),
    )

    products_with_revenue_over_50 = Concept(
        name="products_with_revenue_over_50",
        datatype=DataType.INTEGER,
        purpose=Purpose.KEY,
        lineage=FilterItem(
            content=product_id,
            where=WhereClause(
                conditional=Comparison(
                    left=total_revenue.with_grain(product_id),
                    operator=ComparisonOperator.GT,
                    right=50,
                )
            ),
        ),
    )
    test_revenue = Datasource(
        name="revenue",
        columns=[
            ColumnAssignment(alias="revenue", concept=revenue),
            ColumnAssignment(alias="order_id", concept=order_id),
            ColumnAssignment(
                alias="product_id",
                concept=product_id,
            ),
            ColumnAssignment(alias="order_timestamp", concept=order_timestamp),
        ],
        address="tblRevenue",
        grain=Grain(components=[order_id]),
    )

    test_product = Datasource(
        name="products",
        columns=[
            ColumnAssignment(alias="product_id", concept=product_id),
            ColumnAssignment(alias="category_id", concept=category_id),
        ],
        address="tblProducts",
        grain=Grain(components=[product_id]),
    )

    test_category = Datasource(
        name="category",
        columns=[
            ColumnAssignment(alias="category_id", concept=category_id),
            ColumnAssignment(alias="category_name", concept=category_name),
        ],
        address="tblCategory",
        grain=Grain(components=[category_id]),
    )

    for item in [
        category_id,
        category_name,
        category_name_length,
        total_revenue,
        revenue,
        product_id,
        order_id,
        order_count,
        order_timestamp,
        distinct_order_count,
        min_order_id,
        max_order_id,
        product_revenue_rank,
        product_revenue_rank_by_category,
        products_with_revenue_over_50,
        category_name_length_sum,
    ]:
        env.add_concept(item)

    for item in [test_product, test_category, test_revenue]:
        env.add_datasource(item)
    yield env


@fixture(scope="session")
def test_environment_graph(test_environment: Environment):
    yield generate_graph(test_environment.materialize_for_select())
