"""The python and rust implementations must be indistinguishable to a consumer.

The libraries are conveniences; the command line is the contract. These run the
same flags against `tests/io/conformance/landmarks.py` and the `landmarks`
example in `crates/trilogy-io` and require identical answers.

Skipped when cargo is unavailable; the rust binary is built once per session, or
taken as already built when TRILOGY_IO_PREBUILT says CI built it in its own step.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pytest

from trilogy.io.contract import (
    CONTRACT_VERSION,
    Filter,
    Sort,
    SourceRequest,
    encode_b64,
    encode_request,
)

ROOT = Path(__file__).parents[2]
CRATE = ROOT / "crates" / "trilogy-io"
PY_SOURCE = Path(__file__).parent / "conformance" / "landmarks.py"
PY_CATALOG = Path(__file__).parent / "conformance" / "catalog.py"

CASES = [
    [],
    ["--limit", "5"],
    ["--columns", "id,state"],
    ["--filter", "state = CA"],
    ["--filter", 'state in ["CA","NY"]'],
    ["--filter", "id >= 90"],
    ["--filter", "id < 1.5"],
    ["--filter", "id > 97.5"],
    ["--filter", "id in [1.5, 2]"],
    ["--filter", "name like landmark-1%"],
    ["--limit", "4", "--filter", "state = CA"],
    ["--limit", "3", "--filter", "state = CA", "--columns", "id,state"],
    ["--filter", 'state not in ["CA"]', "--limit", "6"],
    ["--order-by", "id:desc", "--limit", "5"],
    ["--order-by", "state:asc,id:desc", "--limit", "8"],
    ["--order-by", "name:asc", "--limit", "7"],
    ["--filter", "state = CA", "--order-by", "id:desc", "--limit", "4"],
]


def _binary_path(example: str = "landmarks") -> Path:
    suffix = ".exe" if sys.platform == "win32" else ""
    return CRATE / "target" / "release" / "examples" / f"{example}{suffix}"


@pytest.fixture(scope="session")
def rust_binary() -> str:
    """The example binary, built here only when CI has not already built it.

    A cold build is the whole of arrow + parquet in release mode. Doing that
    from a fixture put ~300s inside this one file and attributed none of it, so
    CI builds it in its own step and sets TRILOGY_IO_PREBUILT; then a missing
    binary is a broken workflow and must fail rather than quietly skip.
    """
    binary = _binary_path()
    if os.environ.get("TRILOGY_IO_PREBUILT"):
        assert binary.exists(), f"TRILOGY_IO_PREBUILT is set but {binary} is missing"
        return str(binary)
    if shutil.which("cargo") is None:
        pytest.skip("cargo not available")
    build = subprocess.run(
        [
            "cargo",
            "build",
            "--release",
            "--example",
            "landmarks",
            "--example",
            "catalog",
        ],
        cwd=CRATE,
        capture_output=True,
        check=False,
    )
    if build.returncode != 0:
        pytest.skip(
            f"cargo build failed: {build.stderr.decode(errors='replace')[-2000:]}"
        )
    return str(binary)


@pytest.fixture(scope="session")
def rust_catalog(rust_binary: str) -> str:
    """The multi-source example, built alongside ``landmarks``."""
    binary = _binary_path("catalog")
    assert binary.exists(), f"{binary} was not built with landmarks"
    return str(binary)


def run_python(
    args: list[str], source: Path = PY_SOURCE
) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(source), *args],
        capture_output=True,
        check=False,
        cwd=ROOT,
    )


def run_rust(binary: str, args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run([binary, *args], capture_output=True, check=False)


def rows(stdout: bytes) -> list[dict]:
    with pa.ipc.open_stream(stdout) as reader:
        return reader.read_all().to_pylist()


@pytest.mark.parametrize("args", CASES, ids=lambda a: " ".join(a) or "no-flags")
def test_both_implementations_return_the_same_rows(rust_binary: str, args: list[str]):
    py = run_python(args)
    rs = run_rust(rust_binary, args)
    assert py.returncode == 0, py.stderr.decode(errors="replace")
    assert rs.returncode == 0, rs.stderr.decode(errors="replace")
    assert rows(py.stdout) == rows(rs.stdout)


def test_both_report_the_same_schema(rust_binary: str):
    with pa.ipc.open_stream(run_python([]).stdout) as reader:
        py_schema = reader.schema
    with pa.ipc.open_stream(run_rust(rust_binary, []).stdout) as reader:
        rs_schema = reader.schema
    assert py_schema.names == rs_schema.names
    assert py_schema.types == rs_schema.types


def test_both_stamp_the_same_metadata(rust_binary: str):
    def metadata(stdout: bytes) -> dict:
        with pa.ipc.open_stream(stdout) as reader:
            return {
                k.decode(): v.decode()
                for k, v in (reader.schema.metadata or {}).items()
            }

    assert metadata(run_python([]).stdout) == metadata(run_rust(rust_binary, []).stdout)


def test_both_withdraw_limit_pushdown_when_filters_are_local(rust_binary: str):
    """Both claim `limit` only; a local filter must move it to the fallback."""
    args = ["--limit", "4", "--filter", "state = CA"]
    for stdout in (run_python(args).stdout, run_rust(rust_binary, args).stdout):
        result = rows(stdout)
        assert len(result) == 4
        assert {row["state"] for row in result} == {"CA"}


def test_both_describe_identically(rust_binary: str):
    py = json.loads(run_python(["--describe"]).stdout)
    rs = json.loads(run_rust(rust_binary, ["--describe"]).stdout)
    assert py["contract"] == rs["contract"]
    assert py["schema"] == rs["schema"]
    assert py["pushdown"] == rs["pushdown"]
    # The datasource stub differs only in the path each was invoked by.
    assert py["datasource"].split("file `")[0] == rs["datasource"].split("file `")[0]


def test_describe_ignores_narrowing_flags(rust_binary: str):
    """Describe reports what the source produces, not what a request returns."""
    args = ["--describe", "--columns", "id", "--limit", "1"]
    py = json.loads(run_python(args).stdout)
    rs = json.loads(run_rust(rust_binary, args).stdout)
    assert [f["name"] for f in py["schema"]] == ["id", "name", "state"]
    assert py["schema"] == rs["schema"]


def test_both_fail_the_same_way(rust_binary: str):
    args = ["--filter", "nonexistent = 1"]
    py = run_python(args)
    rs = run_rust(rust_binary, args)
    assert py.returncode == rs.returncode == 65

    def reported(stderr: bytes) -> dict:
        line = next(
            line
            for line in stderr.decode(errors="replace").splitlines()
            if line.startswith("trilogy-io-error: ")
        )
        return json.loads(line[len("trilogy-io-error: ") :])

    py_error, rs_error = reported(py.stderr), reported(rs.stderr)
    assert py_error["type"] == rs_error["type"] == "ContractError"
    assert py_error["retryable"] == rs_error["retryable"] is False
    assert "Available columns" in py_error["message"]
    assert "Available columns" in rs_error["message"]


def test_both_reject_a_malformed_partition_identically(rust_binary: str):
    """A bad flag value is a contract failure on both sides, not a parser quirk."""
    args = ["--partition", "day"]
    py, rs = run_python(args), run_rust(rust_binary, args)
    assert py.returncode == rs.returncode == 65
    for result in (py, rs):
        stderr = result.stderr.decode(errors="replace")
        line = next(
            line
            for line in stderr.splitlines()
            if line.startswith("trilogy-io-error: ")
        )
        detail = json.loads(line[len("trilogy-io-error: ") :])
        assert detail["type"] == "ContractError"
        assert "--partition expects KEY=VALUE" in detail["message"]


def test_tie_order_is_unspecified_but_the_keys_agree(rust_binary: str):
    """`state` repeats every four rows, so sorting on it alone is all ties.

    pyarrow sorts stably; arrow-rs's `lexsort_to_indices` does not, so the two
    return different -- equally valid -- members of each tie group. That is the
    same non-determinism SQL has for an incomplete ORDER BY, and it is why
    `source_pushdown` warns that pushing an ordered limit can change *which*
    tied rows come back. What must agree is the ordering itself.
    """
    args = ["--order-by", "state:asc", "--limit", "12"]
    py = [row["state"] for row in rows(run_python(args).stdout)]
    rs = [row["state"] for row in rows(run_rust(rust_binary, args).stdout)]
    assert py == rs
    assert py == sorted(py)


def test_a_total_ordering_agrees_exactly(rust_binary: str):
    """With a unique tiebreaker there is one right answer, and both give it."""
    args = ["--order-by", "state:asc,id:desc", "--limit", "12"]
    assert rows(run_python(args).stdout) == rows(run_rust(rust_binary, args).stdout)


def test_a_limit_under_an_ordering_returns_the_top_rows(rust_binary: str):
    args = ["--order-by", "id:desc", "--limit", "3"]
    for stdout in (run_python(args).stdout, run_rust(rust_binary, args).stdout):
        assert [row["id"] for row in rows(stdout)] == [99, 98, 97]


@pytest.mark.parametrize("fmt", ["csv", "json"])
def test_text_formats_match(rust_binary: str, fmt: str):
    args = ["--limit", "3", "--format", fmt]
    assert run_python(args).stdout == run_rust(rust_binary, args).stdout


SEVERAL_SOURCES = (
    "this program serves several sources; choose one with --source. "
    "Available sources: arguments, landmarks, states"
)

CATALOG_CASES = [
    ["--source", "states"],
    ["--source", "landmarks", "--limit", "5"],
    ["--source", "landmarks", "--filter", "state = CA", "--order-by", "id:desc"],
    ["--source", "states", "--filter", "position >= 2", "--columns", "state"],
]


@pytest.mark.parametrize("args", CATALOG_CASES, ids=" ".join)
def test_a_multi_source_program_serves_each_source_alike(
    rust_catalog: str, args: list[str]
):
    py = run_python(args, PY_CATALOG)
    rs = run_rust(rust_catalog, args)
    assert py.returncode == 0, py.stderr.decode(errors="replace")
    assert rs.returncode == 0, rs.stderr.decode(errors="replace")
    assert rows(py.stdout) == rows(rs.stdout)


def reported_error(result: subprocess.CompletedProcess) -> dict:
    line = next(
        line
        for line in result.stderr.decode(errors="replace").splitlines()
        if line.startswith("trilogy-io-error: ")
    )
    return json.loads(line[len("trilogy-io-error: ") :])


@pytest.mark.parametrize(
    "args, message",
    [
        (
            [],
            SEVERAL_SOURCES,
        ),
        (
            ["--source", "nope"],
            "unknown source 'nope'. Available sources: arguments, landmarks, states",
        ),
        (
            ["--describe"],
            SEVERAL_SOURCES,
        ),
    ],
)
def test_both_refuse_a_missing_or_unknown_source(
    rust_catalog: str, args: list[str], message: str
):
    py, rs = run_python(args, PY_CATALOG), run_rust(rust_catalog, args)
    assert py.returncode == rs.returncode == 65
    for result in (py, rs):
        detail = reported_error(result)
        assert detail["type"] == "ContractError"
        assert detail["message"] == message


def test_a_single_source_program_refuses_a_source_name(rust_binary: str):
    args = ["--source", "x"]
    py, rs = run_python(args), run_rust(rust_binary, args)
    assert py.returncode == rs.returncode == 65
    for result in (py, rs):
        assert reported_error(result)["message"] == (
            "unknown source 'x': this program serves a single source"
        )


def test_both_describe_a_selected_source_identically(rust_catalog: str):
    args = ["--describe", "--source", "states"]
    py = json.loads(run_python(args, PY_CATALOG).stdout)
    rs = json.loads(run_rust(rust_catalog, args).stdout)
    assert py["schema"] == rs["schema"]
    assert py["pushdown"] == rs["pushdown"]
    assert py["datasource"].startswith("datasource states(")
    for payload in (py, rs):
        assert payload["datasource"].endswith("#states`;")
    assert py["datasource"].split("file `")[0] == rs["datasource"].split("file `")[0]


def request(**fields) -> list[str]:
    return ["--request", encode_request(SourceRequest(**fields))]


def filtered(*filters: Filter) -> list[str]:
    return request(filters=filters)


ENCODED_CASES = [
    filtered(Filter("state", "=", "CA")),
    filtered(Filter("name", "like", "landmark-1%")),
    filtered(Filter("state", "not in", ["CA", "north side"])),
    filtered(Filter("id", ">=", 90)) + ["--filter", "state = CA"],
    filtered(Filter("name", "=", 'it\'s "quoted" & 50%')),
    filtered(Filter("id", ">=", 90), Filter("state", "in", ["NY", "TX"])),
    request(
        filters=(Filter("state", "in", ["NY", "TX"]),),
        order_by=(Sort("id", True),),
        limit=3,
        columns=("id", "state"),
    ),
    filtered(Filter("id", "<", 5)) + request(limit=2),
]


@pytest.mark.parametrize("args", ENCODED_CASES, ids=lambda a: " ".join(a))
def test_both_decode_an_encoded_request_alike(rust_binary: str, args: list[str]):
    py, rs = run_python(args), run_rust(rust_binary, args)
    assert py.returncode == 0, py.stderr.decode(errors="replace")
    assert rs.returncode == 0, rs.stderr.decode(errors="replace")
    assert rows(py.stdout) == rows(rs.stdout)


def test_an_encoded_request_matches_its_plain_twin(rust_binary: str):
    plain = [
        "--filter",
        'state in ["CA","NY"]',
        "--order-by",
        "id:desc",
        "--limit",
        "4",
    ]
    encoded = request(
        filters=(Filter("state", "in", ["CA", "NY"]),),
        order_by=(Sort("id", True),),
        limit=4,
    )
    expected = rows(run_rust(rust_binary, plain).stdout)
    assert rows(run_python(encoded).stdout) == expected
    assert rows(run_rust(rust_binary, encoded).stdout) == expected


def typed(kind: str, value: object) -> dict:
    return {"column": "id", "op": "=", "value": {"type": kind, "value": value}}


@pytest.mark.parametrize(
    "token",
    [
        "not*base64",
        encode_b64([1, 2]),
        encode_b64({"limit": 1}),
        encode_b64({"v": CONTRACT_VERSION + 1}),
        encode_b64({"v": 2, "from_a_later_contract": 1}),
        encode_b64({"v": 2, "limit": -1}),
        encode_b64({"v": 2, "filters": [{"column": "id", "op": "=", "value": 1}]}),
        encode_b64({"v": 2, "filters": [{**typed("int", 1), "op": "~"}]}),
        encode_b64({"v": 2, "filters": [typed("int", "1")]}),
        encode_b64({"v": 2, "filters": [typed("uuid", "x")]}),
        encode_b64({"v": 2, "filters": [typed("date", "tuesday")]}),
    ],
)
def test_both_refuse_a_malformed_request(rust_binary: str, token: str):
    args = ["--request", token]
    py, rs = run_python(args), run_rust(rust_binary, args)
    assert py.returncode == rs.returncode == 65
    assert reported_error(py)["type"] == reported_error(rs)["type"] == "ContractError"


def test_both_refuse_a_field_given_twice(rust_binary: str):
    args = ["--limit", "1", *request(limit=2)]
    py, rs = run_python(args), run_rust(rust_binary, args)
    assert py.returncode == rs.returncode == 65
    for result in (py, rs):
        assert reported_error(result)["message"] == "limit is given more than once"


def test_both_answer_contract_with_the_same_bytes(rust_catalog: str):
    """No ``--source``: the question is answered before one is chosen."""
    py, rs = run_python(["--contract"], PY_CATALOG), run_rust(
        rust_catalog, ["--contract"]
    )
    assert py.returncode == rs.returncode == 0
    assert py.stdout.split() == rs.stdout.split()
    assert json.loads(py.stdout) == {"contract": CONTRACT_VERSION}


STATIC_ARGS = ["USBEL", "north side", "-x", "", "--mode", "full"]


@pytest.mark.parametrize(
    "leading",
    [["USBEL", "-1"], request(args=tuple(STATIC_ARGS))],
    ids=["plain", "encoded"],
)
def test_both_hand_static_args_to_the_source_alike(
    rust_catalog: str, leading: list[str]
):
    args = [*leading, "--source", "arguments"]
    py, rs = run_python(args, PY_CATALOG), run_rust(rust_catalog, args)
    assert py.returncode == 0, py.stderr.decode(errors="replace")
    assert rs.returncode == 0, rs.stderr.decode(errors="replace")
    assert rows(py.stdout) == rows(rs.stdout)
    expected = STATIC_ARGS if leading[0] == "--request" else leading
    assert [r["value"] for r in rows(py.stdout)] == expected


def test_both_describe_a_source_with_its_static_args(rust_catalog: str):
    args = ["USBEL", "--describe", "--source", "arguments"]
    py = json.loads(run_python(args, PY_CATALOG).stdout)
    rs = json.loads(run_rust(rust_catalog, args).stdout)
    assert py["schema"] == rs["schema"]
    assert py["pushdown"] == rs["pushdown"]


def test_a_source_that_takes_no_static_args_refuses_them(rust_binary: str):
    py, rs = run_python(["USBEL"]), run_rust(rust_binary, ["USBEL"])
    assert py.returncode == rs.returncode == 65
    for result in (py, rs):
        detail = reported_error(result)
        assert detail["type"] == "ContractError"
        assert "takes no static arguments" in detail["message"]


def test_both_reject_an_unknown_flag_with_exit_2(rust_binary: str):
    """Neither side may ever ignore a flag it does not know: a consumer that
    sent one would get an answer to a different question."""
    args = ["--from-a-future-contract", "x"]
    py, rs = run_python(args), run_rust(rust_binary, args)
    assert py.returncode == rs.returncode == 2
    for result in (py, rs):
        assert "--from-a-future-contract" in result.stderr.decode(errors="replace")
