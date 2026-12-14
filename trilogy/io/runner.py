"""``run(fn)`` -- the whole interface a script author needs.

Parsed with argparse, not click: ``import click`` costs ~270ms and DuckDB runs
these scripts once per query, so the fast path stays stdlib-only. Authors who
want their own subcommands can compose ``trilogy.io.click_options`` into a click
group instead.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import traceback
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

import pyarrow as pa

from trilogy.io import describe as describe_module
from trilogy.io.adapters import to_reader
from trilogy.io.contract import (
    CONTRACT_FLAG,
    CONTRACT_VERSION,
    REQUEST_FLAG,
    SourceRequest,
    accepts_args,
    apply,
    bind,
    effective_pushdown,
    pushdown_parameters,
    request_from_strings,
    split_static_args,
)
from trilogy.io.errors import (
    ERROR_PREFIX,
    SCRIPT_ERROR_EXIT_CODE,
    VGI_FLAG,
    ContractError,
)
from trilogy.io.sinks import Format, write
from trilogy.io.telemetry import reporting

METADATA_PREFIX = "trilogy."

# Transient by nature: the consumer may retry these rather than failing the
# query. A bug in the script is not retryable and must surface immediately.
RETRYABLE_ERRORS = (ConnectionError, TimeoutError, BlockingIOError)

SOURCE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

# What a program serves: one function, or several by name (``--source``).
Program = Callable | Mapping[str, Callable]


@dataclass(frozen=True)
class SourceOptions:
    schema: pa.Schema | None = None
    watermark: Any | None = None


# Filled by ``trilogy.io.source``: a mapping of sources reads each one's options
# here, since ``run`` cannot take one schema for all of them.
SOURCE_OPTIONS: dict[Callable, SourceOptions] = {}


@dataclass(frozen=True)
class Selected:
    fn: Callable
    schema: pa.Schema | None
    watermark: Any | None
    name: str | None


@dataclass(frozen=True)
class Invocation:
    request: SourceRequest
    fmt: Format
    output: str | None
    describe: bool
    source: str | None = None
    contract: bool = False


def build_parser(prog: str | None = None) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=prog, description="A trilogy data source. Writes Arrow IPC to stdout."
    )
    parser.add_argument("--limit", type=int, help="maximum rows to emit")
    parser.add_argument("--columns", help="comma-separated columns to project")
    parser.add_argument(
        "--filter",
        action="append",
        default=[],
        dest="filters",
        metavar="'col op value'",
        help="row predicate, repeatable (e.g. --filter 'state in [\"CA\"]')",
    )
    parser.add_argument(
        REQUEST_FLAG,
        action="append",
        default=[],
        dest="requests",
        metavar="TOKEN",
        help="a request as base64url JSON, for values a plain flag cannot spell",
    )
    parser.add_argument(
        "--order-by",
        dest="order_by",
        help="comma-separated sort keys, e.g. 'score:desc,id'",
    )
    parser.add_argument("--since", help="watermark low bound")
    parser.add_argument(
        "--partition",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="partition selector, repeatable",
    )
    parser.add_argument(
        "--format",
        dest="fmt",
        choices=[f.value for f in Format],
        default=Format.ARROW.value,
    )
    parser.add_argument("--output", help="destination URI; default stdout")
    parser.add_argument(
        "--describe",
        action="store_true",
        help="print this source's schema and pushdown support as JSON",
    )
    parser.add_argument(
        CONTRACT_FLAG,
        action="store_true",
        help="print the contract version this source speaks as JSON",
    )
    parser.add_argument(
        "--source", help="which source to run, for a program that serves several"
    )
    return parser


def parse_args(
    argv: Sequence[str] | None = None,
    prog: str | None = None,
    static_args: Sequence[str] = (),
) -> Invocation:
    """``argv`` may lead with static arguments; ``static_args`` supplies them
    instead for a resident worker, which received them when it started."""
    leading, rest = split_static_args(sys.argv[1:] if argv is None else argv)
    parsed = build_parser(prog).parse_args(rest)
    request = request_from_strings(
        limit=parsed.limit,
        columns=parsed.columns,
        filters=parsed.filters,
        order_by=parsed.order_by,
        since=parsed.since,
        partition=parsed.partition,
        requests=parsed.requests,
        args=leading,
    )
    if not request.args:
        request = replace(request, args=tuple(static_args))
    return Invocation(
        request=request,
        fmt=Format(parsed.fmt),
        output=parsed.output,
        describe=parsed.describe,
        source=parsed.source,
        contract=parsed.contract,
    )


def stamp(
    reader: pa.RecordBatchReader, meta: Mapping[str, Any]
) -> pa.RecordBatchReader:
    """Attach sideband metadata to the stream's schema.

    Schema-level key-value metadata rides inside the IPC stream and survives
    the parquet staging path, so the consumer reads it off ``reader.schema``
    with no extra plumbing. Only facts known before the first batch can go here
    -- the schema is written first, so row counts cannot.
    """
    encoded = {
        f"{METADATA_PREFIX}{k}".encode(): str(v).encode()
        for k, v in meta.items()
        if v is not None
    }
    if not encoded:
        return reader
    schema = reader.schema.with_metadata({**(reader.schema.metadata or {}), **encoded})
    return pa.RecordBatchReader.from_batches(
        schema, (pa.RecordBatch.from_arrays(b.columns, schema=schema) for b in reader)
    )


def resolve(
    fn: Callable,
    invocation: Invocation,
    schema: pa.Schema | None = None,
    watermark: Any | None = None,
) -> pa.RecordBatchReader:
    """Call the source function and shape its output to the request."""
    if invocation.request.args and not accepts_args(fn):
        raise ContractError(
            f"this source takes no static arguments, got {list(invocation.request.args)}; "
            "declare an `args` parameter to receive them"
        )
    pushdown = effective_pushdown(pushdown_parameters(fn), invocation.request)
    reader = to_reader(fn(**bind(fn, invocation.request, pushdown)), schema)
    reader = apply(reader, invocation.request, pushdown)
    return stamp(
        reader,
        {
            "contract": str(CONTRACT_VERSION),
            "pushdown": ",".join(pushdown),
            "watermark": watermark,
        },
    )


def check_program(
    program: Program, schema: pa.Schema | None, watermark: Any | None
) -> None:
    """Reject a malformed program before it serves anything."""
    if not isinstance(program, Mapping):
        return
    if schema is not None or watermark is not None:
        raise TypeError(
            "run() takes each source's schema and watermark from @source(...) "
            "when given several sources"
        )
    for name in program:
        if not SOURCE_NAME.fullmatch(name):
            raise ValueError(f"source name {name!r} is not an identifier")


def select(
    program: Program,
    name: str | None,
    schema: pa.Schema | None = None,
    watermark: Any | None = None,
) -> Selected:
    """The source ``--source`` names, with the options it runs under."""
    if not isinstance(program, Mapping):
        if name is not None:
            raise ContractError(
                f"unknown source '{name}': this program serves a single source"
            )
        options = SOURCE_OPTIONS.get(program, SourceOptions())
        return Selected(
            program,
            schema if schema is not None else options.schema,
            watermark if watermark is not None else options.watermark,
            None,
        )
    available = f"Available sources: {', '.join(sorted(program))}"
    if name is None:
        raise ContractError(
            "this program serves several sources; choose one with --source. "
            + available
        )
    if name not in program:
        raise ContractError(f"unknown source '{name}'. {available}")
    fn = program[name]
    options = SOURCE_OPTIONS.get(fn, SourceOptions())
    return Selected(fn, options.schema, options.watermark, name)


def run(
    fn: Program,
    *,
    schema: pa.Schema | None = None,
    watermark: Any | None = None,
    argv: Sequence[str] | None = None,
) -> int:
    """Run ``fn`` as a trilogy data source. Returns a process exit code.

    ``fn`` may return a pyarrow table or reader, any dataframe implementing the
    Arrow PyCapsule interface, a pandas frame, a list of dicts, or an iterator
    of any of those. A ``schema`` given here is authoritative -- the output is
    cast onto it whatever the return type. If it declares parameters named for
    contract fields
    (``limit``, ``columns``, ``filters``, ``since``, ``partition``) they are
    bound and it owns them; everything else is enforced on the output stream.

    ``fn`` may also map names to functions: one program serving several
    sources, chosen per call by ``--source``.
    """
    check_program(fn, schema, watermark)
    args = sys.argv[1:] if argv is None else list(argv)
    if VGI_FLAG in args:
        # Imported only here: vgi is an optional dependency, and the default
        # one-shot path must stay as cheap as it is.
        from trilogy.io.vgi import serve

        # A resident gets its static arguments once, ahead of --vgi.
        static = parse_args(args[: args.index(VGI_FLAG)]).request.args
        serve(fn, schema=schema, watermark=watermark, static_args=static)
        return 0
    try:
        invocation = parse_args(argv)
        if invocation.contract:
            # Answered before a source is chosen or run: a consumer asks this
            # to learn what it may send.
            print(contract_report())
            return 0
        selected = select(fn, invocation.source, schema, watermark)
        if invocation.describe:
            # Deliberately the unnarrowed request: describe reports what the
            # source produces, not what this particular invocation would return.
            reader = to_reader(
                selected.fn(
                    **bind(selected.fn, SourceRequest(args=invocation.request.args))
                ),
                selected.schema,
            )
            print(
                json.dumps(
                    describe_module.payload(
                        reader.schema,
                        pushdown_parameters(selected.fn),
                        sys.argv[0],
                        selected.name,
                    ),
                    indent=2,
                )
            )
            return 0
        with reporting(selected.name) as report:
            report.rows = write(
                resolve(selected.fn, invocation, selected.schema, selected.watermark),
                invocation.fmt,
                invocation.output,
            )
        return 0
    except SystemExit as e:
        if e.code is None or isinstance(e.code, int):
            # argparse already reported the problem
            return e.code or 0
        # A source's `raise SystemExit("message")` is its failure, not an exit code.
        _report(e)
        return SCRIPT_ERROR_EXIT_CODE
    except BaseException as e:
        _report(e)
        return SCRIPT_ERROR_EXIT_CODE


def contract_report() -> str:
    """What ``--contract`` prints; the rust crate prints the same bytes."""
    return json.dumps({"contract": CONTRACT_VERSION}, separators=(",", ":"))


def error_report(error: BaseException) -> str:
    """Machine-readable line first, then the traceback a human needs."""
    line = json.dumps(
        {
            "type": type(error).__name__,
            "message": str(error),
            "contract": CONTRACT_VERSION,
            "retryable": isinstance(error, RETRYABLE_ERRORS),
        }
    )
    return f"{ERROR_PREFIX}{line}\n" + "".join(traceback.format_exception(error))


def _report(error: BaseException) -> None:
    sys.stderr.write(error_report(error))
    sys.stderr.flush()


def main(fn: Program, **kwargs: Any) -> None:
    """``run`` that exits the process, for use under ``if __name__``."""
    raise SystemExit(run(fn, **kwargs))
