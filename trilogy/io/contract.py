"""What trilogy may ask a source script for, and how that ask is honored.

A request is satisfied one of two ways. If the source function declares a
matching parameter it is bound and the function owns it -- an API-backed source
can push the filter to the API, which is the point of having a contract at all.
Whatever the function does not declare, ``apply`` enforces on the Arrow stream.

So the contract is always honored; declaring a parameter only changes *where*.
Adding a field here means adding a fallback below, after which existing scripts
keep working and silently gain the feature.
"""

from __future__ import annotations

import inspect
import json
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import date, datetime
from typing import Any

import pyarrow as pa

from trilogy.io.errors import ContractError

# 2 added ``--request`` (the whole request as one encoded value), ``--contract``
# and static arguments. A consumer learns a source's version before it sends
# anything newer (see docs/script_io.md, "Evolving the contract").
CONTRACT_VERSION = 2

#: Carries a request as base64url JSON: what a plain flag cannot spell exactly.
REQUEST_FLAG = "--request"
#: Prints ``{"contract":N}`` and exits, without running the source.
CONTRACT_FLAG = "--contract"
#: The lowest contract that reads the envelope as it is written today.
REQUEST_VERSION = 2

# Bumping this is a wire-format change; the rust crate parses the same strings.
OPERATORS = ("!=", ">=", "<=", "=", ">", "<", "not in", "in", "like")

_FILTER = re.compile(
    r"^\s*(?P<column>[A-Za-z_][A-Za-z0-9_.]*)\s*"
    r"(?P<op>!=|>=|<=|=|>|<|\bnot\s+in\b|\bin\b|\blike\b)\s*"
    r"(?P<value>.*?)\s*$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class Filter:
    column: str
    op: str
    value: Any

    @classmethod
    def parse(cls, text: str) -> Filter:
        match = _FILTER.match(text)
        if not match:
            raise ContractError(
                f"Could not parse filter {text!r}. Expected '<column> <op> <value>' "
                f"where op is one of {', '.join(OPERATORS)}."
            )
        op = " ".join(match.group("op").lower().split())
        return cls(match.group("column"), op, _parse_value(match.group("value")))

    def render(self) -> str:
        return f"{self.column} {self.op} {json.dumps(self.value, default=str)}"

    @classmethod
    def from_wire(cls, payload: Any) -> Filter:
        """One of an envelope's ``filters``: ``{"column", "op", "value"}``."""
        _expect_keys(payload, ("column", "op", "value"), "a filter")
        column, op = payload["column"], payload["op"]
        if not isinstance(column, str) or not column:
            raise ContractError("a filter's column must be a string")
        normalized = " ".join(str(op).lower().split())
        if normalized not in OPERATORS:
            raise ContractError(
                f"Unsupported filter operator {op!r}; expected one of "
                f"{', '.join(OPERATORS)}."
            )
        return cls(column, normalized, read_typed_value(payload["value"]))

    def to_wire(self) -> dict[str, Any]:
        return {"column": self.column, "op": self.op, "value": typed_value(self.value)}


# --- the encoded request -----------------------------------------------------
# ``--request`` carries a request as JSON, then unpadded base64url. Its alphabet,
# ``[A-Za-z0-9_-]``, survives a SQL literal, a POSIX shell, cmd.exe and shlex
# alike, so nothing needs escaping. A value states its type beside it
# (``{"type": "date", "value": "2026-01-02"}``): JSON alone cannot tell a date
# from a string. The rust crate reads the same bytes.

# bool before int and datetime before date: each is a subclass of the next.
_PYTHON_TYPES: tuple[tuple[str, type], ...] = (
    ("bool", bool),
    ("int", int),
    ("float", float),
    ("datetime", datetime),
    ("date", date),
    ("string", str),
)
VALUE_TYPES = tuple(name for name, _ in _PYTHON_TYPES)
_JSON_TYPES: dict[str, tuple[type, ...]] = {
    "bool": (bool,),
    "int": (int,),
    "float": (int, float),
    "date": (str,),
    "datetime": (str,),
    "string": (str,),
}


def _value_type(value: Any) -> str:
    for name, python_type in _PYTHON_TYPES:
        if isinstance(value, python_type):
            return name
    raise ContractError(f"{value!r} has no contract type")


def typed_value(value: Any) -> dict[str, Any]:
    """``{"type", "value"}`` for a scalar, or for a list of one type."""
    several = isinstance(value, (list, tuple))
    items = list(value) if several else [value]
    kinds = {_value_type(item) for item in items}
    if len(kinds) != 1:
        raise ContractError(f"{value!r} is not a value of exactly one type")
    spelled = [i.isoformat() if isinstance(i, date) else i for i in items]
    return {"type": kinds.pop(), "value": spelled if several else spelled[0]}


def _read_scalar(kind: str, raw: Any) -> Any:
    # A JSON true is an int to python; only "bool" may carry one.
    if not isinstance(raw, _JSON_TYPES[kind]) or (
        isinstance(raw, bool) and kind != "bool"
    ):
        raise ContractError(f"{raw!r} is not of type {kind}")
    value: Any = raw
    try:
        if kind == "date":
            return date.fromisoformat(value)
        if kind == "datetime":
            return datetime.fromisoformat(value)
    except ValueError as e:
        raise ContractError(f"{raw!r} is not an ISO 8601 {kind}") from e
    return float(value) if kind == "float" else value


def read_typed_value(payload: Any) -> Any:
    _expect_keys(payload, ("type", "value"), "a value")
    kind, raw = payload["type"], payload["value"]
    if kind not in VALUE_TYPES:
        raise ContractError(
            f"Unknown value type {kind!r}; expected one of {', '.join(VALUE_TYPES)}."
        )
    if isinstance(raw, list):
        return [_read_scalar(kind, item) for item in raw]
    return _read_scalar(kind, raw)


def _expect_keys(payload: Any, keys: tuple[str, ...], what: str) -> None:
    if not isinstance(payload, dict) or set(payload) != set(keys):
        raise ContractError(
            f"{what} is a JSON object with exactly {', '.join(keys)}, got {payload!r}"
        )


def encode_b64(value: Any) -> str:
    import base64

    text = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    return base64.urlsafe_b64encode(text.encode()).decode("ascii").rstrip("=")


def decode_b64(token: str) -> Any:
    import base64
    import binascii

    try:
        raw = base64.b64decode(
            token + "=" * (-len(token) % 4), altchars=b"-_", validate=True
        )
        return json.loads(raw.decode())
    except (binascii.Error, UnicodeDecodeError, ValueError) as e:
        raise ContractError(
            f"{REQUEST_FLAG} value {token!r} is not base64url JSON"
        ) from e


def _parse_value(raw: str) -> Any:
    """JSON first, so numbers, lists and null work; bare words stay strings."""
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw.strip("'\"")


@dataclass(frozen=True)
class Sort:
    column: str
    descending: bool = False

    @classmethod
    def parse(cls, text: str) -> Sort:
        column, _, direction = text.partition(":")
        normalized = direction.strip().lower() or "asc"
        if normalized not in ("asc", "desc"):
            raise ContractError(
                f"Could not parse sort {text!r}. Expected '<column>' or "
                "'<column>:asc' / '<column>:desc'."
            )
        return cls(column.strip(), normalized == "desc")

    def render(self) -> str:
        return f"{self.column}:{'desc' if self.descending else 'asc'}"


@dataclass(frozen=True)
class SourceRequest:
    limit: int | None = None
    columns: tuple[str, ...] | None = None
    filters: tuple[Filter, ...] = ()
    order_by: tuple[Sort, ...] = ()
    since: Any | None = None
    partition: Mapping[str, str] = field(default_factory=dict)
    # Static arguments (``file `x.py` args (...)``). Not a pushdown: there is
    # no fallback for them, so a source handed some must declare ``args``.
    args: tuple[str, ...] = ()


#: Parameter names a source function may declare to take ownership of a field.
PUSHDOWN_PARAMETERS = tuple(f.name for f in fields(SourceRequest) if f.name != "args")


# --- command-line decoding ---------------------------------------------------
# The one place each field's wire spelling is read, so the argparse fast path
# and the click options cannot drift apart. The rust crate parses these same
# strings; changing one here means changing `crates/trilogy-io/src/cli.rs` too.


def split_list(raw: str | None) -> tuple[str, ...] | None:
    """A comma-separated flag value. Empty means unset, not an empty list."""
    if not raw:
        return None
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def split_pair(raw: str) -> tuple[str, str]:
    key, sep, value = raw.partition("=")
    if not sep:
        raise ContractError(f"--partition expects KEY=VALUE, got {raw!r}")
    return key.strip(), value.strip()


def request_from_strings(
    limit: int | None = None,
    columns: str | None = None,
    filters: Sequence[str] = (),
    order_by: str | None = None,
    since: str | None = None,
    partition: Sequence[str] = (),
    requests: Sequence[str] = (),
    args: Sequence[str] = (),
) -> SourceRequest:
    """Build a request from the raw strings a command line carries: the plain
    flags, plus every ``--request`` envelope."""
    plain = SourceRequest(
        limit=limit,
        columns=split_list(columns),
        filters=tuple(Filter.parse(f) for f in filters),
        order_by=tuple(Sort.parse(s) for s in split_list(order_by) or ()),
        since=since,
        partition=dict(split_pair(p) for p in partition),
        args=tuple(args),
    )
    return merge_requests([plain, *(decode_request(token) for token in requests)])


def merge_requests(parts: Sequence[SourceRequest]) -> SourceRequest:
    """One request from several spellings of it. Filters accumulate, as
    repeated ``--filter`` does; any other field may be given once."""
    unset = SourceRequest()
    merged: dict[str, Any] = {}
    for part in parts:
        for name in (f.name for f in fields(SourceRequest)):
            value = getattr(part, name)
            if value == getattr(unset, name):
                continue
            if name == "filters":
                merged[name] = (*merged.get(name, ()), *value)
            elif name in merged:
                raise ContractError(f"{name} is given more than once")
            else:
                merged[name] = value
    return SourceRequest(**merged)


def encode_request(request: SourceRequest) -> str:
    """The ``--request`` value carrying ``request`` exactly."""
    payload: dict[str, Any] = {"v": REQUEST_VERSION}
    if request.args:
        payload["args"] = list(request.args)
    if request.limit is not None:
        payload["limit"] = request.limit
    if request.columns is not None:
        payload["columns"] = list(request.columns)
    if request.filters:
        payload["filters"] = [f.to_wire() for f in request.filters]
    if request.order_by:
        payload["order_by"] = [
            {"column": s.column, "descending": s.descending} for s in request.order_by
        ]
    if request.since is not None:
        payload["since"] = request.since
    if request.partition:
        payload["partition"] = dict(request.partition)
    return encode_b64(payload)


def _strings(value: Any, name: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ContractError(f"{name} must be a list of strings, got {value!r}")
    return tuple(value)


def _items(value: Any, name: str) -> list[Any]:
    if not isinstance(value, list):
        raise ContractError(f"{name} must be a list, got {value!r}")
    return value


def _sort_from_wire(payload: Any) -> Sort:
    _expect_keys(payload, ("column", "descending"), "a sort")
    column, descending = payload["column"], payload["descending"]
    if not isinstance(column, str) or not isinstance(descending, bool):
        raise ContractError(f"a sort is a column and a direction, got {payload!r}")
    return Sort(column, descending)


def _limit_from_wire(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ContractError(f"limit must be a non-negative integer, got {value!r}")
    return value


def _since_from_wire(value: Any) -> str:
    if not isinstance(value, str):
        raise ContractError(f"since must be a string, got {value!r}")
    return value


def _partition_from_wire(value: Any) -> dict[str, str]:
    if not isinstance(value, dict) or not all(
        isinstance(v, str) for v in value.values()
    ):
        raise ContractError(f"partition must map strings to strings, got {value!r}")
    return dict(value)


# Each envelope key, and how its JSON becomes the request field of that name.
_REQUEST_READERS: dict[str, Callable[[Any], Any]] = {
    "args": lambda v: _strings(v, "args"),
    "limit": _limit_from_wire,
    "columns": lambda v: _strings(v, "columns"),
    "filters": lambda v: tuple(Filter.from_wire(f) for f in _items(v, "filters")),
    "order_by": lambda v: tuple(_sort_from_wire(s) for s in _items(v, "order_by")),
    "since": _since_from_wire,
    "partition": _partition_from_wire,
}


def decode_request(token: str) -> SourceRequest:
    """A ``--request`` value. A key this contract does not know is refused, not
    skipped: the consumer checked the source's version before writing it."""
    payload = decode_b64(token)
    if not isinstance(payload, dict):
        raise ContractError(f"{REQUEST_FLAG} carries a JSON object, got {payload!r}")
    version = payload.get("v")
    if isinstance(version, bool) or not isinstance(version, int):
        raise ContractError(f"{REQUEST_FLAG} must state its version as `v`")
    unknown = sorted(set(payload) - set(_REQUEST_READERS) - {"v"})
    if version > CONTRACT_VERSION or unknown:
        detail = f" (unknown: {', '.join(unknown)})" if unknown else ""
        raise ContractError(
            f"{REQUEST_FLAG} is written for contract {version}{detail}; this "
            f"source speaks contract {CONTRACT_VERSION}"
        )
    return SourceRequest(
        **{
            name: _REQUEST_READERS[name](value)
            for name, value in payload.items()
            if name != "v"
        }
    )


def _is_static_token(token: str) -> bool:
    """A leading plain token: anything not shaped like a flag. A negative
    number is not one; ``-h`` still reaches argparse as a request for help."""
    return not token.startswith("-") or (len(token) > 1 and token[1] in "0123456789")


def split_static_args(argv: Sequence[str]) -> tuple[tuple[str, ...], list[str]]:
    """``(static args, contract flags)``: static arguments spelled plainly lead
    the command line, up to the first flag. A named one (``--mode full``) is a
    flag here, so it reaches ``args`` only in ``--request``."""
    count = 0
    while count < len(argv) and _is_static_token(argv[count]):
        count += 1
    return tuple(argv[:count]), list(argv[count:])


def accepts_args(fn: Callable) -> bool:
    """Whether ``fn`` can be handed static arguments."""
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    return "args" in signature.parameters or _request_parameter(signature) is not None


def pushdown_parameters(fn: Callable) -> tuple[str, ...]:
    """Which contract fields ``fn`` declares -- the whole request if it asks."""
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return ()
    if _request_parameter(signature) is not None:
        return PUSHDOWN_PARAMETERS
    return tuple(n for n in PUSHDOWN_PARAMETERS if n in signature.parameters)


def effective_pushdown(
    declared: tuple[str, ...], request: SourceRequest
) -> tuple[str, ...]:
    """Narrow ``declared`` to the fields it is safe to hand over for this request.

    ``limit`` only composes if it is applied last. A source that truncates to
    ``limit`` rows and then has a filter applied -- or has its output sorted --
    returns the wrong rows, so whenever narrowing or ordering is still being
    enforced locally the limit comes back to the fallback with them.
    """
    narrowing_is_local = (request.filters and "filters" not in declared) or (
        request.order_by and "order_by" not in declared
    )
    if narrowing_is_local:
        return tuple(name for name in declared if name != "limit")
    return declared


def _request_parameter(signature: inspect.Signature) -> str | None:
    for name, parameter in signature.parameters.items():
        if name == "request" or parameter.annotation in (
            SourceRequest,
            "SourceRequest",
            "SourceRequest | None",
        ):
            return name
    return None


def bind(
    fn: Callable, request: SourceRequest, pushdown: tuple[str, ...] | None = None
) -> dict[str, Any]:
    """Keyword arguments to call ``fn`` with for this request.

    ``pushdown`` is the set of fields the function is allowed to own; anything
    outside it is withheld so the fallback stays authoritative. A field the
    caller left unset is omitted too, so the function's own default applies
    rather than being overwritten with None.
    """
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError):
        return {}
    allowed = PUSHDOWN_PARAMETERS if pushdown is None else pushdown
    whole = _request_parameter(signature)
    if whole is not None:
        return {whole: _withhold(request, allowed)}
    unset = SourceRequest()
    bound = {
        name: getattr(request, name)
        for name in allowed
        if name in signature.parameters
        and getattr(request, name) != getattr(unset, name)
    }
    if request.args and "args" in signature.parameters:
        bound["args"] = request.args
    return bound


def _withhold(request: SourceRequest, allowed: tuple[str, ...]) -> SourceRequest:
    """Blank the fields a whole-request function is not being trusted with."""
    if set(allowed) == set(PUSHDOWN_PARAMETERS):
        return request
    unset = SourceRequest()
    return replace(
        request,
        **{n: getattr(unset, n) for n in PUSHDOWN_PARAMETERS if n not in allowed},
    )


# --- fallback application ----------------------------------------------------


def apply(
    reader: pa.RecordBatchReader, request: SourceRequest, pushed_down: tuple[str, ...]
) -> pa.RecordBatchReader:
    """Enforce every contract field the function did not take ownership of.

    ``since`` and ``partition`` are semantic -- only the source knows what
    column carries its watermark or how it is partitioned -- so they have no
    fallback and are simply ignored when not pushed down.
    """
    schema = reader.schema
    filters = () if "filters" in pushed_down else request.filters
    columns = None if "columns" in pushed_down else request.columns
    limit = None if "limit" in pushed_down else request.limit
    order_by = () if "order_by" in pushed_down else request.order_by

    if filters:
        _validate_columns(schema, [f.column for f in filters], "filter on")
    if order_by:
        _validate_columns(schema, [s.column for s in order_by], "sort by")
    if columns:
        _validate_columns(schema, columns, "project")
        schema = pa.schema(
            [schema.field(name) for name in columns], metadata=schema.metadata
        )

    if not (filters or columns or order_by or limit is not None):
        return reader
    if order_by:
        # Sorting cannot stream: the last batch can hold the first row. This is
        # why a source that can order itself should claim ``order_by``.
        return _sorted_reader(reader, filters, order_by, columns, limit, schema)
    return pa.RecordBatchReader.from_batches(
        schema, _transform(reader, filters, columns, limit)
    )


def _sorted_reader(
    reader: pa.RecordBatchReader,
    filters: tuple[Filter, ...],
    order_by: tuple[Sort, ...],
    columns: tuple[str, ...] | None,
    limit: int | None,
    schema: pa.Schema,
) -> pa.RecordBatchReader:
    """Filter, then sort, then limit, then project -- in that order."""
    batches = list(_transform(reader, filters, None, None))
    table = (
        pa.Table.from_batches(batches, reader.schema)
        if batches
        else reader.schema.empty_table()
    )
    table = table.sort_by(
        [(s.column, "descending" if s.descending else "ascending") for s in order_by]
    )
    if limit is not None:
        table = table.slice(0, limit)
    if columns:
        table = table.select(list(columns))
    return pa.RecordBatchReader.from_batches(schema, table.to_batches())


def _validate_columns(
    schema: pa.Schema, columns: list[str] | tuple[str, ...], verb: str
) -> None:
    missing = [name for name in columns if name not in schema.names]
    if missing:
        raise ContractError(
            f"Cannot {verb} {', '.join(missing)}: not produced by this source. "
            f"Available columns: {', '.join(schema.names)}."
        )


def _transform(
    reader: pa.RecordBatchReader,
    filters: tuple[Filter, ...],
    columns: tuple[str, ...] | None,
    limit: int | None,
) -> Iterator[pa.RecordBatch]:
    emitted = 0
    for batch in reader:
        for predicate in filters:
            batch = batch.filter(_mask(batch, predicate))
        if columns:
            batch = batch.select(list(columns))
        if limit is not None:
            if emitted + batch.num_rows > limit:
                batch = batch.slice(0, limit - emitted)
            emitted += batch.num_rows
        if batch.num_rows:
            yield batch
        # Stop pulling once satisfied rather than draining the source.
        if limit is not None and emitted >= limit:
            return


def _mask(batch: pa.RecordBatch, predicate: Filter) -> pa.Array:
    import pyarrow.compute as pc

    column = batch.column(batch.schema.get_field_index(predicate.column))
    value = _comparable(predicate.value, column.type)
    if predicate.op == "=":
        return pc.equal(column, value)
    if predicate.op == "!=":
        return pc.not_equal(column, value)
    if predicate.op == ">":
        return pc.greater(column, value)
    if predicate.op == ">=":
        return pc.greater_equal(column, value)
    if predicate.op == "<":
        return pc.less(column, value)
    if predicate.op == "<=":
        return pc.less_equal(column, value)
    if predicate.op == "in":
        return pc.is_in(column, value_set=pa.array(_as_set(value)))
    if predicate.op == "not in":
        return pc.invert(pc.is_in(column, value_set=pa.array(_as_set(value))))
    if predicate.op == "like":
        return pc.match_like(column, str(value))
    raise ContractError(f"Unsupported filter operator {predicate.op!r}")


def _comparable(value: Any, column_type: pa.DataType) -> Any:
    """The value in the column's type, where comparing it as spelled would differ.

    A plain flag spells a date as a bare string (``--filter 'day >= 2026-01-02'``),
    and a float32 column holds no 0.1 that equals a float64 one."""
    if isinstance(value, list):
        return [_comparable(item, column_type) for item in value]
    dated = isinstance(value, str) and pa.types.is_temporal(column_type)
    narrowed = isinstance(value, float) and pa.types.is_floating(column_type)
    if not dated and not narrowed:
        return value
    try:
        return pa.scalar(value).cast(column_type)
    except pa.ArrowInvalid as e:
        raise ContractError(
            f"Filter value {value!r} is not comparable with a {column_type} column"
        ) from e


def _as_set(value: Any) -> list[Any]:
    if isinstance(value, (list, tuple)):
        return list(value)
    return [value]
