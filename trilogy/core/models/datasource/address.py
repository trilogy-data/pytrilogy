"""Where a datasource's rows are: its address and the arguments a script
source takes, a query or file source, and the storage options a write
may set."""

import glob as glob_module
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal

from trilogy.constants import REMOTE_PREFIXES
from trilogy.core.enums import AddressType
from trilogy.core.exceptions import MissingSourceArgumentException

ArgumentValue = str | int | float | bool | Decimal | date | datetime


@dataclass(frozen=True)
class AddressArgument:
    """One argument of a table-function or program address.

    A literal is passed as written. A bare name is a concept input: a column
    of the datasource is ``bound`` (each query pins its value with an
    equality filter, and the value is projected back as that column); a
    constant or parameter is passed by value, resolved at parse, and keeps
    its name in ``reference``, which is how it renders and what it is
    identified by."""

    value: ArgumentValue
    bound: bool = False
    name: str | None = None
    reference: str | None = None


# Splits a program's static arguments off its path in ``safe_address``. No
# argument token contains ``|`` (it is encoded), and Windows file names cannot.
SCRIPT_ARGS_SEPARATOR = " | "


@dataclass
class Address:
    location: str
    write_location: str | None = None
    quoted: bool = False
    exists: bool = True
    type: AddressType = field(default=AddressType.TABLE)
    # Names of hive-style partition columns for file sources (e.g. parquet glob
    # trees laid out as ``col=value/``). Non-empty iff this address should be
    # read with hive_partitioning enabled.
    partition_columns: list[str] = field(default_factory=list)
    # Additional file paths when the source is an explicit array (e.g.
    # ``file [`a.parquet`, `b.parquet`]``). When non-empty, ``location`` holds
    # the first entry and readers should emit an array call.
    additional_locations: list[str] = field(default_factory=list)
    # Deployment environment this address has been namespaced into (see
    # trilogy.execution.envs). Doubles as the guard against double-prefixing.
    env_label: str | None = None
    # The source a multi-source program serves (``file `x.py#name```), passed
    # to it as ``--source name``.
    source_name: str | None = None
    # The `file ...` clause, or an address's f-string, as written: its paths
    # and values resolve when parsed, so this is how it renders back.
    written: str | None = field(default=None, compare=False, repr=False)
    # The call's arguments: a table function's (``address fn(col, k := 'v')``)
    # or a program's (``file `x.py`('a', k := 1)``, ahead of ``--source`` and
    # pushed-down filters). None for an address that is not called.
    arguments: list[AddressArgument] | None = None
    # Column inputs filled from a query (see ``trilogy.core.address_inputs``),
    # projected back as their columns. Set only on a bound copy.
    inputs: dict[str, ArgumentValue] = field(default_factory=dict)

    @property
    def is_table_function(self) -> bool:
        return self.arguments is not None and self.type == AddressType.TABLE

    @property
    def bound_columns(self) -> list[str]:
        return [str(a.value) for a in self.arguments or [] if a.bound]

    @staticmethod
    def argument_token(value: ArgumentValue) -> str:
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (date, datetime)):
            return value.isoformat()
        return str(value)

    @staticmethod
    def _flagged(pairs: list[tuple[str | None, str]]) -> tuple[str, ...]:
        tokens: list[str] = []
        for name, token in pairs:
            if name:
                tokens.append(f"--{name}")
            tokens.append(token)
        return tuple(tokens)

    @property
    def static_args(self) -> tuple[str, ...]:
        """The arguments as the strings the program receives, a named one as
        ``--name value``. Inputs must be bound first."""
        if self.bound_columns:
            raise MissingSourceArgumentException(
                f"{self.location} needs {', '.join(self.bound_columns)} as"
                " arguments, which only a query filtering them can supply."
            )
        return self._flagged(
            [(a.name, self.argument_token(a.value)) for a in self.arguments or []]
        )

    @property
    def declared_args(self) -> tuple[str, ...]:
        """The arguments as written: an input, constant or parameter as
        ``{name}``, not its value, so a parameter that changes per run (a
        schedule's tick time) or a query's pin leaves the source one asset."""
        return self._flagged(
            [(a.name, self._declared_token(a)) for a in self.arguments or []]
        )

    @classmethod
    def _declared_token(cls, arg: AddressArgument) -> str:
        """A name as ``{name}``; a literal with its braces doubled, so that
        ``('{x}')`` is never the same source as ``(x)``."""
        if arg.bound:
            return f"{{{arg.value}}}"
        if arg.reference:
            return f"{{{arg.reference}}}"
        token = cls.argument_token(arg.value)
        return token.replace("{", "{{").replace("}", "}}")

    @property
    def static_arg_tokens(self) -> tuple[str, ...]:
        """``static_args`` on the command line: in one ``--request`` for a
        source that reads it, else plain."""
        from trilogy.dialect.source_pushdown import static_arg_tokens

        values = [self.argument_token(a.value) for a in self.arguments or []]
        return static_arg_tokens(self.static_args, values, self.location)

    @property
    def source_selector(self) -> str:
        """The flag choosing this address's source of a multi-source program."""
        return f"--source {self.source_name}" if self.source_name else ""

    @property
    def source_args(self) -> str:
        """The command line this address runs its program with."""
        return " ".join(filter(None, [*self.static_arg_tokens, self.source_selector]))

    @property
    def is_query(self):
        return self.type == AddressType.QUERY

    @property
    def is_file(self):
        return self.type in {
            AddressType.PYTHON_SCRIPT,
            AddressType.EXECUTABLE,
            AddressType.CSV,
            AddressType.TSV,
            AddressType.PARQUET,
            AddressType.SQL,
        }

    @property
    def is_glob(self) -> bool:
        return any(c in self.location for c in "*?[")

    @property
    def all_locations(self) -> list[str]:
        if self.additional_locations:
            return [self.location, *self.additional_locations]
        return [self.location]

    @property
    def is_missing_locally(self) -> bool:
        """Whether a local file address currently matches nothing on disk.
        A remote location is assumed present: there is nothing cheap to stat."""
        if not self.is_file or self.location.startswith(REMOTE_PREFIXES):
            return False
        return len(glob_module.glob(self.location)) == 0


@dataclass
class Query:
    text: str


@dataclass
class File:
    path: str
    write_path: str | None
    type: AddressType
    exists: bool = True


StorageValue = bool | int | float | str


#: The `storage (...)` options each written format accepts, with their types.
#: Names are DuckDB's own `COPY` options; other writers translate them.
STORAGE_OPTIONS: dict[AddressType, dict[str, type]] = {
    AddressType.PARQUET: {
        "row_group_size": int,
        "parquet_version": str,
        "compression": str,
        "compression_level": int,
    },
}


#: The values a string storage option may take (compared case-insensitively).
STORAGE_CHOICES: dict[str, tuple[str, ...]] = {
    "parquet_version": ("v1", "v2"),
    "compression": (
        "uncompressed",
        "snappy",
        "gzip",
        "zstd",
        "brotli",
        "lz4",
        "lz4_raw",
    ),
}


def check_storage_options(
    address_type: AddressType, storage: Mapping[str, StorageValue]
) -> None:
    """Refuse an option the format does not accept, rather than writing the
    file without it."""
    accepted = STORAGE_OPTIONS.get(address_type, {})
    for key, value in storage.items():
        if key not in accepted:
            allowed = ", ".join(accepted) or "none"
            raise ValueError(
                f"`{key}` is not an option for a"
                f" {address_type.value} target (accepted: {allowed})."
            )
        expected = accepted[key]
        if type(value) is not expected:
            raise ValueError(f"`{key} = {value!r}` must be {expected.__name__}.")
        if isinstance(value, int) and value <= 0:
            raise ValueError(f"`{key} = {value}` must be positive.")
        choices = STORAGE_CHOICES.get(key)
        if choices and str(value).lower() not in choices:
            raise ValueError(
                f"`{key} = {value!r}` must be one of: {', '.join(choices)}."
            )


def validate_storage(address: "Address", storage: dict[str, StorageValue]) -> None:
    if storage:
        check_storage_options(address.type, storage)
