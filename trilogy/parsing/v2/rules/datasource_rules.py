from __future__ import annotations

import copy
import re
import sys
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Any

from trilogy.constants import DEFAULT_NAMESPACE, REMOTE_PREFIXES
from trilogy.core.assertions import AssertionSpecError, plan_assertion
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    AddressType,
    DatasourceState,
    Granularity,
    Modifier,
    Purpose,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    Metadata,
    UndefinedConcept,
    UndefinedConceptFull,
)
from trilogy.core.models.author.conditions import WhereClause
from trilogy.core.models.author.functions import Function
from trilogy.core.models.author.lineage import Comment, OrderBy
from trilogy.core.models.core import DataType, ListWrapper
from trilogy.core.models.datasource.address import (
    Address,
    AddressArgument,
    StorageValue,
    validate_storage,
)
from trilogy.core.models.datasource.columns import ColumnAssignment, RawColumnExpr
from trilogy.core.models.datasource.datasource import Datasource, resolves_from
from trilogy.core.models.datasource.freshness import LAG_UNIT_SECONDS, FreshnessLag
from trilogy.core.models.datasource.template import (
    DatasourceAssertion,
    DatasourceTemplate,
    compose_datasource,
)
from trilogy.parsing.helpers import comment_body
from trilogy.parsing.v2.rules.token_rules import is_constant, named_concept
from trilogy.parsing.v2.rules_context import (
    HydrateFunction,
    NodeHydrator,
    RuleContext,
    core_meta,
    fail,
    hydrated_children,
)
from trilogy.parsing.v2.syntax import (
    SyntaxElement,
    SyntaxNode,
    SyntaxNodeKind,
    SyntaxToken,
    SyntaxTokenKind,
)


@dataclass
class WholeGrainWrapper:
    where: WhereClause


class DatasourceUpdateTrigger(Enum):
    INCREMENTAL = "incremental"
    FRESHNESS = "freshness"


@dataclass
class DatasourcePartitionClause:
    columns: list[ConceptRef]


@dataclass
class DatasourceStorage:
    options: dict[str, StorageValue]


@dataclass
class DatasourceExtends:
    names: list[str]


@dataclass
class DatasourceUpdateTriggerClause:
    trigger_type: DatasourceUpdateTrigger
    columns: list[ConceptRef]


@dataclass
class DatasourceFreshnessProbeClause:
    path: str
    written: str


@dataclass
class DatasourceRefreshScriptClause:
    path: str
    written: str


class File:
    def __init__(
        self,
        path: str,
        write_path: str | None = None,
        type: AddressType = AddressType.PARQUET,
        exists: bool = True,
        additional_paths: list[str] | None = None,
        source_name: str | None = None,
        arguments: list[AddressArgument] | None = None,
    ):
        self.path = path
        self.write_path = write_path
        self.type = type
        self.exists = exists
        self.additional_paths = additional_paths or []
        self.source_name = source_name
        self.arguments = arguments
        self.written: str | None = None


@dataclass
class FilePathList:
    paths: list[str]


@dataclass
class FileConstRef:
    name: str


class Query:
    def __init__(self, text: str):
        self.text = text


def inline_property(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[Any]:
    return hydrated_children(node, hydrate)


def inline_property_list(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[list[Any]]:
    args = hydrated_children(node, hydrate)
    props: list[list[Any]] = []
    for arg in args:
        if isinstance(arg, list):
            props.append(arg)
        elif isinstance(arg, Comment) and props:
            merged = comment_body(arg)
            prop_args = props[-1]
            existing = next((a for a in prop_args if isinstance(a, Metadata)), None)
            if existing is None:
                prop_args.append(Metadata(description=merged))
            elif not existing.description:
                existing.description = merged
    return props


def prop_ident_list(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[str]:
    return [str(a) for a in hydrated_children(node, hydrate)]


def properties_declaration(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[Concept]:
    args = hydrated_children(node, hydrate)
    parents_arg = args[0]
    inline_props: list[list[Any]] = args[1]

    if isinstance(parents_arg, list):
        parents = [context.concepts.require(k) for k in parents_arg]
    else:
        parents = [context.concepts.require(str(parents_arg))]

    grain_components = {x.address for x in parents}
    # Bare property names belong to the declaring file's namespace, not the
    # namespace of a grain key — a fact file keying properties on an imported
    # dimension (e.g. `<date_dim.date_sk, amount>`) must still expose them
    # locally so the datasource binding can resolve them.
    namespace = context.environment.namespace or DEFAULT_NAMESPACE
    is_abstract_grain = grain_components == {ALL_ROWS_ADDRESS}

    concepts: list[Concept] = []
    for prop_args in inline_props:
        # A leading `--` hide modifier shifts the positional args; pull it out
        # and route it to metadata.hidden rather than the query modifier list.
        hidden = Modifier.HIDDEN in prop_args
        core = [a for a in prop_args if a is not Modifier.HIDDEN]
        name = str(core[0])
        datatype = core[1]
        metadata = Metadata()
        modifiers: list[Modifier] = []
        for extra in core[2:]:
            if isinstance(extra, Metadata):
                metadata = extra
            elif isinstance(extra, Modifier):
                modifiers.append(extra)
        metadata.hidden = hidden
        concept = Concept(
            name=name,
            datatype=datatype,
            purpose=Purpose.PROPERTY,
            metadata=metadata,
            grain=Grain(components=grain_components),
            namespace=namespace,
            keys=grain_components,
            modifiers=modifiers,
            granularity=(
                Granularity.SINGLE_ROW if is_abstract_grain else Granularity.MULTI_ROW
            ),
        )
        context.add_datasource_property_concept(concept, meta=core_meta(node.meta))
        concepts.append(concept)
    return concepts


def concept_assignment(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[Any]:
    return hydrated_children(node, hydrate)


def column_assignment(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> ColumnAssignment:
    args = hydrated_children(node, hydrate)
    modifiers: list[Modifier] = []
    if len(args) == 2:
        alias = args[0]
        concept_list = args[1]
        short_binding = False
    else:
        alias = args[0][-1]
        concept_list = args[0]
        short_binding = True
    if isinstance(concept_list, list) and len(concept_list) > 1:
        modifiers += [m for m in concept_list[:-1] if isinstance(m, Modifier)]
    concept_name = concept_list[-1] if isinstance(concept_list, list) else concept_list
    resolved = context.concepts.require(concept_name)
    if short_binding:
        alias = resolved.safe_address
    return ColumnAssignment(
        alias=alias, modifiers=modifiers, concept=resolved.reference
    )


def column_assignment_list(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[ColumnAssignment]:
    return hydrated_children(node, hydrate)


def column_list(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> list[str]:
    return hydrated_children(node, hydrate)


def grain_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Grain:
    args = hydrated_children(node, hydrate)
    cols = args[0] if isinstance(args[0], list) else args
    # Grain is a declarative set of addresses. v1 tolerated unresolved
    # references during import parse (via fail_on_missing=False) so grain
    # could point at virtual paths like `order_item.product.id` that only
    # exist as derivation chains. Mirror that by resolving when possible
    # and otherwise keeping the raw address string.
    components: set[str] = set()
    for a in cols:
        resolved = context.concepts.get(a)
        components.add(resolved.address if resolved is not None else a)
    return Grain(components=components)


def whole_grain_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> WholeGrainWrapper:
    args = hydrated_children(node, hydrate)
    return WholeGrainWrapper(where=args[0])


def address_node(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Any:
    child = node.children[0]
    raw = str(hydrate(child))
    quoted = False
    written: str | None = None
    if (
        isinstance(child, SyntaxToken)
        and child.kind == SyntaxTokenKind.F_QUOTED_ADDRESS
    ):
        location = raw
        quoted = True
        written = child.value
    elif len(raw) >= 2 and raw[0] == "`" and raw[-1] == "`":
        location = raw[1:-1]
        quoted = True
    else:
        location = raw.strip("'\"")
    arguments = None
    if len(node.children) > 1:
        argument_list = node.children[1]
        assert isinstance(argument_list, SyntaxNode)
        arguments = [_address_argument(a, hydrate) for a in argument_list.children]
    return Address(
        location=location,
        type=AddressType.TABLE,
        quoted=quoted,
        arguments=arguments,
        written=written,
    )


def _address_argument(node: SyntaxElement, hydrate: HydrateFunction) -> AddressArgument:
    assert isinstance(node, SyntaxNode)
    *named, value = node.children
    name = str(hydrate(named[0])) if named else None
    if isinstance(value, SyntaxToken) and value.kind == SyntaxTokenKind.IDENTIFIER:
        return AddressArgument(value=str(hydrate(value)), bound=True, name=name)
    return AddressArgument(value=hydrate(value), name=name)


def _resolve_address_arguments(
    node: SyntaxNode,
    context: RuleContext,
    name: str,
    addr: Address,
    columns: list[ColumnAssignment],
) -> None:
    """Resolve each bare name an address passes: a column of the datasource
    (an input, pinned by each query) or a constant or parameter (passed by
    value)."""
    if addr.arguments is None:
        return
    concrete = {c.alias for c in columns if isinstance(c.alias, str)}
    addr.arguments = [
        _resolve_argument(node, context, name, addr, a, concrete)
        for a in addr.arguments
    ]


_ARGUMENT_TYPES = (str, int, float, bool, Decimal, date, datetime)


def _resolve_argument(
    node: SyntaxNode,
    context: RuleContext,
    name: str,
    addr: Address,
    arg: AddressArgument,
    columns: set[str],
) -> AddressArgument:
    if not arg.bound:
        return arg
    ref = str(arg.value)
    passes = f"Datasource '{name}' passes `{ref}` to {addr.location}"
    concept = named_concept(ref, context)
    constant = concept is not None and is_constant(concept)
    if ref in columns:
        if constant:
            raise fail(
                node,
                f"{passes}, which is both one of its columns and a constant."
                " Rename one.",
            )
        return arg
    if constant:
        assert concept is not None and isinstance(concept.lineage, Function)
        value = concept.lineage.arguments[0]
        if not isinstance(value, _ARGUMENT_TYPES):
            raise fail(
                node,
                f"{passes}, but its value {value!r} is not a single string,"
                " number, boolean, date or datetime.",
            )
        return AddressArgument(value=value, name=arg.name, reference=ref)
    raise fail(
        node,
        f"{passes}, but `{ref}` is neither one of its columns nor a constant"
        " or parameter. A bare column name is an input the query must filter"
        " with `= <value>`; quote it to pass a string.",
    )


def query_node(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Query:
    args = hydrated_children(node, hydrate)
    return Query(text=str(args[0]))


def file_path_list_node(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> FilePathList:
    args = hydrated_children(node, hydrate)
    return FilePathList(paths=[str(a) for a in args])


# Flags the io contract owns; a named argument cannot shadow one.
_CONTRACT_FLAGS = frozenset(
    {"limit", "columns", "filter", "order_by", "since", "partition", "format"}
    | {"output", "describe", "source", "vgi", "request", "contract", "help"}
)


def _script_arguments(
    node: SyntaxNode, hydrate: HydrateFunction
) -> list[AddressArgument]:
    arguments = [_address_argument(a, hydrate) for a in node.children]
    named = False
    for arg in arguments:
        if arg.name in _CONTRACT_FLAGS:
            raise fail(
                node,
                f"`{arg.name} :=` would shadow the contract's own --{arg.name} flag",
            )
        if named and arg.name is None:
            raise fail(node, "A positional argument cannot follow a named one")
        named = named or arg.name is not None
    return arguments


def file_const_ref_node(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> FileConstRef:
    args = hydrated_children(node, hydrate)
    return FileConstRef(name=str(args[0]))


def _resolve_const_paths(
    node: SyntaxNode, context: RuleContext, name: str
) -> list[str]:
    concept = named_concept(name, context)
    if concept is None:
        raise fail(node, f"Unknown reference '{name}' in file — not defined.")
    if not is_constant(concept):
        raise fail(
            node,
            f"'{name}' in file must reference a constant, not {concept.purpose}.",
        )
    assert isinstance(concept.lineage, Function)
    value = concept.lineage.arguments[0]
    if isinstance(value, (list, tuple, ListWrapper)):
        paths = [str(v) for v in value]
    else:
        paths = [str(value)]
    if not paths:
        raise fail(node, f"Constant '{name}' referenced by file is empty.")
    return paths


def _process_file_path(context: RuleContext, ipath: str) -> tuple[str, str, bool]:
    from trilogy.core.models.environment.imports import DictImportResolver

    resolver = context.environment.config.import_resolver
    # Literal-path match in data_files: caller has explicitly registered this
    # path (e.g. a basename for a sandboxed client like duckdb-wasm), so skip
    # working_path resolution and preserve ipath verbatim in the address.
    if isinstance(resolver, DictImportResolver) and ipath in resolver.data_files:
        suffix = "." + ipath.rsplit(".", 1)[-1] if "." in ipath else ""
        return ipath, suffix, True

    is_cloud = ipath.startswith(REMOTE_PREFIXES)
    is_glob = any(c in ipath for c in "*?[")
    if is_cloud:
        base = ipath
        suffix = "." + ipath.rsplit(".", 1)[-1] if "." in ipath else ""
    else:
        path = Path(ipath)
        if path.is_relative_to("."):
            path = Path(context.environment.working_path) / path
        base = str(path.resolve().absolute())
        suffix = path.suffix
    in_resolver = isinstance(resolver, DictImportResolver) and resolver.has_data_file(
        ipath, base
    )
    # Globs cannot be stat'd as a single file; trust the caller. An
    # extensionless program address resolves to its .exe on Windows.
    exists = (
        is_cloud
        or is_glob
        or in_resolver
        or Path(base).exists()
        or (not suffix and sys.platform == "win32" and Path(base + ".exe").exists())
    )
    return base, suffix, exists


# ``path#name``: one source of a program that serves several (``--source``).
_SOURCE_FRAGMENT = re.compile(r"(.+)#([A-Za-z_][A-Za-z0-9_]*)")

_FILE_TYPE_MAP = {
    ".sql": AddressType.SQL,
    ".py": AddressType.PYTHON_SCRIPT,
    ".csv": AddressType.CSV,
    ".tsv": AddressType.TSV,
    ".parquet": AddressType.PARQUET,
    # A program with no extension (or a Windows .exe) is run, like a .py.
    "": AddressType.EXECUTABLE,
    ".exe": AddressType.EXECUTABLE,
}


def _build_file_from_paths(
    node: SyntaxNode, context: RuleContext, paths: list[str]
) -> File:
    processed = [_process_file_path(context, p) for p in paths]
    suffixes = {s for _, s, _ in processed}
    if len(suffixes) != 1:
        raise fail(
            node,
            f"All paths must share the same extension (got {sorted(suffixes)})",
        )
    suffix = next(iter(suffixes))
    addr_type = _FILE_TYPE_MAP.get(suffix)
    if addr_type is None:
        raise fail(node, f"Unsupported file type {suffix}")
    bases = [b for b, _, _ in processed]
    exists = all(e for _, _, e in processed)
    return File(
        path=bases[0],
        write_path=None,
        type=addr_type,
        exists=exists,
        additional_paths=bases[1:] if len(bases) > 1 else [],
    )


def file_node(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> File:
    file = _file(node, context, hydrate)
    file.written = context.source_text[node.start_pos : node.end_pos].strip()
    return file


def _file(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> File:
    children = list(node.children)
    script_args: list[AddressArgument] | None = None
    last = children[-1]
    if isinstance(last, SyntaxNode) and last.kind == SyntaxNodeKind.ADDRESS_ARGUMENTS:
        children.pop()
        script_args = _script_arguments(last, hydrate)
    args = [hydrate(child) for child in children]

    # Array form: file [ `a.parquet`, `b.parquet`, ... ]
    if script_args is not None and isinstance(args[0], (FilePathList, FileConstRef)):
        raise fail(
            node,
            "Program arguments need a literal program path, not a file list or constant",
        )
    if len(args) == 1 and isinstance(args[0], FilePathList):
        if not args[0].paths:
            raise fail(node, "file [...] requires at least one path")
        return _build_file_from_paths(node, context, args[0].paths)

    # Constant reference form: file URLS (a const list or single string)
    if len(args) == 1 and isinstance(args[0], FileConstRef):
        paths = _resolve_const_paths(node, context, args[0].name)
        return _build_file_from_paths(node, context, paths)

    write_path: str | None = None
    source_name: str | None = None
    if len(args) == 2:
        read_path, write_path = str(args[0]), str(args[1])
    else:
        read_path = str(args[0])
        fragment = _SOURCE_FRAGMENT.fullmatch(read_path)
        if fragment:
            read_path, source_name = fragment.group(1), fragment.group(2)

    read_base, suffix, exists = _process_file_path(context, read_path)
    write_base = _process_file_path(context, write_path)[0] if write_path else None

    addr_type = _FILE_TYPE_MAP.get(suffix)
    if addr_type is None:
        raise fail(node, f"Unsupported file type {suffix}")
    if source_name and not addr_type.is_program:
        raise fail(
            node,
            f"`#{source_name}` names a source of a program; "
            f"a {suffix} file has no sources to choose from",
        )
    if script_args is not None and not addr_type.is_program:
        raise fail(node, f"Arguments are passed to a program, not a {suffix} file")
    return File(
        path=read_base,
        write_path=write_base,
        type=addr_type,
        exists=exists,
        source_name=source_name,
        arguments=script_args,
    )


def raw_column_assignment(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> RawColumnExpr:
    args = hydrated_children(node, hydrate)
    return RawColumnExpr(text=str(args[1]))


def datasource_status_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DatasourceState:
    args = hydrated_children(node, hydrate)
    return DatasourceState(str(args[1]).lower())


def datasource_partition_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DatasourcePartitionClause:
    args = hydrated_children(node, hydrate)
    # Resolve to the namespaced reference so the ref matches the datasource's
    # column concepts (which are always fully qualified); an unqualified address
    # never matches and silently drops the partitioning from generated DDL.
    columns = []
    for arg in args[0]:
        resolved = context.concepts.get(arg)
        columns.append(resolved.reference if resolved else ConceptRef(address=arg))
    return DatasourcePartitionClause(columns=columns)


def datasource_storage_arg(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> tuple[str, StorageValue]:
    key, value = hydrated_children(node, hydrate)
    return str(key), value


def datasource_storage_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DatasourceStorage:
    options: dict[str, StorageValue] = {}
    for key, value in hydrated_children(node, hydrate):
        if key in options:
            raise fail(node, f"`storage` sets '{key}' twice")
        options[key] = value
    return DatasourceStorage(options=options)


#: Formats a build writes whole, so the order of its rows is the writer's.
ORDERABLE_TARGETS = {AddressType.PARQUET, AddressType.CSV}


TEMPORAL_LAG_TYPES = {DataType.DATE, DataType.DATETIME, DataType.TIMESTAMP}
NUMERIC_LAG_TYPES = {
    DataType.INTEGER,
    DataType.BIGINT,
    DataType.FLOAT,
    DataType.DOUBLE,
    DataType.NUMBER,
    DataType.NUMERIC,
    DataType.UNIX_SECONDS,
}


def _validate_where_against_columns(
    node: SyntaxNode,
    context: RuleContext,
    name: str,
    where: WhereClause,
    columns: list[ColumnAssignment],
) -> None:
    """A datasource's `where` filters the rows read out of it, so it can only
    read what those rows hold."""
    stored = {col.concept.address for col in columns}
    unresolved = sorted(
        {
            ref.address
            for ref in where.concept_arguments
            if not resolves_from(ref.address, stored, context.concepts.get)
        }
    )
    if unresolved:
        raise fail(
            node,
            f"Datasource '{name}' `where` reads {', '.join(repr(a) for a in unresolved)},"
            " which its columns neither store nor derive row by row. The `where`"
            " filters the rows read out of the datasource: add the column to the"
            " datasource. To filter only the rows a build writes, declare it a"
            " `partial datasource` with a `complete where` instead.",
        )


def _validate_lag_against_columns(
    node: SyntaxNode,
    context: RuleContext,
    lag: FreshnessLag,
    columns: list[ConceptRef],
) -> None:
    """A unit-bearing lag needs a temporal watermark; a bare number needs a
    numeric one. Concepts that don't resolve yet are left to runtime."""
    for ref in columns:
        concept = context.concepts.get(ref.address)
        if concept is None:
            continue
        datatype = concept.datatype.data_type
        if datatype == DataType.UNKNOWN:
            continue
        if lag.unit is not None and datatype not in TEMPORAL_LAG_TYPES:
            raise fail(
                node,
                f"`within {lag.render()}` needs a temporal watermark, but"
                f" '{ref.address}' is {datatype.value}. Drop the unit to express"
                f" the tolerance in the key's own units (e.g. `within {lag.value}`).",
            )
        if lag.unit is None and datatype not in NUMERIC_LAG_TYPES:
            hint = (
                " Add a unit (e.g. `within 5 minutes`)."
                if datatype in TEMPORAL_LAG_TYPES
                else ""
            )
            raise fail(
                node,
                f"`within {lag.value}` needs a numeric watermark, but"
                f" '{ref.address}' is {datatype.value}.{hint}",
            )


def datasource_assert_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DatasourceAssertion:
    from trilogy.core.models.author.conditions import (
        Between,
        Comparison,
        Conditional,
        Parenthetical,
    )
    from trilogy.core.models.author.functions import FunctionCallWrapper
    from trilogy.parsing.v2.rules.function_rules import _expr_to_boolean

    args = hydrated_children(node, hydrate)
    root = args[0]
    # `assert @check(...)`: keep the call so the declaration renders as
    # written; its body is already a boolean.
    if isinstance(root, FunctionCallWrapper) and isinstance(
        root.content, (Comparison, Conditional, Parenthetical, Between)
    ):
        return DatasourceAssertion(condition=root, line_no=node.line)
    return DatasourceAssertion(
        condition=_expr_to_boolean(root, context), line_no=node.line
    )


def _validate_assertions(
    node: SyntaxNode,
    context: RuleContext,
    name: str,
    assertions: list[DatasourceAssertion],
    columns: list[ColumnAssignment],
) -> None:
    """An assertion measures a build of the datasource, so every column it
    reads must be one the build stores, and its shape must split into the
    per-side queries that evaluate it (see core/assertions.py)."""
    stored = {col.concept.address for col in columns}
    for assertion in assertions:
        try:
            plan_assertion(assertion.condition)
        except AssertionSpecError as exc:
            raise fail(node, f"Datasource '{name}' `assert {assertion}`: {exc}")
        unresolved = sorted(
            {
                ref.address
                for ref in assertion.condition.concept_arguments
                if not resolves_from(ref.address, stored, context.concepts.get)
            }
        )
        if unresolved:
            raise fail(
                node,
                f"Datasource '{name}' `assert {assertion}` reads"
                f" {', '.join(repr(a) for a in unresolved)}, which its columns"
                " neither store nor derive row by row. An assertion checks a"
                " build of the datasource, so it can only read what the build"
                " writes: add the column to the datasource.",
            )


def _undefined_hint(
    name: str, address: str, columns: list[ColumnAssignment], context: RuleContext
) -> str:
    leaf = address.rsplit(".", 1)[-1]
    for col in columns:
        if col.alias in (address, leaf):
            return (
                f" '{leaf}' is a column of '{name}'; order by the concept it"
                f" binds, '{col.concept.address}'."
            )
    matches = context.environment.concepts._find_similar_concepts(
        address, extra_keys=[c.address for c in context.concepts.values()]
    )
    return f" Suggestions: {matches}" if matches else ""


def _validate_order_by_defined(
    node: SyntaxNode,
    context: RuleContext,
    name: str,
    order_by: OrderBy,
    columns: list[ColumnAssignment],
) -> None:
    """Bare order identifiers defer undefined names to a placeholder rather than
    raising; a datasource has no later finalize pass to catch them."""
    for ref in order_by.concept_arguments:
        if isinstance(ref, (UndefinedConcept, UndefinedConceptFull)):
            raise fail(
                node,
                f"Datasource '{name}' `order by` references undefined concept"
                f" '{ref.address}'.{_undefined_hint(name, ref.address, columns, context)}",
            )


def _validate_order_by(
    node: SyntaxNode,
    context: RuleContext,
    name: str,
    order_by: OrderBy,
    columns: list[ColumnAssignment],
) -> None:
    """The write sorts the rows it already holds, so each order term must be
    computable from the datasource's own columns."""
    _validate_order_by_defined(node, context, name, order_by, columns)
    stored = {col.concept.address for col in columns}
    unresolved = sorted(
        {
            ref.address
            for ref in order_by.concept_arguments
            if not resolves_from(ref.address, stored, context.concepts.get)
        }
    )
    if unresolved:
        raise fail(
            node,
            f"Datasource '{name}' `order by` reads"
            f" {', '.join(repr(a) for a in unresolved)}, which its columns"
            " neither store nor derive row by row. Rows are sorted as they are"
            " written, so the order can only use what the build writes.",
        )


def datasource_extends_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DatasourceExtends:
    return DatasourceExtends(names=[str(a) for a in hydrated_children(node, hydrate)])


def datasource_lag_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> FreshnessLag:
    args = hydrated_children(node, hydrate)
    value = args[0]
    unit = args[1] if len(args) > 1 else None
    if value < 0:
        raise fail(node, "`within` lag must be non-negative")
    if unit is not None and unit not in LAG_UNIT_SECONDS:
        allowed = ", ".join(u.value for u in LAG_UNIT_SECONDS)
        raise fail(
            node,
            f"`within` cannot use '{unit.value}': it is not a fixed-length unit."
            f" Use one of: {allowed}.",
        )
    return FreshnessLag(value=value, unit=unit)


def datasource_update_trigger_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DatasourceUpdateTriggerClause | DatasourceFreshnessProbeClause:
    args = hydrated_children(node, hydrate)
    trigger_type = DatasourceUpdateTrigger(str(args[0]).lower())
    if isinstance(args[1], str):
        if trigger_type != DatasourceUpdateTrigger.FRESHNESS:
            raise fail(node, "Probe scripts only supported for freshness triggers")
        p = Path(args[1])
        if not p.is_absolute():
            p = (Path(context.environment.working_path) / p).resolve()
        return DatasourceFreshnessProbeClause(path=str(p), written=args[1])
    # Resolve to the namespaced reference where we can — an unqualified address
    # can't be rendered back out. Unresolvable names stay bare, as before.
    columns = []
    for arg in args[1]:
        resolved = context.concepts.get(arg)
        columns.append(resolved.reference if resolved else ConceptRef(address=arg))
    return DatasourceUpdateTriggerClause(trigger_type=trigger_type, columns=columns)


def datasource_refresh_clause(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> DatasourceRefreshScriptClause:
    args = hydrated_children(node, hydrate)
    written = str(args[0])
    p = Path(written)
    if not p.is_absolute():
        p = (Path(context.environment.working_path) / p).resolve()
    return DatasourceRefreshScriptClause(path=str(p), written=written)


@dataclass(frozen=True)
class _DeclaredAs:
    is_root: bool
    is_template: bool
    is_partial: bool


def _declared_as(args: list[Any]) -> tuple[_DeclaredAs, list[Any]]:
    """The `root`, `template` and `partial` keywords, and the rest in order."""
    is_root = False
    is_template = False
    is_partial = False
    filtered: list[Any] = []
    for a in args:
        if isinstance(a, str) and a.lower() == "root":
            is_root = True
        elif isinstance(a, str) and a.lower() == "template":
            is_template = True
        elif isinstance(a, Modifier) and a == Modifier.PARTIAL:
            is_partial = True
        else:
            filtered.append(a)
    return _DeclaredAs(is_root, is_template, is_partial), filtered


def _file_address(val: File) -> Address:
    return Address(
        location=val.path,
        write_location=val.write_path,
        type=val.type,
        exists=val.exists,
        additional_locations=list(val.additional_paths),
        source_name=val.source_name,
        arguments=val.arguments,
        written=val.written,
    )


def _apply_clause(authored: DatasourceTemplate, val: Any) -> None:
    if isinstance(val, list):
        authored.columns = val
    elif isinstance(val, DatasourceExtends):
        authored.extends = val.names
    elif isinstance(val, Address):
        authored.address = val
    elif isinstance(val, Grain):
        authored.grain = val
    elif isinstance(val, WholeGrainWrapper):
        authored.non_partial_for = val.where
    elif isinstance(val, Query):
        authored.address = Address(location=val.text, type=AddressType.QUERY)
    elif isinstance(val, File):
        authored.address = _file_address(val)
    elif isinstance(val, WhereClause):
        authored.where = val
    elif isinstance(val, DatasourceFreshnessProbeClause):
        authored.freshness_probe = val.path
        authored.written_paths[val.path] = val.written
    elif isinstance(val, DatasourceRefreshScriptClause):
        authored.refresh_script = val.path
        authored.written_paths[val.path] = val.written
    elif isinstance(val, DatasourceUpdateTriggerClause):
        if val.trigger_type == DatasourceUpdateTrigger.INCREMENTAL:
            authored.incremental_by = val.columns
        elif val.trigger_type == DatasourceUpdateTrigger.FRESHNESS:
            authored.freshness_by = val.columns
    elif isinstance(val, FreshnessLag):
        authored.allowed_lag = val
    elif isinstance(val, DatasourcePartitionClause):
        authored.partition_by = val.columns
    elif isinstance(val, OrderBy):
        authored.order_by = val
    elif isinstance(val, DatasourceStorage):
        authored.storage = val.options
    elif isinstance(val, DatasourceAssertion):
        authored.assertions.append(val)


def _inline_constants(
    authored: DatasourceTemplate,
    name: str,
    where: WhereClause | None,
    context: RuleContext,
) -> WhereClause | None:
    """`where` with each constant or parameter it reads as its value, so it
    compiles (and pushes down) the way a literal does."""
    if where is None:
        return None
    replacements = []
    for ref in where.concept_arguments:
        concept = context.concepts.get(ref.address)
        if concept is None or not is_constant(concept):
            continue
        assert isinstance(concept.lineage, Function)
        value = concept.lineage.arguments[0]
        if isinstance(value, (*_ARGUMENT_TYPES, ListWrapper)):
            replacements.append((ref.address, value))
    if not replacements:
        return where
    inlined = where.with_reference_replacement(replacements)
    authored.written_filters[(name, str(inlined))] = where
    return inlined


def _authored_template(
    name: str, context: RuleContext, declared: _DeclaredAs, clauses: list[Any]
) -> DatasourceTemplate:
    """The declaration as written, before any template it extends."""
    authored = DatasourceTemplate(
        name=name,
        namespace=context.environment.namespace,
        is_partial=declared.is_partial,
    )
    for val in clauses:
        _apply_clause(authored, val)
    authored.where = _inline_constants(authored, "where", authored.where, context)
    authored.non_partial_for = _inline_constants(
        authored, "complete where", authored.non_partial_for, context
    )
    authored.column_level_partial_addresses = {
        pc.concept.address
        for pc in authored.columns
        if Modifier.PARTIAL in pc.modifiers
    }
    return authored


def _declared_status(clauses: list[Any]) -> DatasourceState:
    return next(
        (v for v in reversed(clauses) if isinstance(v, DatasourceState)),
        DatasourceState.PUBLISHED,
    )


def _composed_template(
    node: SyntaxNode, context: RuleContext, authored: DatasourceTemplate
) -> DatasourceTemplate:
    """`authored` with every template it extends added in, its assertions
    planned."""
    name = authored.name
    if authored.extends:
        bases = [_resolve_base(node, context, b, [name]) for b in authored.extends]
        try:
            composed = compose_datasource(authored, bases)
        except ValueError as exc:
            raise fail(node, f"Datasource '{name}' `storage`: {exc}")
    else:
        composed = authored
    for assertion in composed.assertions:
        try:
            plan_assertion(assertion.condition)
        except AssertionSpecError as exc:
            raise fail(node, f"Datasource '{name}' `assert {assertion}`: {exc}")
    return composed


def _validate_template(
    node: SyntaxNode,
    context: RuleContext,
    declared: _DeclaredAs,
    authored: DatasourceTemplate,
    composed: DatasourceTemplate,
) -> None:
    name = authored.name
    if declared.is_root:
        raise fail(
            node,
            f"Datasource '{name}' cannot be both `root` and `template`: a"
            " template is never read, a root is a source of truth.",
        )
    if authored.address is not None:
        raise fail(
            node,
            f"Template datasource '{name}' names a location; a template is"
            " only ever extended, never read. Drop `template`, or the"
            " address, query or file.",
        )
    if composed.columns:
        _validate_template_columns(node, context, composed)


def _validate_lag(
    node: SyntaxNode,
    context: RuleContext,
    composed: DatasourceTemplate,
    is_root: bool,
) -> None:
    if composed.allowed_lag is None:
        return
    if composed.freshness_probe is not None:
        raise fail(
            node,
            "`within` is not supported for probe-based freshness: a probe"
            " returns a boolean, so there is no lag to measure. Move the"
            " tolerance into the probe script.",
        )
    if is_root:
        raise fail(
            node,
            "`within` is not supported on root datasources: trilogy never"
            " judges a root's freshness, so there is nothing to measure."
            " Declare the tolerance on the datasources that read it.",
        )
    trigger_columns = composed.freshness_by or composed.incremental_by
    if not trigger_columns:
        raise fail(
            node,
            "`within` needs a watermark to measure against: add an"
            " `incremental by` or `freshness by` clause.",
        )
    _validate_lag_against_columns(node, context, composed.allowed_lag, trigger_columns)


def _validate_refresh(
    node: SyntaxNode, composed: DatasourceTemplate, is_root: bool, addr: Address
) -> None:
    if composed.refresh_script is None:
        return
    if not is_root:
        raise fail(
            node,
            "`refresh` is only valid on root datasources; non-roots are refreshed via SQL",
        )
    if composed.freshness_probe is None:
        raise fail(
            node,
            "`refresh` requires a `freshness by '<probe>'` clause to gate when the script runs",
        )
    if addr.type == AddressType.QUERY:
        raise fail(
            node,
            "`refresh` is not supported for query-backed datasources; the refreshable-root mechanism is for data outside trilogy's reach",
        )


def _validate_clauses(
    node: SyntaxNode,
    context: RuleContext,
    composed: DatasourceTemplate,
    addr: Address,
    columns: list[ColumnAssignment],
) -> None:
    """The WHERE, address arguments, assertions, ORDER BY and storage, each
    against the columns bound."""
    name = composed.name
    if composed.where is not None:
        _validate_where_against_columns(node, context, name, composed.where, columns)
    _resolve_address_arguments(node, context, name, addr, columns)
    if composed.assertions:
        _validate_assertions(node, context, name, composed.assertions, columns)
    if composed.order_by is not None:
        if addr.type not in ORDERABLE_TARGETS:
            raise fail(
                node,
                f"Datasource '{name}' `order by` needs a file target trilogy"
                f" writes ({', '.join(sorted(t.value for t in ORDERABLE_TARGETS))}),"
                f" not a {addr.type.value} address.",
            )
        _validate_order_by(node, context, name, composed.order_by, columns)
    try:
        validate_storage(addr, composed.storage)
    except ValueError as exc:
        raise fail(node, f"Datasource '{name}' `storage`: {exc}")


def _stamp_partial(columns: list[ColumnAssignment], is_partial: bool) -> set[str]:
    """The intrinsically partial (`~col`) addresses, then every column stamped
    partial if the table is.

    The two flavors differ in how a covering UNION treats them: a table-level
    stamp can be dropped by a union whose siblings cover the table's
    discriminator; whether a union repairs a `~col` depends on whether its
    coverage extends to the column's universe, which the union builder
    decides."""
    intrinsic = {
        pc.concept.address for pc in columns if Modifier.PARTIAL in pc.modifiers
    }
    if is_partial:
        for pc in columns:
            if Modifier.PARTIAL not in pc.modifiers:
                pc.modifiers.append(Modifier.PARTIAL)
    return intrinsic


def _validate_partial_clauses(
    node: SyntaxNode, composed: DatasourceTemplate, intrinsic: set[str]
) -> None:
    name = composed.name
    if (
        composed.non_partial_for is not None
        and not composed.is_partial
        and not intrinsic
    ):
        raise fail(
            node,
            f"Datasource '{name}' has a `complete where` clause but is neither a "
            "`partial datasource` nor declares any partial (`~`) columns, so the "
            "clause has no effect. Mark the partial key(s) with `~`, declare it a "
            "`partial datasource`, or remove the `complete where` clause.",
        )
    if composed.assertions and composed.is_partial and composed.non_partial_for is None:
        raise fail(
            node,
            f"Datasource '{name}' is partial but has no `complete where` clause, so"
            " its `assert` checks have no population to run over. Add a"
            " `complete where` clause naming the rows this datasource holds.",
        )


def datasource_node(
    node: SyntaxNode,
    context: RuleContext,
    hydrate: HydrateFunction,
) -> Datasource | DatasourceTemplate:
    declared, filtered = _declared_as(hydrated_children(node, hydrate))
    name = filtered[0]
    authored = _authored_template(name, context, declared, filtered[1:])
    composed = _composed_template(node, context, authored)
    if declared.is_template:
        _validate_template(node, context, declared, authored, composed)
        return authored
    if composed.address is None:
        raise fail(
            node,
            f"Datasource '{name}' names no address, query or file. Declare it"
            " `template datasource` if it is only meant to be extended.",
        )
    extends = authored.extends
    columns = (
        [copy.deepcopy(c) for c in composed.columns] if extends else authored.columns
    )
    addr = copy.copy(composed.address)
    _validate_lag(node, context, composed, declared.is_root)
    _validate_refresh(node, composed, declared.is_root, addr)
    _validate_clauses(node, context, composed, addr, columns)
    ds_status = _declared_status(filtered[1:])
    if addr.is_file and not addr.exists:
        ds_status = DatasourceState.UNPOPULATED
    if addr.is_file and composed.partition_by:
        addr.partition_columns = [
            c.address.split(".")[-1] for c in composed.partition_by
        ]
    intrinsic = _stamp_partial(columns, composed.is_partial)
    _validate_partial_clauses(node, composed, intrinsic)
    datasource = Datasource(
        name=name,
        columns=columns,
        grain=composed.grain,  # type: ignore
        address=addr,
        namespace=context.environment.namespace,
        where=composed.where,
        non_partial_for=composed.non_partial_for,
        status=ds_status,
        incremental_by=composed.incremental_by,
        partition_by=composed.partition_by,
        freshness_by=composed.freshness_by,
        freshness_probe=composed.freshness_probe,
        refresh_script=composed.refresh_script,
        allowed_lag=composed.allowed_lag,
        order_by=composed.order_by,
        storage=composed.storage,
        assertions=composed.assertions,
        extends=extends,
        authored=authored if extends else None,
        written_paths=authored.written_paths,
        written_filters=authored.written_filters,
        is_root=declared.is_root,
        is_partial=composed.is_partial,
        column_level_partial_addresses=intrinsic,
    )
    datasource.metadata.line_no = node.line
    return datasource


def _resolve_base(
    node: SyntaxNode, context: RuleContext, name: str, chain: list[str]
) -> DatasourceTemplate:
    """The composed parts of an extended datasource, following its own
    `extends` first."""
    if name in chain:
        raise fail(node, f"Datasource '{chain[0]}' extends itself through {name}")
    base = context.environment.datasource_base(name)
    if base is None:
        raise fail(
            node,
            f"Datasource '{chain[0]}' extends '{name}', which is not a datasource"
            " declared or imported here.",
        )
    if not base.extends:
        return base
    bases = [_resolve_base(node, context, b, [*chain, name]) for b in base.extends]
    try:
        return compose_datasource(base, bases)
    except ValueError as exc:
        raise fail(node, f"Datasource '{name}' `storage`: {exc}")


def _validate_template_columns(
    node: SyntaxNode, context: RuleContext, template: DatasourceTemplate
) -> None:
    if template.where is not None:
        _validate_where_against_columns(
            node, context, template.name, template.where, template.columns
        )
    if template.assertions:
        _validate_assertions(
            node, context, template.name, template.assertions, template.columns
        )
    if template.order_by is not None:
        _validate_order_by(
            node, context, template.name, template.order_by, template.columns
        )


DATASOURCE_NODE_HYDRATORS: dict[SyntaxNodeKind, NodeHydrator] = {
    SyntaxNodeKind.PROPERTIES_DECLARATION: properties_declaration,
    SyntaxNodeKind.INLINE_PROPERTY: inline_property,
    SyntaxNodeKind.INLINE_PROPERTY_LIST: inline_property_list,
    SyntaxNodeKind.PROP_IDENT_LIST: prop_ident_list,
    SyntaxNodeKind.CONCEPT_ASSIGNMENT: concept_assignment,
    SyntaxNodeKind.COLUMN_ASSIGNMENT: column_assignment,
    SyntaxNodeKind.COLUMN_ASSIGNMENT_LIST: column_assignment_list,
    SyntaxNodeKind.COLUMN_LIST: column_list,
    SyntaxNodeKind.GRAIN_CLAUSE: grain_clause,
    SyntaxNodeKind.ADDRESS: address_node,
    SyntaxNodeKind.QUERY: query_node,
    SyntaxNodeKind.FILE: file_node,
    SyntaxNodeKind.FILE_PATH_LIST: file_path_list_node,
    SyntaxNodeKind.FILE_CONST_REF: file_const_ref_node,
    SyntaxNodeKind.DATASOURCE: datasource_node,
    SyntaxNodeKind.WHOLE_GRAIN_CLAUSE: whole_grain_clause,
    SyntaxNodeKind.RAW_COLUMN_ASSIGNMENT: raw_column_assignment,
    SyntaxNodeKind.DATASOURCE_STATUS_CLAUSE: datasource_status_clause,
    SyntaxNodeKind.DATASOURCE_PARTITION_CLAUSE: datasource_partition_clause,
    SyntaxNodeKind.DATASOURCE_STORAGE_CLAUSE: datasource_storage_clause,
    SyntaxNodeKind.DATASOURCE_STORAGE_ARG: datasource_storage_arg,
    SyntaxNodeKind.DATASOURCE_UPDATE_TRIGGER_CLAUSE: datasource_update_trigger_clause,
    SyntaxNodeKind.DATASOURCE_REFRESH_CLAUSE: datasource_refresh_clause,
    SyntaxNodeKind.DATASOURCE_LAG_CLAUSE: datasource_lag_clause,
    SyntaxNodeKind.DATASOURCE_ASSERT_CLAUSE: datasource_assert_clause,
    SyntaxNodeKind.DATASOURCE_EXTENDS_CLAUSE: datasource_extends_clause,
}
