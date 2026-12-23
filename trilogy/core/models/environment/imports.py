"""An environment's imports: the import record, the symbols an import
merged in, a source environment projected under an alias, and the
resolvers and config that find an imported file."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from trilogy.core.constants import INTERNAL_NAMESPACE, WORKING_PATH_CONCEPT
from trilogy.core.enums import JoinType
from trilogy.core.models.author.concept import (
    Concept,
    UndefinedConceptFull,
    address_with_namespace,
)
from trilogy.core.models.author.custom import CustomFunctionFactory, CustomType
from trilogy.core.models.core import StructType
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.datasource.template import DatasourceTemplate

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


@dataclass
class Import:
    alias: str
    path: Path
    input_path: Path | None = (
        None  # filepath where the text came from (path is the import path, but may be resolved from a dictionary for some resolvers)
    )
    # explicit concept filter: only these names are public when imported
    concepts: list[str] | None = None
    # same-line trailing comment on the `import ... as ...;` statement, e.g.
    # `import customer_demographic as customer_demographic; # demographics at POS`.
    # Surfaced under the namespace header in `trilogy explore` to disambiguate
    # otherwise-identical-looking imports (sale-time vs customer-current, etc.).
    description: str | None = None
    # Count of leading "." tokens in the source (`..store_sales` -> 2). `path`
    # holds only the dotted module name, so rendering the import back without
    # this resolves it against the wrong directory.
    leading_dots: int = 0


@dataclass
class ImportedSymbols:
    """What ``import`` statements contributed, as opposed to what this file declared.

    A bare ``import x;`` merges into the default namespace, so its symbols are
    otherwise indistinguishable from the importer's own — ``namespace_source``
    only separates *aliased* imports. Rendering an environment back to source
    needs the distinction: an imported symbol is represented by its import line,
    and re-declaring it alongside that line is a duplicate declaration.
    """

    concepts: set[str] = field(default_factory=set)
    datasources: set[str] = field(default_factory=set)
    functions: set[str] = field(default_factory=set)
    data_types: set[str] = field(default_factory=set)
    merges: set[tuple[str, str, JoinType]] = field(default_factory=set)
    # address -> structural signatures of declarations an import replaced. A
    # module reached again through another import edge must not replay them:
    # otherwise which declaration wins depends on import order.
    superseded: dict[str, set[tuple]] = field(default_factory=dict)

    def duplicate(self) -> ImportedSymbols:
        return ImportedSymbols(
            concepts=set(self.concepts),
            datasources=set(self.datasources),
            functions=set(self.functions),
            data_types=set(self.data_types),
            merges=set(self.merges),
            superseded={k: set(v) for k, v in self.superseded.items()},
        )

    def absorb_superseded(self, other: ImportedSymbols) -> None:
        for address, signatures in other.superseded.items():
            self.superseded.setdefault(address, set()).update(signatures)


@dataclass
class NamespaceProjection:
    """Everything `import <source> as <alias>` contributes to an importer.

    A pure function of (source environment, alias): `with_namespace(alias)`
    rewrites the addresses *inside* every concept and datasource, so aliased
    imports cannot share the source's objects the way bare imports do. Copying
    that per import edge is the parse floor — over the TPC corpus, 143 aliased
    edges resolve to 17 distinct (source env, alias) pairs. Callers holding a
    validated-unchanged source env therefore cache this and hand it to
    ``Environment.add_import``; see ``parsing/v2/import_service.py``.

    Concept entries are ``(source_key, source_name, target_key, namespaced,
    hidden)`` — the source key and name are kept because an import's explicit
    concept filter is written against the un-namespaced names.
    """

    concepts: list[tuple[str, str, str, Concept, bool]]
    datasources: list[Datasource]
    datasource_templates: list[DatasourceTemplate]
    alias_origins: list[tuple[str, Concept]]
    merges: list[tuple[str, str, JoinType]]
    functions: list[tuple[str, CustomFunctionFactory]]
    data_types: list[tuple[str, CustomType]]
    namespace_sources: list[tuple[str, Path]]
    # Precomputed form of the per-concept merge loop, for the case where every
    # target key is absent from the importer: exactly the writes
    # ``_merge_imported_concept`` would make, as one dict to ``update`` with and
    # one set to union into ``hidden``. See ``Environment.add_import``.
    bulk_concepts: dict[str, Concept]
    bulk_hidden: set[str]
    # False when the per-concept loop is not reducible to those two writes:
    # a struct concept (``generate_related_concepts`` derives further concepts,
    # order-sensitively) or a key written twice with different objects (the
    # loop's durable-signature dedup decides which survives, a dict does not).
    bulk_safe: bool

    def integrity(self) -> tuple:
        """Cheap stamp over the mutable surface a previous importer could have
        written through. Shared datasources are edited in place by warehouse
        metadata sync, persist status flips, `env` address prefixing, and
        bound-source invalidation; a cached projection whose stamp moved is no
        longer the pure product of the source env and must be rebuilt."""
        return tuple(
            (d.identifier, d.status.value, len(d.columns), str(d.address))
            for d in self.datasources
        )


def build_namespace_projection(source: Environment, alias: str) -> NamespaceProjection:
    concepts: list[tuple[str, str, str, Concept, bool]] = []
    bulk_concepts: dict[str, Concept] = {}
    bulk_hidden: set[str] = set()
    bulk_safe = True
    hidden = source.concepts.hidden
    bound = {c.address for d in source.datasources.values() for c in d.concepts}
    # Self-import merge targets are deferred until their role is materialized.
    # Copying an unbound target and its merge creates a phantom nested role.
    unbound_placeholders = {
        k
        for k, c in source.concepts.all_items()
        if isinstance(c, UndefinedConceptFull) and c.address not in bound
    }
    for k, concept in source.concepts.all_items():
        if k in unbound_placeholders:
            continue
        if INTERNAL_NAMESPACE in concept.namespace:
            continue
        # don't overwrite working path
        if concept.name == WORKING_PATH_CONCEPT:
            continue
        target_k = address_with_namespace(k, alias)
        namespaced = concept.with_namespace(alias)
        is_hidden = k in hidden
        concepts.append((k, concept.name, target_k, namespaced, is_hidden))
        if isinstance(namespaced.datatype, StructType):
            bulk_safe = False
        for target in (namespaced.address, target_k):
            prior = bulk_concepts.get(target)
            if prior is not None and prior is not namespaced:
                bulk_safe = False
            bulk_concepts[target] = namespaced
        if is_hidden:
            bulk_hidden.add(target_k)
        if namespaced.metadata and namespaced.metadata.hidden:
            bulk_hidden.add(namespaced.address)
    return NamespaceProjection(
        concepts=concepts,
        bulk_concepts=bulk_concepts,
        bulk_hidden=bulk_hidden,
        bulk_safe=bulk_safe,
        # list() on the source dicts tolerates self-import: `source is self`
        # means these iterate a dict the merge is about to write.
        datasources=[
            d.with_namespace(alias) for _, d in list(source.datasources.items())
        ],
        datasource_templates=[
            t.with_namespace(alias)
            for _, t in list(source.datasource_templates.items())
        ],
        alias_origins=[
            (address_with_namespace(k, alias), v.with_namespace(alias))
            for k, v in list(source.alias_origin_lookup.items())
        ],
        merges=[
            (
                address_with_namespace(s_addr, alias),
                address_with_namespace(t_addr, alias),
                jt,
            )
            for s_addr, t_addr, jt in list(source.merges)
            if s_addr not in unbound_placeholders and t_addr not in unbound_placeholders
        ],
        functions=[
            (address_with_namespace(k, alias), f.with_namespace(alias))
            for k, f in list(source.functions.items())
        ],
        data_types=[
            (address_with_namespace(k, alias), t.with_namespace(alias))
            for k, t in list(source.data_types.items())
        ],
        namespace_sources=[
            (address_with_namespace(ns, alias), path)
            for ns, path in list(source.namespace_source.items())
        ],
    )


@dataclass
class BaseImportResolver:
    pass


@dataclass
class FileSystemImportResolver(BaseImportResolver):
    pass


@dataclass
class DictImportResolver(BaseImportResolver):
    content: dict[str, str] = field(default_factory=dict)
    # Virtual data files (csv, parquet, ...) keyed by the path as written in
    # trilogy source or the resolved absolute form. A datasource that points at
    # a key in this map is treated as published even when there is no real file
    # on disk — useful for server / sandboxed environments.
    data_files: dict[str, bytes] = field(default_factory=dict)
    # Dotted directory of the file whose imports this resolver serves: "" at
    # the top level, "nest." inside `nest.child`. An import resolves under it
    # first and then as an absolute address, the way a filesystem import tries
    # the importing file's directory before `import_paths`.
    prefix: str = ""

    def resolve(self, address: str) -> str | None:
        """Canonical `content` key for an import address, or None."""
        relative = self.prefix + address
        if relative in self.content:
            return relative
        if address in self.content:
            return address
        return None

    def has_data_file(self, *paths: str) -> bool:
        return any(p in self.data_files for p in paths)


@dataclass
class EnvironmentConfig:
    allow_duplicate_declaration: bool = True
    # bind a parameter with no value to a stand-in, to read a script not run it
    placeholder_parameters: bool = False
    import_resolver: BaseImportResolver = field(
        default_factory=FileSystemImportResolver
    )

    def copy_for_root(self, root: str | None) -> EnvironmentConfig:
        """Config for parsing an imported file; `root` is the file's canonical
        dotted directory (or None at the top level)."""
        new = copy.deepcopy(self)
        if isinstance(new.import_resolver, DictImportResolver):
            new.import_resolver.prefix = f"{root}." if root else ""
        return new
