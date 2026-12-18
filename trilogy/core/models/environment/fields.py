"""An environment's fields."""

from __future__ import annotations

import os
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import JoinType
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.author.custom import CustomFunctionFactory, CustomType
from trilogy.core.models.author.lineage import MultiSelectLineage, SelectLineage
from trilogy.core.models.datasource.datasource import EnvironmentDatasourceDict
from trilogy.core.models.datasource.template import DatasourceTemplate
from trilogy.core.models.environment.cache import get_version
from trilogy.core.models.environment.concepts import EnvironmentConceptDict
from trilogy.core.models.environment.identity import DuplicateOrigin
from trilogy.core.models.environment.imports import (
    EnvironmentConfig,
    Import,
    ImportedSymbols,
)

if TYPE_CHECKING:
    from trilogy.core.domain_graph import DomainGraph


@dataclass
class EnvironmentFields:
    """An environment's fields. `Environment` is the one class over them."""

    concepts: EnvironmentConceptDict = field(default_factory=EnvironmentConceptDict)
    datasources: EnvironmentDatasourceDict = field(
        default_factory=EnvironmentDatasourceDict
    )
    functions: dict[str, CustomFunctionFactory] = field(default_factory=dict)
    data_types: dict[str, CustomType] = field(default_factory=dict)
    named_statements: dict[str, SelectLineage | MultiSelectLineage] = field(
        default_factory=dict
    )
    # Address-less datasource declarations, reusable through `extends`. Never
    # planned over, which is why they are not in ``datasources``.
    datasource_templates: dict[str, DatasourceTemplate] = field(default_factory=dict)
    imports: defaultdict[str, list[Import]] = field(
        default_factory=lambda: defaultdict(list)
    )
    # namespace (import alias, including nested dotted forms like
    # `billing_customer.first_sales_date`) -> the source file it was parsed
    # from. `imports` only retains TOP-LEVEL imports because `add_import`
    # flattens a sub-environment's concepts up without its import records;
    # this map preserves the full lineage so consumers (e.g. `explore`'s
    # conformed-dimension dedup) can tell that two role-played namespaces came
    # from the same file. Kept separate from `imports` so renderer logic that
    # keys on `concept.namespace in imports` is unaffected.
    namespace_source: dict[str, Path] = field(default_factory=dict)
    # Symbols merged in by `add_import` rather than declared locally. See
    # ImportedSymbols; consumed by the environment renderer.
    imported: ImportedSymbols = field(default_factory=ImportedSymbols)
    namespace: str = DEFAULT_NAMESPACE
    working_path: str | Path = field(default_factory=os.getcwd)
    # Fallback roots for import resolution: an import that does not resolve
    # under working_path is tried against each of these in order. Set from
    # trilogy.toml `import_paths` so a script can import a model that lives
    # outside its own directory.
    import_paths: list[Path] = field(default_factory=list)
    config: EnvironmentConfig = field(default_factory=EnvironmentConfig)
    version: str = field(default_factory=get_version)
    cte_name_map: dict[str, str] = field(default_factory=dict)
    alias_origin_lookup: dict[str, Concept] = field(default_factory=dict)
    # Global `merge` statements as build-time join pairs. These are evaluated
    # alongside query-scoped joins by Factory.scoped_merge_map instead of
    # rewriting the author environment during parse.
    merges: list[tuple[str, str, JoinType]] = field(default_factory=list)
    # TODO: support freezing environments to avoid mutation
    frozen: bool = False
    env_file_path: Path | str | None = None
    # The entrypoint file being parsed into this environment, for the span of
    # that parse. ``env_file_path`` names an imported file for its whole life;
    # an entrypoint environment outlives any one file, so its declarations are
    # attributed per parse instead. See ``Datasource.declared_in``.
    declaring_file: Path | str | None = None
    parameters: dict[str, Any] = field(default_factory=dict)
    # (content stamp, rows) for binding_fds.
    _binding_fds: (
        tuple[tuple[int, int], tuple[tuple[frozenset[str], frozenset[str]], ...]] | None
    ) = None
    # determinants -> closure under `binding_fds`; reset with it.
    _binding_closures: dict[frozenset[str], frozenset[str]] = field(
        default_factory=dict
    )
    # (len(merges) it covers, declared-edge graph over them): the merge lint's
    # base graph, extended per accepted merge instead of rebuilt per check.
    _merge_lint_graph: tuple[int, DomainGraph] | None = None
    _origin: DuplicateOrigin | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        # the generated `__init__` calls this only if the dataclass defines
        # it; `EnvironmentDefinitions` overrides it
        pass
