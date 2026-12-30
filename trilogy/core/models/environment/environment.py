from __future__ import annotations

import copy
from collections import defaultdict
from pathlib import Path
from typing import TYPE_CHECKING, Any
from weakref import ref

from trilogy.constants import DEFAULT_NAMESPACE, ENV_CACHE_NAME, Parsing
from trilogy.core.enums import Derivation, JoinType
from trilogy.core.exceptions import FrozenEnvironmentException
from trilogy.core.models.author.concept import Concept, UndefinedConcept
from trilogy.core.models.author.custom import CustomFunctionFactory
from trilogy.core.models.datasource.datasource import EnvironmentDatasourceDict
from trilogy.core.models.environment.cache import (
    _concept_adapter,
    _custom_type_adapter,
    _datasource_adapter,
    get_version,
)
from trilogy.core.models.environment.concepts import EnvironmentConceptDict
from trilogy.core.models.environment.identity import (
    DuplicateOrigin,
    concept_state,
    concept_structural_signature,
    edited_concepts,
    source_state,
)
from trilogy.core.models.environment.importing import EnvironmentImports
from trilogy.core.models.environment.imports import EnvironmentConfig, Import
from trilogy.utility import safe_open

if TYPE_CHECKING:
    from trilogy.parsing.helpers import Meta


class Environment(EnvironmentImports):

    def _materialize_factory(
        self,
        local_concepts: dict | None,
        pseudonym_map: dict[str, set[str]] | None,
        grain_build_cache: dict | None,
        canonical_build_cache: dict | None,
        datasource_build_cache: dict | None,
        scoped_joins: list[tuple[str, str, JoinType]] | None,
        multi_select_build_cache: dict | None = None,
    ):
        """The exact factory `materialize_for_select` builds (env merges folded
        into the scoped joins) — one construction for the full, baseline and
        delta materializations so the three cannot diverge."""
        from trilogy.core.models.build.factory.factory import Factory

        return Factory(
            self,
            local_concepts=local_concepts,
            pseudonym_map=pseudonym_map,
            grain_build_cache=grain_build_cache,
            canonical_build_cache=canonical_build_cache,
            datasource_build_cache=datasource_build_cache,
            scoped_joins=list(self.materialize_join_key(scoped_joins)),
            multi_select_build_cache=multi_select_build_cache,
        )

    def origin_changes(self) -> tuple[Environment, set[str]] | None:
        """The environment this was duplicated from and the concept addresses
        rebound, removed or edited here since, while the parent holds what it
        held then and nothing but concepts moved here."""
        origin = self._origin
        if origin is None:
            return None
        parent = origin.parent()
        if (
            parent is None
            or parent.build_stamp() != origin.parent_stamp
            or self.build_stamp()[1:] != origin.stamp_tail
            or tuple(self.merges) != origin.merges
            or tuple(parent.merges) != origin.merges
            or not concept_state(parent.concepts.data.values()).same(
                origin.parent_concepts
            )
            or not source_state(parent.datasources.values()).same(origin.parent_sources)
            or not source_state(self.datasources.values()).same(origin.source_state)
        ):
            return None
        held = self.concepts.data
        edited = edited_concepts(concept_state(origin.concepts), origin.concept_state)
        return parent, {
            key
            for i, (key, then) in enumerate(zip(parent.concepts.data, origin.concepts))
            if held.get(key) is not then or i in edited
        }

    def duplicate(self):
        new = self._duplicate()
        concepts = tuple(new.concepts.data.values())
        new._origin = DuplicateOrigin(
            parent=ref(self),
            parent_stamp=self.build_stamp(),
            parent_concepts=concept_state(self.concepts.data.values()),
            parent_sources=source_state(self.datasources.values()),
            concepts=concepts,
            concept_state=concept_state(concepts),
            source_state=source_state(new.datasources.values()),
            stamp_tail=new.build_stamp()[1:],
            merges=tuple(new.merges),
        )
        return new

    def _duplicate(self):
        memo: dict[int, Any] = {}
        return Environment(
            datasources=self.datasources.duplicate(memo),
            concepts=self.concepts.duplicate(memo),
            functions=dict(self.functions),
            data_types=dict(self.data_types),
            datasource_templates=dict(self.datasource_templates),
            imports=defaultdict(list, self.imports),
            namespace_source=dict(self.namespace_source),
            imported=self.imported.duplicate(),
            namespace=self.namespace,
            working_path=self.working_path,
            import_paths=list(self.import_paths),
            config=copy.deepcopy(self.config),
            version=self.version,
            cte_name_map=dict(self.cte_name_map),
            alias_origin_lookup={
                k: copy.deepcopy(v, memo) for k, v in self.alias_origin_lookup.items()
            },
            merges=list(self.merges),
            env_file_path=self.env_file_path,
        )

    @classmethod
    def from_file(cls, path: str | Path) -> Environment:
        if isinstance(path, str):
            path = Path(path)
        with safe_open(path) as f:
            read = f.read()
        return Environment(working_path=path.parent, env_file_path=path).parse(read)[0]

    @classmethod
    def from_string(
        cls, input: str, config: EnvironmentConfig | None = None
    ) -> Environment:
        config = config or EnvironmentConfig()
        return Environment(config=config).parse(input)[0]

    @classmethod
    def from_cache(cls, path) -> Environment | None:
        import json

        data = json.loads(Path(path).read_text())
        if data.get("version") != get_version():
            return None
        concepts = EnvironmentConceptDict()
        for k, v in data.get("concepts", {}).items():
            concepts[k] = _concept_adapter().validate_python(v)
        datasources = EnvironmentDatasourceDict()
        for k, v in data.get("datasources", {}).items():
            datasources[k] = _datasource_adapter().validate_python(v)
        return cls(
            concepts=concepts,
            datasources=datasources,
            functions={
                k: CustomFunctionFactory.from_dict(v)
                for k, v in data.get("functions", {}).items()
            },
            data_types={
                k: _custom_type_adapter().validate_python(v)
                for k, v in data.get("data_types", {}).items()
            },
            alias_origin_lookup={
                k: _concept_adapter().validate_python(v)
                for k, v in data.get("alias_origin_lookup", {}).items()
            },
            merges=[
                (source, target, JoinType(join_type))
                for source, target, join_type in data.get("merges", [])
            ],
            namespace=data.get("namespace", DEFAULT_NAMESPACE),
            version=data["version"],
            cte_name_map=data.get("cte_name_map", {}),
            env_file_path=data.get("env_file_path"),
        )

    def to_dict(self) -> dict:
        return {
            "version": self.version,
            "namespace": self.namespace,
            "cte_name_map": self.cte_name_map,
            "env_file_path": str(self.env_file_path) if self.env_file_path else None,
            "concepts": {
                k: _concept_adapter().dump_python(v, mode="json")
                for k, v in self.concepts.items()
            },
            "datasources": {
                k: _datasource_adapter().dump_python(v, mode="json")
                for k, v in self.datasources.items()
            },
            "functions": {k: v.to_dict() for k, v in self.functions.items()},
            "data_types": {
                k: _custom_type_adapter().dump_python(v, mode="json")
                for k, v in self.data_types.items()
            },
            "alias_origin_lookup": {
                k: _concept_adapter().dump_python(v, mode="json")
                for k, v in self.alias_origin_lookup.items()
            },
            "merges": [
                (source, target, join_type.value)
                for source, target, join_type in self.merges
            ],
        }

    def to_cache(self, path: str | Path | None = None) -> Path:
        import json

        if not path:
            ppath = Path(self.working_path) / ENV_CACHE_NAME
        else:
            ppath = Path(path)
        ppath.write_text(json.dumps(self.to_dict()))
        return ppath

    def add_file_import(
        self, path: str | Path, alias: str, env: Environment | None = None
    ):
        if self.frozen:
            raise ValueError("Environment is frozen, cannot add imports")
        from trilogy.parser import parse_text

        if isinstance(path, str):
            if path.endswith(".preql"):
                path = path.rsplit(".", 1)[0]
            parts = [path] if "." not in path else path.split(".")
            target = Path(self.working_path, *parts).with_suffix(".preql")
            if not target.exists():
                for root in self.import_paths:
                    candidate = Path(root, *parts).with_suffix(".preql")
                    if candidate.exists():
                        target = candidate
                        break
        else:
            target = path
        if not env:
            try:
                with safe_open(target) as f:
                    text = f.read()
                nenv = Environment(
                    working_path=target.parent, import_paths=list(self.import_paths)
                )
                nenv.concepts.fail_on_missing = False
                nenv, _ = parse_text(text, environment=nenv, root=target.parent)
            except Exception as e:
                raise ImportError(
                    f"Unable to import file {target.parent}, parsing error: {e}"
                )
            env = nenv
        imps = Import(alias=alias, path=target)
        self.add_import(alias, source=env, imp_stm=imps)
        return imps

    def parse(
        self,
        input: str,
        namespace: str | None = None,
        persist: bool = False,
        parse_config: Parsing | None = None,
    ) -> tuple[Environment, list]:
        from trilogy.core.query_persist import process_persist
        from trilogy.core.statements.author import (
            MultiSelectStatement,
            PersistStatement,
            SelectStatement,
            ShowStatement,
        )
        from trilogy.parser import parse_text

        if namespace:
            new = Environment()
            _, queries = new.parse(input, parse_config=parse_config)
            self.add_import(namespace, new)
            return self, queries
        _, queries = parse_text(input, self, parse_config=parse_config)
        generatable = [
            x
            for x in queries
            if isinstance(
                x,
                (
                    SelectStatement,
                    PersistStatement,
                    MultiSelectStatement,
                    ShowStatement,
                ),
            )
        ]
        while generatable:
            t = generatable.pop(0)
            if isinstance(t, PersistStatement) and persist:
                processed = process_persist(self, t)
                self.add_datasource(processed.datasource)
        return self, queries

    def add_concept(
        self,
        concept: Concept,
        meta: Meta | None = None,
        force: bool = False,
    ):

        if self.frozen:
            raise FrozenEnvironmentException(
                "Environment is frozen, cannot add concepts"
            )
        if not force:
            existing = self.validate_concept(concept, meta=meta)
            if existing:
                concept = existing

        # Identical redeclaration (a script re-parsed against a persistent
        # environment): keep the durable object so no effective write occurs
        # and content_version-stamped caches survive. Signature, not `==` —
        # Concept.__eq__ ignores lineage. Rowset/multiselect concepts are
        # exempt: their lineage embeds the statement's SelectLineage OBJECT,
        # which planning matches by identity against named_statements — a
        # re-parse must replace both together or the rowset can't be wired.
        durable = self.concepts.data.get(concept.address)
        if durable is not None and (
            durable is concept
            or (
                not isinstance(durable, UndefinedConcept)
                and concept.derivation
                not in (Derivation.ROWSET, Derivation.MULTISELECT)
                and concept_structural_signature(durable)
                == concept_structural_signature(concept)
            )
        ):
            concept = durable
        else:
            self.concepts[concept.address] = concept
        # `--`-prefixed declarations stay queryable but are omitted from public
        # listings (explore/agent metadata); route into the existing hidden set.
        if concept.metadata and concept.metadata.hidden:
            self.concepts.hidden.add(concept.address)

        from trilogy.core.environment_helpers import generate_related_concepts

        generate_related_concepts(concept, self, meta=meta)

        return concept

    def remove_concept(
        self,
        concept: Concept | str,
    ) -> bool:
        if self.frozen:
            raise FrozenEnvironmentException(
                "Environment is frozen, cannot remove concepts"
            )
        if isinstance(concept, Concept):
            address = concept.address
            c_instance = concept
        else:
            address = concept
            c_instance_check = self.concepts.get(address)
            if not c_instance_check:
                return False
            c_instance = c_instance_check
        from trilogy.core.environment_helpers import remove_related_concepts

        remove_related_concepts(c_instance, self)
        if address in self.concepts:
            del self.concepts[address]
            return True
        if address in self.alias_origin_lookup:
            del self.alias_origin_lookup[address]

        return False

    # LSP/Editor introspection helpers
