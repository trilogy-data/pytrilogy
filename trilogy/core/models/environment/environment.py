from __future__ import annotations

import copy
import os
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self
from weakref import ref

from trilogy.constants import DEFAULT_NAMESPACE, ENV_CACHE_NAME, logger
from trilogy.core.constants import (
    INTERNAL_NAMESPACE,
    WORKING_PATH_CONCEPT,
    rowset_alias_prefix,
)
from trilogy.core.domain_minting import derived_key_inputs
from trilogy.core.enums import (
    ConceptSource,
    Derivation,
    FunctionType,
    Granularity,
    JoinType,
    Modifier,
    Purpose,
)
from trilogy.core.exceptions import FrozenEnvironmentException, InvalidSyntaxException
from trilogy.core.models.author.concept import Concept, ConceptArgs, UndefinedConcept
from trilogy.core.models.author.custom import CustomFunctionFactory, CustomType
from trilogy.core.models.author.functions import Function
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
)
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource import (
    Datasource,
    DatasourceTemplate,
    EnvironmentDatasourceDict,
)
from trilogy.core.models.environment.cache import (
    _concept_adapter,
    _custom_type_adapter,
    _datasource_adapter,
    get_version,
)
from trilogy.core.models.environment.concepts import EnvironmentConceptDict
from trilogy.core.models.environment.identity import (
    DuplicateOrigin,
    _concept_state,
    _model_state,
    _same_model,
    _same_state,
    _source_state,
    concept_structural_signature,
    datasource_structural_signature,
)
from trilogy.core.models.environment.imports import (
    EnvironmentConfig,
    Import,
    ImportedSymbols,
    build_namespace_projection,
)
from trilogy.utility import safe_open

if TYPE_CHECKING:
    from trilogy.core.domain_graph import DomainGraph
    from trilogy.core.models.build.concept import BuildConcept
    from trilogy.core.models.build.environment import BuildEnvironment
    from trilogy.parsing.helpers import Meta
if TYPE_CHECKING:
    from trilogy.core.models.environment.imports import NamespaceProjection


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


class Environment(EnvironmentFields):
    def freeze(self):
        self.frozen = True

    def thaw(self):
        self.frozen = False

    def set_parameters(self, **kwargs) -> Self:

        self.parameters.update(kwargs)
        return self

    def binding_fds(self) -> tuple[tuple[frozenset[str], frozenset[str]], ...]:
        """(determinants, bound) per datasource: a table binding columns at
        its grain declares each a function of its rows, the foreign key on a
        fact table included. An arm is unique on its grain only among its own
        rows, so its determinants add the discriminator it binds
        (`Stack.unbound_arm_repeats_grain`). Every table contributes its own
        dependency; none overwrites another's."""
        stamp = (self.datasources.content_version, self.concepts.content_version)
        if self._binding_fds is not None and self._binding_fds[0] == stamp:
            return self._binding_fds[1]
        self._binding_closures = {}
        out: list[tuple[frozenset[str], frozenset[str]]] = []
        for datasource in self.datasources.values():
            grain = datasource.grain
            if not grain or not grain.components:
                continue
            bound = frozenset(c.concept.address for c in datasource.columns)
            arm = (
                frozenset(
                    c.address for c in datasource.non_partial_for.concept_arguments
                )
                if datasource.non_partial_for is not None
                else frozenset()
            )
            determinants = frozenset(grain.components) | (arm & bound)
            out.append((determinants, bound - determinants))
        # A declared property is a function of its keys, which is how a key
        # can determine an arm's discriminator (`property tree_id.source`).
        # So is a key declared by derivation of its inputs' rows.
        for concept in self.concepts.values():
            if (
                concept.keys
                and concept.purpose == Purpose.PROPERTY
                and concept.derivation != Derivation.FILTER
            ):
                out.append((frozenset(concept.keys), frozenset({concept.address})))
            elif inputs := derived_key_inputs(concept, self.concepts):
                out.append((inputs, frozenset({concept.address})))
        self._binding_fds = (stamp, tuple(out))
        return self._binding_fds[1]

    def binding_determines(self, determinants: Iterable[str], address: str) -> bool:
        """Whether datasource bindings make `address` a function of
        `determinants`, transitively."""
        return address in self.binding_closure(determinants)

    def bound_on(self, address: str) -> frozenset[str]:
        """The determinants of every table binding `address` beside them: the
        rows a key is read on outside its own table."""
        out: set[str] = set()
        for determinants, bound in self.binding_fds():
            if address in bound:
                out |= determinants
        return frozenset(out)

    def binding_closure(self, determinants: Iterable[str]) -> frozenset[str]:
        rows = self.binding_fds()
        seed = frozenset(determinants)
        cached = self._binding_closures.get(seed)
        if cached is not None:
            return cached
        closure = set(seed)
        changed = True
        while changed:
            changed = False
            for keys, bound in rows:
                if keys <= closure and not bound <= closure:
                    closure |= bound
                    changed = True
        result = self._binding_closures[seed] = frozenset(closure)
        return result

    def materialize_for_select(
        self,
        local_concepts: dict[str, BuildConcept] | None = None,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ) -> BuildEnvironment:
        return self._materialize_factory(
            local_concepts,
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        ).build(self)

    def materialize_join_key(
        self, scoped_joins: list[tuple[str, str, JoinType]] | None
    ) -> tuple[tuple[str, str, JoinType], ...]:
        """The scoped-join tuple a materialization actually builds under (env
        merges folded in, as `_materialize_factory` does) — the cache key for
        `EnvBaseline` reuse across the statement and its nested arms."""
        folded = list(scoped_joins or [])
        seen = set(folded)
        for merge in self.merges:
            if merge not in seen:
                seen.add(merge)
                folded.append(merge)
        return tuple(folded)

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

    def materialize_baseline(
        self,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ):
        """Materialize with NO select overlay, recording per-unit footprints:
        the reusable half of every nested-select materialization under this
        scoped-join set. Pair with `materialize_delta`."""
        factory = self._materialize_factory(
            {},
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        )
        return factory.build_environment_recorded(self)

    def shared_baseline(
        self,
        store: dict,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ):
        """The baseline for `scoped_joins`, recorded into `store` on first ask
        and brought up to date on every later one. One spelling for the
        statement and for the nested arms that share its store."""
        caches = (
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        )
        key = self.materialize_join_key(scoped_joins)
        baseline = store.get(key)
        if baseline is None:
            baseline = store[key] = self.materialize_baseline(*caches)
            return baseline
        return self.ensure_baseline(baseline, *caches)

    def ensure_baseline(
        self,
        baseline,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ):
        """Bring a cached baseline up to date with concepts registered since
        it was recorded (see `build_environment_extend`). Only concept
        additions can reach a still-valid bundle: every other author mutation
        moves the bundle stamp or the join key."""
        if len(self.concepts.data) == baseline.concept_count:
            return baseline
        factory = self._materialize_factory(
            baseline.end_locals,
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        )
        return factory.build_environment_extend(self, baseline)

    def materialize_delta(
        self,
        baseline,
        local_concepts: dict,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ) -> BuildEnvironment:
        """`materialize_for_select`, computed as baseline + overlay delta.
        Byte-equivalent to the full build (see `build_environment_delta` for
        the soundness argument); the full spelling remains the reference."""
        factory = self._materialize_factory(
            local_concepts,
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        )
        return factory.build_environment_delta(self, baseline)

    def add_rowset(self, name: str, lineage: SelectLineage | MultiSelectLineage):
        if name in self.named_statements:
            self.retire_rowset(name)
        self.named_statements[name] = lineage
        self.concepts.rowset_namespaces.add(name)

    def retire_rowset(self, name: str, keep: set[str] | None = None) -> None:
        """A redefinition replaces the prior rowset: its outputs, their
        pseudonym mirrors and the hidden aliases its body minted
        (`local._s_c` for `customer_id as c`) are no longer concepts here, so
        no later statement reads the old rows, and no planner spelling of a
        shared value resolves to a column no body declares. A redefinition
        retires before its body hydrates; `keep` holds the resolution markers
        its parse already set."""
        prefix = rowset_alias_prefix(name)
        retired: set[str] = set()
        with self.concepts.without_overlays():
            for address, concept in self.concepts.all_items():
                lineage = concept.lineage
                if not isinstance(lineage, RowsetItem) or lineage.rowset.name != name:
                    continue
                retired |= {address, *concept.pseudonyms}
                content = self.concepts.data.get(lineage.content.address)
                if content is not None and content.name.startswith(prefix):
                    retired.add(content.address)
            stale_rowsets = self._retire_readers(retired) - {name}
            for address in retired:
                if address in self.concepts.data:
                    self.remove_concept(address)
                self.alias_origin_lookup.pop(address, None)
                if address in (keep or set()):
                    continue
                self.concepts.rowset_alias_outputs.discard(address)
                self.concepts.rowset_join_key_leaks.discard(address)
        self.named_statements.pop(name, None)
        for stale in sorted(stale_rowsets):
            if stale in self.named_statements:
                self.retire_rowset(stale)

    def _retire_readers(self, retired: set[str]) -> set[str]:
        """Grow `retired` with every concept that reads one, transitively: a
        value over the old rows (`max(r.v1) by * as p0`) would otherwise
        outlive them, unbuildable or silently rebound to the new body. Returns
        the rowsets an output of which reads one: built on the old rows, each
        is retired whole."""
        rowsets: set[str] = set()
        changed = True
        while changed:
            changed = False
            for address, concept in self.concepts.all_items():
                if address in retired or not _reads_any(concept, retired):
                    continue
                if isinstance(concept.lineage, RowsetItem):
                    rowsets.add(concept.lineage.rowset.name)
                    continue
                retired |= {address, *concept.pseudonyms}
                changed = True
        return rowsets

    @staticmethod
    def merge_to_join(
        source: Concept,
        target: Concept,
        modifiers: list[Modifier],
        relation: JoinType | None = None,
    ) -> tuple[str, str, JoinType] | None:
        """Normalize a merge onto the tuple its query-scoped join spelling
        produces: `merge subset a = b` / `merge a into ~b` is `subset join`,
        `merge union a = b` is `union join`, `merge a into b` is `equal join`."""
        if source.address == target.address:
            return None
        if relation is None:
            relation = (
                JoinType.SUBSET if Modifier.PARTIAL in modifiers else JoinType.EQUAL
            )
        if relation is JoinType.SUBSET:
            return (target.address, source.address, JoinType.LEFT_OUTER)
        if relation is JoinType.UNION:
            return (source.address, target.address, JoinType.FULL)
        return (source.address, target.address, JoinType.EQUAL)

    def add_merge_join(
        self,
        source: Concept,
        target: Concept,
        modifiers: list[Modifier],
        relation: JoinType | None = None,
    ) -> bool:
        if self.frozen:
            raise ValueError("Environment is frozen, cannot merge concepts")
        pair = self.merge_to_join(source, target, modifiers, relation)
        if pair is None or pair in self.merges:
            return False
        self._lint_merge_declaration(pair, source, target)
        self.merges.append(pair)
        return True

    def _lint_merge_declaration(
        self,
        pair: tuple[str, str, JoinType],
        source: Concept,
        target: Concept,
    ) -> None:
        """Author-time contradiction lint: check the new declared domain edge
        against prior merge declarations plus the two endpoints' own
        structural derivation edges. Deliberately shallow — the full graph is
        a build-time artifact; this only needs the facts already in hand."""
        from trilogy.core.domain_edges import (
            EdgeScope,
            declared_edge_from_join,
            structural_domain_edge,
            tag_scoped_joins,
        )
        from trilogy.core.domain_graph import DomainGraph

        edge = declared_edge_from_join(*pair, scope=EdgeScope.GLOBAL)
        if edge is None:
            return
        cached = self._merge_lint_graph
        if cached is None or cached[0] != len(self.merges):
            graph = DomainGraph.from_scoped_joins(tag_scoped_joins(merges=self.merges))
        else:
            graph = cached[1]
        probe = graph.with_overlay(
            structural
            for concept in (source, target)
            if (structural := structural_domain_edge(concept)) is not None
        )
        reason = probe.contradicts(edge)
        if reason:
            raise InvalidSyntaxException(f"Invalid merge declaration: {reason}")
        # The caller appends `pair` next; carry the base graph forward to
        # that length so the next declaration extends it rather than
        # re-deriving every prior merge's edge.
        graph.add_edge(edge)
        self._merge_lint_graph = (len(self.merges) + 1, graph)

    def build_stamp(self) -> tuple:
        """Identifies one content state for everything a build reads; see
        `query_build_caches._session_build_caches` for what each part covers."""
        return (
            self.concepts.structure_version,
            self.datasources.content_version,
            self.concepts.mutations if self.concepts.has_overlays else -1,
            len(self.alias_origin_lookup),
            tuple(sorted((k, d.status.value) for k, d in self.datasources.items())),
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
            or not _same_model(_model_state(parent), origin.parent_state)
            or not _same_model(
                tuple(_source_state(d) for d in self.datasources.values()),
                origin.source_states,
            )
        ):
            return None
        held = self.concepts.data
        return parent, {
            key
            for key, then, state in zip(
                parent.concepts.data, origin.concepts, origin.concept_states
            )
            if held.get(key) is not then or not _same_state(_concept_state(then), state)
        }

    def duplicate(self):
        new = self._duplicate()
        concepts = tuple(new.concepts.data.values())
        new._origin = DuplicateOrigin(
            parent=ref(self),
            parent_stamp=self.build_stamp(),
            parent_state=_model_state(self),
            concepts=concepts,
            concept_states=tuple(_concept_state(c) for c in concepts),
            source_states=tuple(_source_state(d) for d in new.datasources.values()),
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

    def _add_path_concepts(self):
        concept = Concept(
            name=WORKING_PATH_CONCEPT,
            namespace=self.namespace,
            lineage=Function(
                operator=FunctionType.CONSTANT,
                arguments=[str(self.working_path)],
                output_datatype=DataType.STRING,
                output_purpose=Purpose.CONSTANT,
            ),
            datatype=DataType.STRING,
            granularity=Granularity.SINGLE_ROW,
            derivation=Derivation.CONSTANT,
            purpose=Purpose.CONSTANT,
        )
        self.add_concept(concept)

    def __post_init__(self) -> None:
        self._add_path_concepts()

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

    def validate_concept(
        self, new_concept: Concept, meta: Meta | None = None
    ) -> Concept | None:
        lookup = new_concept.address
        if lookup not in self.concepts:
            return None
        existing: Concept = self.concepts[lookup]
        if existing is new_concept or isinstance(existing, UndefinedConcept):
            return None

        def handle_currently_bound_sources():
            if str(existing.lineage) == str(new_concept.lineage):
                return

            invalidated = False
            for k, datasource in self.datasources.items():
                if existing.address in datasource.output_concepts:
                    logger.warning(
                        f"Removed concept for {existing} assignment from {k}"
                    )
                    clen = len(datasource.columns)
                    datasource.columns = [
                        x
                        for x in datasource.columns
                        if x.concept.address != existing.address
                    ]
                    assert len(datasource.columns) < clen
                    invalidated = len(datasource.columns) < clen
            if invalidated:
                logger.warning(
                    f"Persisted concept {existing.address} lineage {existing.lineage!s} did not match redeclaration {new_concept.lineage!s}, invalidated current bound datasource."
                )
            return

        if existing and self.config.allow_duplicate_declaration:
            if (
                existing.metadata
                and existing.metadata.concept_source == ConceptSource.AUTO_DERIVED
            ):
                # auto derived concepts will not have sources nad do not need to be checked
                return None
            return handle_currently_bound_sources()
        elif (
            existing.metadata
            and existing.metadata.concept_source == ConceptSource.AUTO_DERIVED
        ):
            return None
        elif meta and existing.metadata:
            raise ValueError(
                f"Assignment to concept '{lookup}' on line {meta.line} is a duplicate"
                f" declaration; '{lookup}' was originally defined on line"
                f" {existing.metadata.line_number}"
            )
        elif existing.metadata:
            raise ValueError(
                f"Assignment to concept '{lookup}'  is a duplicate declaration;"
                f" '{lookup}' was originally defined on line"
                f" {existing.metadata.line_number}"
            )
        raise ValueError(
            f"Assignment to concept '{lookup}'  is a duplicate declaration;"
        )

    def add_import(
        self,
        alias: str,
        source: Environment,
        imp_stm: Import | None = None,
        concepts: list[str] | None = None,
        projection: NamespaceProjection | None = None,
    ):
        if self.frozen:
            raise ValueError("Environment is frozen, cannot add imports")
        exists = False
        existing = self.imports[alias]
        if imp_stm:
            if any(
                x.path == imp_stm.path and x.alias == imp_stm.alias for x in existing
            ):
                exists = True
            if concepts is None:
                concepts = imp_stm.concepts
        else:
            # A Python-assembled import has no source-level module path; the
            # alias *is* its logical import path. The child's working dir is
            # filesystem provenance, so it rides on ``input_path`` (which
            # ``namespace_source`` already prefers) rather than masquerading as
            # the import path — keeps the value re-parseable and host-portable.
            working_path = Path(source.working_path)
            if any(x.input_path == working_path and x.alias == alias for x in existing):
                exists = True
            imp_stm = Import(alias=alias, path=Path(alias), input_path=working_path)
        same_namespace = alias == DEFAULT_NAMESPACE

        if not exists:
            self.imports[alias].append(imp_stm)
        # Record namespace -> source file lineage. The direct alias maps to
        # this import's source file; nested aliases (the sub-environment's own
        # imports) are re-prefixed under it so a deep role like
        # `billing_customer.first_sales_date` resolves to `raw/date.preql`.
        # Skip the default-namespace case (the file's own/std `import` lines):
        # those concepts are the importer's own, not a role-played dimension.
        # The aliased merge reads entirely off a NamespaceProjection — the
        # `with_namespace(alias)` product of the source env. Callers that can
        # prove the source env is unchanged (the import store) pass a cached
        # one; everyone else builds it here, which is what the loop used to do
        # inline. The bare merge shares source objects outright and needs none,
        # so a projection handed in alongside DEFAULT_NAMESPACE is discarded
        # rather than allowed to namespace concepts that must stay bare.
        if same_namespace:
            projection = None
        elif projection is None:
            projection = build_namespace_projection(source, alias)

        if projection is not None:
            origin = imp_stm.input_path or imp_stm.path
            if origin is not None:
                self.namespace_source[alias] = Path(origin)
            for sub_ns, sub_path in projection.namespace_sources:
                self.namespace_source[sub_ns] = sub_path
        # we can't exit early
        # as there may be new concepts
        if projection is None:
            if source is not self:
                self.imported.absorb_superseded(source.imported)
            for k, concept in list(source.concepts.all_items()):
                if INTERNAL_NAMESPACE in concept.namespace:
                    continue
                # don't overwrite working path
                if concept.name == WORKING_PATH_CONCEPT:
                    continue
                self._merge_imported_concept(
                    k, concept.name, k, concept, k in source.concepts.hidden, concepts
                )
        elif not self._bulk_merge_projected_concepts(projection, concepts):
            for k, name, target_k, namespaced, is_hidden in projection.concepts:
                self._merge_imported_concept(
                    k, name, target_k, namespaced, is_hidden, concepts
                )

        # Copy to list to avoid mutation issues during self-import
        if projection is None:
            for _, datasource in list(source.datasources.items()):
                self.add_datasource(datasource, imported=True)
                self.imported.datasources.add(datasource.identifier)
            for key, val in list(source.alias_origin_lookup.items()):
                self.alias_origin_lookup[key] = val
            for pair in list(source.merges):
                self.imported.merges.add(pair)
                if pair not in self.merges:
                    self.merges.append(pair)
            for key, function in list(source.functions.items()):
                self.functions[key] = function
                self.imported.functions.add(key)
            for key, type in list(source.data_types.items()):
                self.data_types[key] = type
                self.imported.data_types.add(key)
            for key, template in list(source.datasource_templates.items()):
                self.datasource_templates[key] = template
            return self

        for datasource in projection.datasources:
            self.add_datasource(datasource, imported=True)
            self.imported.datasources.add(datasource.identifier)
        for template in projection.datasource_templates:
            self.datasource_templates[template.identifier] = template
        for key, val in projection.alias_origins:
            self.alias_origin_lookup[key] = val
        for pair in projection.merges:
            self.imported.merges.add(pair)
            if pair not in self.merges:
                self.merges.append(pair)
        for key, function in projection.functions:
            self.functions[key] = function
            self.imported.functions.add(key)
        for key, type in projection.data_types:
            self.data_types[key] = type
            self.imported.data_types.add(key)
        return self

    def _bulk_merge_projected_concepts(
        self, projection: NamespaceProjection, concepts: list[str] | None
    ) -> bool:
        """Insert a whole projection with two writes, or decline.

        The per-concept loop is a pure insert for essentially every imported
        concept — `validate_concept` returns None the moment the address is
        absent, and `add_concept`'s durable-signature dedup only has an opinion
        when something is already there. So the collision semantics do not have
        to be re-derived here, only *detected*: if no target key is already in
        the importer, the loop reduces to `data.update` plus a `hidden` union.
        Anything else falls back to the loop, which stays the definition of
        correct behavior.

        Declines when an explicit `concepts` filter is set (the filter is
        per-edge and cannot ride on the shared projection), when an overlay is
        installed (it changes what `validate_concept` considers present), or
        when the projection itself is not reducible (`bulk_safe`).
        """
        if concepts is not None or not projection.bulk_safe:
            return False
        payload = projection.bulk_concepts
        if not payload:
            return True
        data = self.concepts.data
        if self.concepts.has_overlays or not data.keys().isdisjoint(payload.keys()):
            return False
        data.update(payload)
        self.imported.concepts.update(payload.keys())
        self.concepts.hidden |= projection.bulk_hidden
        # One bump for the batch: both counters are compared for change, never
        # for magnitude, and the batch is never empty here.
        self.concepts.mutations += 1
        self.concepts.content_version += 1
        return True

    def _merge_imported_concept(
        self,
        source_key: str,
        source_name: str,
        target_key: str,
        concept: Concept,
        is_hidden: bool,
        concepts: list[str] | None,
    ) -> None:
        excluded = (
            concepts is not None
            and source_key not in concepts
            and source_name not in concepts
        )
        if self.concepts.data.get(target_key) is concept:
            # Already merged as this very object (a shared module reached
            # through several import edges): re-adding it is a no-op that
            # would still re-validate and regenerate its related concepts.
            self.imported.concepts.add(target_key)
            if (excluded or is_hidden) and target_key not in self.concepts.hidden:
                self.concepts.hidden.add(target_key)
            return
        existing = self.concepts.data.get(target_key)
        replaced = (
            concept_structural_signature(existing)
            if existing is not None and not isinstance(existing, UndefinedConcept)
            else None
        )
        signature = concept_structural_signature(concept)
        if replaced is not None and replaced != signature:
            if signature in self.imported.superseded.get(target_key, ()):
                self.imported.concepts.add(target_key)
                return
            self.imported.superseded.setdefault(target_key, set()).add(replaced)
        new = self.add_concept(concept)
        self.imported.concepts.add(target_key)
        self.imported.concepts.add(new.address)
        if excluded or is_hidden:
            # excluded from public view (or hidden in the source): still stored,
            # but marked hidden here rather than routed through __setitem__.
            if self.concepts.data.get(target_key) is not new:
                self.concepts.data[target_key] = new
            self.concepts.hidden.add(target_key)
        elif self.concepts.data.get(target_key) is not new:
            self.concepts[target_key] = new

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
        self, input: str, namespace: str | None = None, persist: bool = False
    ) -> tuple[Environment, list]:
        from trilogy import parse
        from trilogy.core.query_persist import process_persist
        from trilogy.core.statements.author import (
            MultiSelectStatement,
            PersistStatement,
            SelectStatement,
            ShowStatement,
        )

        if namespace:
            new = Environment()
            _, queries = new.parse(input)
            self.add_import(namespace, new)
            return self, queries
        _, queries = parse(input, self)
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

    def add_datasource_template(self, template: DatasourceTemplate) -> None:
        if self.frozen:
            raise FrozenEnvironmentException(
                "Environment is frozen, cannot add datasource template"
            )
        self.datasource_templates[template.identifier] = template

    def datasource_base(self, name: str) -> DatasourceTemplate | None:
        """What `extends <name>` resolves to: a template, else the parts of a
        concrete datasource. Bare names resolve in the default namespace the
        way datasource lookups do."""
        for key in (name, f"{DEFAULT_NAMESPACE}.{name}"):
            template = self.datasource_templates.get(key)
            if template is not None:
                return template
        if "." in name and name.split(".", 1)[0] == DEFAULT_NAMESPACE:
            template = self.datasource_templates.get(name.split(".", 1)[1])
            if template is not None:
                return template
        datasource = self.datasources.get(name)
        if datasource is None:
            try:
                datasource = self.datasources[name]
            except KeyError:
                return None
        return datasource.as_template()

    def add_datasource(
        self,
        datasource: Datasource,
        meta: Meta | None = None,
        imported: bool = False,
    ):
        if self.frozen:
            raise FrozenEnvironmentException(
                "Environment is frozen, cannot add datasource"
            )
        origin = self.declaring_file or self.env_file_path
        if not imported and datasource.declared_in is None and origin:
            datasource.declared_in = str(origin)
        if datasource.is_root and (
            datasource.freshness_by or datasource.incremental_by
        ):
            raise SyntaxError(
                f"Root datasource '{datasource.identifier}' should not declare freshness or incremental by."
            )
        # Identical redeclaration keeps the durable object (and its runtime
        # status) — no effective write, content_version-stamped caches survive.
        durable = dict.get(self.datasources, datasource.identifier)
        if durable is not None and (
            durable is datasource
            or datasource_structural_signature(durable)
            == datasource_structural_signature(datasource)
        ):
            return durable
        self.datasources[datasource.identifier] = datasource
        return datasource

    def delete_datasource(
        self,
        address: str,
        meta: Meta | None = None,
    ) -> bool:
        if self.frozen:
            raise ValueError("Environment is frozen, cannot delete datsources")
        if address in self.datasources:
            del self.datasources[address]
            # self.gen_concept_list_caches()
            return True
        return False

    # LSP/Editor introspection helpers

    def user_concepts(self) -> list[Concept]:
        """Return all user-defined concepts, filtering out internal concepts."""
        return [
            c
            for c in self.concepts.values()
            if not c.namespace.startswith(INTERNAL_NAMESPACE)
            and not c.name.startswith("_")
        ]

    def concepts_at_line(self, line_number: int) -> list[Concept]:
        """Find all concepts defined on a specific line number."""
        return [
            c
            for c in self.concepts.values()
            if c.metadata and c.metadata.line_number == line_number
        ]


def _reads_any(concept: Concept, addresses: set[str]) -> bool:
    if concept.keys and not concept.keys.isdisjoint(addresses):
        return True
    lineage = concept.lineage
    return isinstance(lineage, ConceptArgs) and any(
        arg.address in addresses for arg in lineage.concept_arguments
    )
