"""Merging another environment in under an alias: its concepts, bare or
projected into the namespace, and what rides along with them."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Self

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.constants import INTERNAL_NAMESPACE, WORKING_PATH_CONCEPT
from trilogy.core.models.author.concept import Concept, UndefinedConcept
from trilogy.core.models.environment.builds import EnvironmentBuilds
from trilogy.core.models.environment.identity import concept_structural_signature
from trilogy.core.models.environment.imports import Import, build_namespace_projection

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment
    from trilogy.core.models.environment.imports import NamespaceProjection


class EnvironmentImports(EnvironmentBuilds):
    """Merging another environment in under an alias: its concepts, bare or
    projected into the namespace, and what rides along with them."""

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
        imp_stm, concepts = self._record_import(alias, source, imp_stm, concepts)
        # The bare merge shares source objects outright and needs no
        # projection, so one handed in alongside DEFAULT_NAMESPACE is
        # discarded rather than allowed to namespace concepts that must stay
        # bare.
        if alias == DEFAULT_NAMESPACE:
            return self._merge_bare_import(source, concepts)
        # The aliased merge reads entirely off a NamespaceProjection — the
        # `with_namespace(alias)` product of the source env. Callers that can
        # prove the source env is unchanged (the import store) pass a cached
        # one; everyone else builds it here.
        if projection is None:
            projection = build_namespace_projection(source, alias)
        self._record_namespace_sources(alias, imp_stm, projection)
        return self._merge_projected_import(projection, concepts)

    def _record_import(
        self,
        alias: str,
        source: Environment,
        imp_stm: Import | None,
        concepts: list[str] | None,
    ) -> tuple[Import, list[str] | None]:
        """The import's record, appended unless this alias already holds it,
        and the concepts it names."""
        existing = self.imports[alias]
        if imp_stm:
            exists = any(
                x.path == imp_stm.path and x.alias == imp_stm.alias for x in existing
            )
            if concepts is None:
                concepts = imp_stm.concepts
        else:
            # A Python-assembled import has no source-level module path; the
            # alias *is* its logical import path. The child's working dir is
            # filesystem provenance, so it rides on ``input_path`` (which
            # ``namespace_source`` already prefers) rather than masquerading as
            # the import path — keeps the value re-parseable and host-portable.
            working_path = Path(source.working_path)
            exists = any(
                x.input_path == working_path and x.alias == alias for x in existing
            )
            imp_stm = Import(alias=alias, path=Path(alias), input_path=working_path)
        if not exists:
            existing.append(imp_stm)
        return imp_stm, concepts

    def _record_namespace_sources(
        self, alias: str, imp_stm: Import, projection: NamespaceProjection
    ) -> None:
        # Record namespace -> source file lineage. The direct alias maps to
        # this import's source file; nested aliases (the sub-environment's own
        # imports) are re-prefixed under it so a deep role like
        # `billing_customer.first_sales_date` resolves to `raw/date.preql`.
        # The default-namespace case (the file's own/std `import` lines) never
        # gets here: those concepts are the importer's own, not a role-played
        # dimension.
        origin = imp_stm.input_path or imp_stm.path
        if origin is not None:
            self.namespace_source[alias] = Path(origin)
        for sub_ns, sub_path in projection.namespace_sources:
            self.namespace_source[sub_ns] = sub_path

    def _merge_bare_import(
        self, source: Environment, concepts: list[str] | None
    ) -> Self:
        if source is not self:
            self.imported.absorb_superseded(source.imported)
        # we can't exit early as there may be new concepts
        for k, concept in list(source.concepts.all_items()):
            if INTERNAL_NAMESPACE in concept.namespace:
                continue
            # don't overwrite working path
            if concept.name == WORKING_PATH_CONCEPT:
                continue
            self._merge_imported_concept(
                k, concept.name, k, concept, k in source.concepts.hidden, concepts
            )
        # Copy to list to avoid mutation issues during self-import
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

    def _merge_projected_import(
        self, projection: NamespaceProjection, concepts: list[str] | None
    ) -> Self:
        if not self._bulk_merge_projected_concepts(projection, concepts):
            for k, name, target_k, namespaced, is_hidden in projection.concepts:
                self._merge_imported_concept(
                    k, name, target_k, namespaced, is_hidden, concepts
                )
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
