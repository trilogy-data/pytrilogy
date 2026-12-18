"""What an environment defines: adding, validating and removing a concept,
a datasource or a rowset, and freezing it against any of them."""

from __future__ import annotations

from typing import TYPE_CHECKING, Self

from trilogy.constants import DEFAULT_NAMESPACE, logger
from trilogy.core.constants import (
    INTERNAL_NAMESPACE,
    WORKING_PATH_CONCEPT,
    rowset_alias_prefix,
)
from trilogy.core.enums import (
    ConceptSource,
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.exceptions import FrozenEnvironmentException
from trilogy.core.models.author.concept import Concept, ConceptArgs, UndefinedConcept
from trilogy.core.models.author.functions import Function
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
)
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.datasource.template import DatasourceTemplate
from trilogy.core.models.environment.fields import EnvironmentFields
from trilogy.core.models.environment.identity import datasource_structural_signature

if TYPE_CHECKING:
    from trilogy.parsing.helpers import Meta


def _reads_any(concept: Concept, addresses: set[str]) -> bool:
    if concept.keys and not concept.keys.isdisjoint(addresses):
        return True
    lineage = concept.lineage
    return isinstance(lineage, ConceptArgs) and any(
        arg.address in addresses for arg in lineage.concept_arguments
    )


class EnvironmentDefinitions(EnvironmentFields):
    """What an environment defines: adding, validating and removing a concept,
    a datasource or a rowset, and freezing it against any of them."""

    if TYPE_CHECKING:

        def add_concept(
            self,
            concept: Concept,
            meta: Meta | None = None,
            force: bool = False,
        ): ...

        def remove_concept(
            self,
            concept: Concept | str,
        ) -> bool: ...

    def freeze(self):
        self.frozen = True

    def thaw(self):
        self.frozen = False

    def set_parameters(self, **kwargs) -> Self:

        self.parameters.update(kwargs)
        return self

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
