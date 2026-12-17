"""What every built value answers: the concepts it reads
(`BuildConceptArgs`), and the names a built concept is addressed by."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from trilogy.constants import DEFAULT_NAMESPACE, VIRTUAL_CONCEPT_PREFIX
from trilogy.core.enums import FunctionType

if TYPE_CHECKING:
    from trilogy.core.models.build_concept import BuildConcept


def canonical_address_for(namespace: str | None, canonical_name: str) -> str:
    """Identity key for canonical-space matching.

    A `_virt_*` canonical name is a hash of the concept's lineage in which every
    concept argument is spelled as a fully-qualified `canonical_address_grain`,
    so the hash is already globally unique. Prefixing it with the *authoring*
    namespace makes one expression written in two namespaces — a query's inline
    `sum(ss.price)` (namespace `local`) and a summary table's bound
    `ss.total_price` (namespace `ss`) — look like two different concepts, which
    hides every datasource-materialized aggregate from canonical-keyed matching.
    Named/root concepts keep the namespace: there `canonical_name` is just the
    concept name and is only unique within its namespace.
    """
    if canonical_name.startswith(VIRTUAL_CONCEPT_PREFIX):
        return f"{DEFAULT_NAMESPACE}.{canonical_name}"
    return f"{namespace}.{canonical_name}"


class BuildConceptArgs:
    @property
    def concept_arguments(self) -> Sequence[BuildConcept]:
        raise NotImplementedError

    @property
    def rendered_concept_arguments(self) -> Sequence[BuildConcept]:
        return self.concept_arguments

    @property
    def existence_arguments(self) -> Sequence[tuple[BuildConcept, ...]]:
        return []

    @property
    def row_arguments(self) -> Sequence[BuildConcept]:
        return self.concept_arguments

    @property
    def alias_arguments(self) -> Sequence[BuildConcept]:
        """The concepts a concept with this lineage is another name for."""
        return []


GROUPING_IDENTITY_FUNCTIONS = frozenset(
    {FunctionType.GROUPING, FunctionType.GROUPING_ID}
)


class ConstantInlineable:

    def inline_constant(self, concept: BuildConcept):
        raise NotImplementedError
