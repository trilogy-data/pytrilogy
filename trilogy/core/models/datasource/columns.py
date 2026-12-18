"""A datasource's column bindings."""

from dataclasses import dataclass, field

from trilogy.core.enums import Modifier
from trilogy.core.models.author.concept import Concept, ConceptRef
from trilogy.core.models.author.functions import Function


@dataclass
class RawColumnExpr:
    text: str


@dataclass(kw_only=True, eq=False)
class ColumnAssignment:
    alias: str | RawColumnExpr | Function
    concept: ConceptRef
    modifiers: list[Modifier] = field(default_factory=list)

    def __post_init__(self) -> None:
        if isinstance(self.concept, Concept):
            self.concept = self.concept.reference

    def __eq__(self, other):
        if not isinstance(other, ColumnAssignment):
            return False
        return (
            self.alias == other.alias
            and self.concept == other.concept
            and self.modifiers == other.modifiers
        )

    @property
    def is_concrete(self) -> bool:
        return isinstance(self.alias, str)

    @property
    def is_complete(self) -> bool:
        return Modifier.PARTIAL not in self.modifiers

    @property
    def is_nullable(self) -> bool:
        return Modifier.NULLABLE in self.modifiers

    def with_namespace(self, namespace: str) -> "ColumnAssignment":
        return ColumnAssignment(
            alias=(
                self.alias.with_namespace(namespace)
                if isinstance(self.alias, Function)
                else self.alias
            ),
            concept=self.concept.with_namespace(namespace),
            modifiers=self.modifiers,
        )
