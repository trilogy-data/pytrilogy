"""An author concept (`Concept`), a reference to one (`ConceptRef`), its grain
(`Grain`), and what every author lineage answers (`ConceptArgs`)."""

from __future__ import annotations

import copy
import hashlib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from dataclasses import field as dc_field
from functools import cached_property
from typing import TYPE_CHECKING, Any, Self

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    ConceptSource,
    Derivation,
    FunctionType,
    Granularity,
    Modifier,
    Purpose,
)
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    Addressable,
    DataType,
    DataTyped,
    StructType,
    arg_to_datatype,
)

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment
if TYPE_CHECKING:
    from trilogy.core.models.author.conditions import (
        Between,
        Comparison,
        Conditional,
        WhereClause,
    )
    from trilogy.core.models.author.expressions import ReferenceReplacements
    from trilogy.core.models.author.functions import (
        AggregateWrapper,
        FilterItem,
        Function,
        FunctionCallWrapper,
        WindowItem,
    )
    from trilogy.core.models.author.lineage import (
        MultiSelectLineage,
        RowsetItem,
        SubselectItem,
    )


class Namespaced:
    def with_namespace(self, namespace: str):
        raise NotImplementedError


class ReferenceReplaceable:
    def with_reference_replacement(self, replacements: ReferenceReplacements):
        raise NotImplementedError(type(self))


class ConceptArgs:
    @property
    def concept_arguments(self) -> Sequence[ConceptRef]:
        raise NotImplementedError

    @property
    def existence_arguments(self) -> Sequence[tuple[ConceptRef, ...]]:
        return []

    @property
    def row_arguments(self) -> Sequence[ConceptRef]:
        return self.concept_arguments

    @property
    def unwrapped(self) -> Any:
        """This lineage with an `@fn(...)` call marker looked through."""
        return self

    @property
    def pinned_grain(self) -> set[str] | None:
        """The grain an explicit `by` pins a concept with this lineage to."""
        return None

    @property
    def alias_arguments(self) -> Sequence[ConceptRef]:
        """The concepts a concept with this lineage is another name for."""
        return []

    @property
    def is_aggregate_lineage(self) -> bool:
        return False


class HasUUID:
    @property
    def uuid(self) -> str:
        return hashlib.md5(str(self).encode()).hexdigest()


def compute_safe_address(namespace: str, name: str) -> str:
    if namespace == DEFAULT_NAMESPACE:
        return name.replace(".", "_")
    elif namespace:
        return f"{namespace.replace('.', '_')}_{name.replace('.', '_')}"
    return name.replace(".", "_")


@dataclass
class ConceptRef(Addressable, Namespaced, DataTyped, ReferenceReplaceable):
    address: str
    datatype: CONCRETE_TYPES = DataType.UNKNOWN
    metadata: Metadata | None = None

    @property
    def reference(self):
        return self

    @property
    def line_no(self) -> int | None:
        if self.metadata:
            return self.metadata.line_number
        return None

    def __repr__(self):
        return f"ref:{self.address}"

    def __str__(self):
        return self.__repr__()

    def __eq__(self, other):
        if isinstance(other, Concept):
            return self.address == other.address
        elif isinstance(other, str):
            return self.address == other
        elif isinstance(other, ConceptRef):
            return self.address == other.address
        return False

    def __hash__(self):
        return hash(self.address)

    @property
    def namespace(self):
        return self.address.rsplit(".", 1)[0]

    @property
    def name(self):
        return self.address.rsplit(".", 1)[1]

    @property
    def safe_address(self) -> str:
        # A bare address can't distinguish namespace from a dotted property
        # name (`local.create_time.hour` is namespace `local`, name
        # `create_time.hour`), so split on the FIRST dot for the default
        # namespace to match Concept.safe_address; elsewhere the underscore
        # concatenation is identical regardless of split point.
        head, _, tail = self.address.partition(".")
        if head == DEFAULT_NAMESPACE and tail:
            return compute_safe_address(DEFAULT_NAMESPACE, tail)
        return self.address.replace(".", "_")

    @property
    def output_datatype(self):
        return self.datatype

    def with_namespace(self, namespace: str):
        return ConceptRef(
            address=address_with_namespace(self.address, namespace),
            datatype=self.datatype,
            metadata=self.metadata,
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        # a reference might be to an attribute of a struct that is bound late;
        # if a replacement source is a parent in the access path, replace the
        # reference with an attribute access call. Functions sit above refs.
        from trilogy.core.models.author.functions import Function

        candidates = (f"{DEFAULT_NAMESPACE}.{self.address}", self.address)
        for source, target in replacements:
            for candidate in candidates:
                if candidate == source:
                    return target
                if not candidate.startswith(f"{source}."):
                    continue
                access = target
                for attribute in candidate.removeprefix(f"{source}.").split("."):
                    dtype = arg_to_datatype(access)
                    if not isinstance(dtype, StructType):
                        break
                    access = Function(
                        arguments=[access, attribute],
                        operator=FunctionType.ATTR_ACCESS,
                        arg_count=2,
                        output_datatype=dtype.field_types.get(
                            attribute, DataType.UNKNOWN
                        ),
                        output_purpose=Purpose.PROPERTY,
                    )
                else:
                    return access
        return self


@dataclass(eq=False)
class UndefinedConcept(ConceptRef):
    @property
    def reference(self):
        return self

    @property
    def purpose(self):
        return Purpose.UNKNOWN


def address_with_namespace(address: str, namespace: str) -> str:
    if address == ALL_ROWS_ADDRESS:
        return address
    existing_ns, sep, existing_name = address.partition(".")
    if not sep:
        existing_name = address
    if existing_ns == DEFAULT_NAMESPACE:
        return f"{namespace}.{existing_name}"
    return f"{namespace}.{address}"


@dataclass
class Grain(Namespaced):
    components: set[str] = dc_field(default_factory=set)
    where_clause: WhereClause | None = None
    component_order: list[str] = dc_field(default_factory=list)
    # a value here reads a total over all rows, whatever keys it also has:
    # `(count(x) by *) + x` is at `x`'s grain and over a total
    total: bool = dc_field(default=False, compare=False)
    _str: str | None = dc_field(default=None, init=False, repr=False, compare=False)
    _abstract: bool = dc_field(default=False, init=False, repr=False, compare=False)

    def __post_init__(self):
        if isinstance(self.components, (list, tuple)):
            output = set()
            ordered = []
            for vc in self.components:
                if isinstance(vc, Addressable):
                    address = vc._address
                else:
                    address = vc
                output.add(address)
                if address not in ordered:
                    ordered.append(address)
            self.components = output
            if not self.component_order:
                self.component_order = ordered
        elif not self.component_order:
            self.component_order = list(self.components)
        else:
            self.component_order = [
                item for item in self.component_order if item in self.components
            ]
            self.component_order.extend(
                item for item in self.components if item not in self.component_order
            )

    def without_condition(self):
        return Grain(
            components=self.components,
            component_order=self.component_order,
        )

    @classmethod
    def from_concepts(
        cls,
        concepts: Iterable[Concept | ConceptRef | str],
        environment: Environment | None = None,
        where_clause: WhereClause | None = None,
        local_concepts: Mapping[str, Concept] | None = None,
    ) -> Grain:
        from trilogy.core.models.author.grain_reduction import (
            concepts_to_grain_concepts_ordered,
        )

        ordered = concepts_to_grain_concepts_ordered(
            concepts, environment=environment, local_concepts=local_concepts
        )

        return Grain(
            components=set(ordered),
            component_order=ordered,
            where_clause=where_clause,
        )

    def with_namespace(self, namespace: str) -> Grain:
        order = [address_with_namespace(c, namespace) for c in self.component_order]
        return Grain(
            components=set(order),
            component_order=order,
            where_clause=(
                self.where_clause.with_namespace(namespace)
                if self.where_clause
                else None
            ),
            total=self.total,
        )

    def __add__(self, other: Grain) -> Grain:
        if not other:
            return self
        where = self.where_clause
        if other.where_clause:
            if not self.where_clause:
                where = other.where_clause
            elif other.where_clause != self.where_clause:
                where = self.where_clause.conjoined(other.where_clause)
        order = self.component_order + [
            item for item in other.component_order if item not in self.components
        ]
        return Grain(
            components=self.components.union(other.components),
            where_clause=where,
            component_order=order,
        )

    def __sub__(self, other: Grain) -> Grain:
        return Grain(
            components=self.components.difference(other.components),
            where_clause=self.where_clause,
            component_order=[
                item for item in self.component_order if item not in other.components
            ],
        )

    def _gen_abstract(self) -> bool:
        return not self.components or all(
            c == ALL_ROWS_ADDRESS for c in self.components
        )

    @property
    def abstract(self):
        if not self._abstract:
            self._abstract = self._gen_abstract()
        return self._abstract

    def __eq__(self, other: object):
        if isinstance(other, list):
            if all(isinstance(c, Concept) for c in other):
                return self.components == {c.address for c in other}
            return False
        if not isinstance(other, Grain):
            return False
        return self.components == other.components

    def __hash__(self):
        return hash(frozenset(self.components))

    def issubset(self, other: Grain):
        return self.components.issubset(other.components)

    def union(self, other: Grain):
        addresses = self.components.union(other.components)
        order = self.component_order + [
            item for item in other.component_order if item not in self.components
        ]
        return Grain(
            components=addresses,
            where_clause=self.where_clause,
            component_order=order,
        )

    def isdisjoint(self, other: Grain):
        return self.components.isdisjoint(other.components)

    def intersection(self, other: Grain) -> Grain:
        intersection = self.components.intersection(other.components)
        return Grain(
            components=intersection,
            component_order=[
                item for item in self.component_order if item in intersection
            ],
        )

    def _gen_str(self) -> str:
        if self.abstract:
            base = "Grain<Abstract>"
        else:
            base = "Grain<" + ",".join(sorted(self.components)) + ">"
        if self.where_clause:
            base += f"|{self.where_clause!s}"
        return base

    def __str__(self):
        if not self._str:
            self._str = self._gen_str()
        return self._str

    def __radd__(self, other) -> Grain:
        if other == 0:
            return self
        else:
            return self.__add__(other)


@dataclass
class Concept(Addressable, DataTyped, ConceptArgs, ReferenceReplaceable, Namespaced):
    name: str
    datatype: CONCRETE_TYPES
    purpose: Purpose
    derivation: Derivation = Derivation.ROOT
    granularity: Granularity = Granularity.MULTI_ROW
    metadata: Metadata = dc_field(
        default_factory=lambda: Metadata(description=None, line_number=None)
    )
    lineage: (
        Function
        | WindowItem
        | FilterItem
        | AggregateWrapper
        | RowsetItem
        | SubselectItem
        | MultiSelectLineage
        | Comparison
        | Conditional
        | Between
        | FunctionCallWrapper
        | None
    ) = None
    namespace: str = dc_field(default=DEFAULT_NAMESPACE)
    keys: set[str] | None = None
    grain: Grain = dc_field(default=None)  # type: ignore
    modifiers: list[Modifier] = dc_field(default_factory=list)
    pseudonyms: set[str] = dc_field(default_factory=set)
    address: str = dc_field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        self.namespace = self.namespace or DEFAULT_NAMESPACE
        self.address = f"{self.namespace}.{self.name}"
        self.metadata = self.metadata or Metadata()
        if isinstance(self.datatype, str):
            self.datatype = DataType(self.datatype)
        if self.purpose == Purpose.AUTO:
            raise ValueError("Cannot set purpose to AUTO")
        # parse grain. FunctionCallWrapper is a syntactic marker — look
        # through it for grain/pseudonym derivation, which depend on the
        # inlined body's shape.
        effective_lineage = (
            self.lineage.unwrapped
            if isinstance(self.lineage, ConceptArgs)
            else self.lineage
        )
        lineage_args = (
            effective_lineage if isinstance(effective_lineage, ConceptArgs) else None
        )
        pinned = lineage_args.pinned_grain if lineage_args else None
        if not self.grain and self.purpose == Purpose.KEY:
            self.grain = Grain(components={f"{self.namespace}.{self.name}"})
        elif not self.grain and self.purpose == Purpose.PROPERTY:
            self.grain = Grain(components=self.keys or set())
        elif pinned is not None:
            self.grain = Grain(components=pinned)
        elif not self.grain:
            self.grain = Grain(components=set())
        elif isinstance(self.grain, Grain):
            pass
        elif isinstance(self.grain, Concept):
            self.grain = Grain(components={self.grain.address})
        else:
            raise SyntaxError(f"Invalid grain {self.grain} for concept {self.name}")
        if lineage_args:
            self.pseudonyms.update(arg.address for arg in lineage_args.alias_arguments)

    def duplicate(self) -> Concept:
        return copy.deepcopy(self)

    def __hash__(self):
        return hash(
            f"{self.name}+{self.datatype}+ {self.purpose} + {self.lineage!s} + {self.namespace} + {self.grain!s} + {self.keys!s}"
        )

    def __repr__(self):
        base = f"{self.address}@{self.grain}"
        return base

    @property
    def is_internal(self) -> bool:
        return self.namespace.startswith("_") or self.name.startswith("_")

    @property
    def reference(self) -> ConceptRef:
        return ConceptRef(
            address=self.address,
            datatype=self.output_datatype,
            metadata=self.metadata,
        )

    @property
    def output_datatype(self):
        return self.datatype

    @cached_property
    def is_aggregate(self) -> bool:
        return isinstance(self.lineage, ConceptArgs) and (
            self.lineage.is_aggregate_lineage
        )

    def __eq__(self, other: object):
        if isinstance(other, str) and self.address == other:
            return True
        if isinstance(other, ConceptRef):
            return self.address == other.address
        if not isinstance(other, Concept):
            return False
        return (
            self.name == other.name
            and self.datatype == other.datatype
            and self.purpose == other.purpose
            and self.namespace == other.namespace
            and self.grain == other.grain
            and self.derivation == other.derivation
            and self.granularity == other.granularity
            # and self.keys == other.keys
        )

    def __str__(self):
        grain = str(self.grain) if self.grain else "Grain<>"
        return f"{self.namespace}.{self.name}@{grain}"

    @property
    def equivalent_addresses(self) -> set[str]:
        return {self.address, *self.pseudonyms}

    @property
    def output(self) -> Concept:
        return self

    @property
    def safe_address(self) -> str:
        return compute_safe_address(self.namespace, self.name)

    def with_namespace(self, namespace: str) -> Self:
        return self.__class__(
            name=self.name,
            datatype=self.datatype,
            purpose=self.purpose,
            granularity=self.granularity,
            derivation=self.derivation,
            metadata=self.metadata,
            lineage=self.lineage.with_namespace(namespace) if self.lineage else None,
            grain=(
                self.grain.with_namespace(namespace)
                if self.grain
                else Grain(components=set())
            ),
            namespace=(
                namespace + "." + self.namespace
                if self.namespace != DEFAULT_NAMESPACE
                else namespace
            ),
            keys=(
                {address_with_namespace(x, namespace) for x in self.keys}
                if self.keys
                else None
            ),
            modifiers=self.modifiers,
            pseudonyms={address_with_namespace(v, namespace) for v in self.pseudonyms},
        )

    @property
    def is_own_key(self) -> bool:
        """A concept that derivations over it are keyed by directly: a bare key,
        or an unnest output (of any purpose), whose keys (parent row +
        position) say how it was produced, not what a value computed from the
        element depends on."""
        return self.derivation == Derivation.UNNEST or (
            self.purpose == Purpose.KEY and not self.keys
        )

    def with_grain(self, grain: Grain | None = None) -> Self:

        return self.__class__(
            name=self.name,
            datatype=self.datatype,
            purpose=self.purpose,
            metadata=self.metadata,
            granularity=self.granularity,
            derivation=self.derivation,
            lineage=self.lineage,
            grain=grain if grain else Grain(components=set()),
            namespace=self.namespace,
            keys=self.keys,
            modifiers=self.modifiers,
            pseudonyms=self.pseudonyms,
        )

    @cached_property
    def sources(self) -> list[ConceptRef]:
        if self.lineage:
            output: list[ConceptRef] = []

            def get_sources(
                expr: (
                    Function
                    | WindowItem
                    | FilterItem
                    | AggregateWrapper
                    | RowsetItem
                    | SubselectItem
                    | MultiSelectLineage
                    | Comparison
                    | Conditional
                    | Between
                    | FunctionCallWrapper
                ),
                output: list[ConceptRef],
            ):

                for item in expr.concept_arguments:
                    if isinstance(item, (ConceptRef,)):
                        if item.address == self.address:
                            raise SyntaxError(
                                f"Concept {self.address} references itself"
                            )
                        output.append(item)

                        # output += item.sources

            get_sources(self.lineage, output)
            return output
        return []

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        return list(self.lineage.concept_arguments) if self.lineage else []


@dataclass(eq=False)
class UndefinedConceptFull(Concept, ReferenceReplaceable, Namespaced):
    line_no: int | None = None
    datatype: CONCRETE_TYPES = DataType.UNKNOWN
    purpose: Purpose = Purpose.UNKNOWN

    @property
    def reference(self) -> UndefinedConcept:
        return UndefinedConcept(address=self.address)


def get_concept_row_arguments(expr) -> list[ConceptRef]:
    output = []
    if isinstance(expr, ConceptRef):
        output += [expr]

    elif isinstance(expr, ConceptArgs):
        output += expr.row_arguments
    return output


def get_concept_arguments(expr) -> list[ConceptRef]:
    output = []
    if isinstance(expr, ConceptRef):
        output += [expr]

    elif isinstance(
        expr,
        ConceptArgs,
    ):
        output += expr.concept_arguments
    return output


def _concept_to_ref(item: ConceptRef | Concept) -> ConceptRef:
    if isinstance(item, Concept):
        return item.reference
    return item


def _by_item_normalize(item):
    """``by`` accepts arbitrary expressions; coerce only Concepts to refs and
    pass everything else through unchanged. The build phase materializes
    non-concept entries into virtual concepts via ``instantiate_concept``."""
    if isinstance(item, Concept):
        return item.reference
    return item


def _by_item_with_namespace(item, namespace: str):
    if isinstance(item, Namespaced):
        return item.with_namespace(namespace)
    return item


def _by_item_with_reference_replacement(item, replacements):
    if isinstance(item, ReferenceReplaceable):
        return item.with_reference_replacement(replacements)
    return item


@dataclass
class LooseConceptList:
    concepts: Sequence[Concept | ConceptRef]

    @cached_property
    def addresses(self) -> set[str]:
        return {s.address for s in self.concepts}

    @classmethod
    def validate(cls, v):
        return cls(v)

    @cached_property
    def sorted_addresses(self) -> list[str]:
        return sorted(self.addresses)

    def __str__(self) -> str:
        return f"lcl{self.sorted_addresses!s}"

    def __iter__(self):
        return iter(self.concepts)

    def __eq__(self, other):
        if not isinstance(other, LooseConceptList):
            return False
        return self.addresses == other.addresses

    def issubset(self, other):
        if not isinstance(other, LooseConceptList):
            return False
        return self.addresses.issubset(other.addresses)

    def __contains__(self, other):
        if isinstance(other, str):
            return other in self.addresses
        if not isinstance(other, Concept):
            return False
        return other.address in self.addresses

    def difference(self, other):
        if not isinstance(other, LooseConceptList):
            return False
        return self.addresses.difference(other.addresses)

    def isdisjoint(self, other):
        if not isinstance(other, LooseConceptList):
            return False
        return self.addresses.isdisjoint(other.addresses)


@dataclass
class Metadata:
    """Metadata container object.
    TODO: support arbitrary tags"""

    description: str | None = None
    line_number: int | None = None
    column: int | None = None
    end_line: int | None = None
    end_column: int | None = None
    concept_source: ConceptSource = dc_field(default=ConceptSource.MANUAL)
    # Hidden concepts stay fully queryable but are omitted from explore/metadata
    # listings (the `--` declaration prefix, mirroring select-output hiding).
    hidden: bool = False


from trilogy.core.models.copying import install_dataclass_deepcopy

install_dataclass_deepcopy(globals())
