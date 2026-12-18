"""The steps of a window concept: its ordering keys, and the grain a
numbering or a frame reads."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from trilogy.core.construction.nullability import get_lineage_modifiers
from trilogy.core.construction.parents import get_relevant_parent_concepts
from trilogy.core.enums import Derivation, Granularity, Purpose, WindowType
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    Metadata,
    UndefinedConcept,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    NumberingWindowItem,
    WindowItem,
)
from trilogy.core.models.author.nested_windows import _window_over_refs
from trilogy.core.models.core import DataType, TraitDataType

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


def _order_value_keys(
    ref: ConceptRef, environment: Environment, seen: frozenset[str] = frozenset()
) -> list:
    """What a window ordered by `ref` is a function of: an aggregate `by`
    fixed keys gives those keys, named or inline (`sum(y) by g, p` is a value
    per `(g, p)`), and a scalar of one gives its inputs' keys."""
    concept = environment.concepts.get(ref.address)
    if concept is None or ref.address in seen or concept.lineage is None:
        return [ref]
    lineage = concept.lineage
    if isinstance(lineage, AggregateWrapper):
        return list(lineage.by) if lineage.by else [ref]
    if concept.derivation != Derivation.BASIC:
        return [ref]
    relevant, _ = get_relevant_parent_concepts(lineage)
    keys = [
        k
        for r in relevant
        for k in _order_value_keys(r, environment, seen | {ref.address})
    ]
    reads_by = any(k.address not in {r.address for r in relevant} for k in keys)
    return keys if reads_by else [ref]


def _window_order_refs(parent: WindowItem, environment: Environment) -> list:
    refs: list = []
    for item in parent.order_by or []:
        relevant, _ = get_relevant_parent_concepts(item.expr)
        refs += [k for r in relevant for k in _order_value_keys(r, environment)]
    return refs


def _numbering_window_to_concept(
    parent: NumberingWindowItem,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata,
) -> Concept:
    anchor: Concept | None = None
    if parent.arguments:
        anchor = environment.concepts[parent.arguments[0].address]
        if isinstance(anchor, UndefinedConcept):
            return UndefinedConcept(address=f"{namespace}.{name}", metadata=metadata)
    arg_addresses = [a.address for a in parent.arguments]
    over_refs = _window_over_refs(list(parent.over))
    order_refs = _window_order_refs(parent, environment)
    # the rank of a tuple of its arguments, partition and order columns
    # (`Windows.group_by_tuple_splits_value`)
    frame_addresses = [y.address for y in over_refs + order_refs]
    if arg_addresses:
        keys = (
            Grain.from_concepts(arg_addresses + frame_addresses, environment).components
            or set()
        )
        keys = set(keys) | set(arg_addresses)
    else:
        keys = {f"{namespace}.{name}"}

    grain_components: list = list(over_refs) + list(parent.arguments) + order_refs
    final_grain = (
        Grain.from_concepts(grain_components, environment) if arg_addresses else Grain()
    )

    modifiers = get_lineage_modifiers(parent, environment)
    if parent.type in (WindowType.RANK, WindowType.DENSE_RANK):
        datatype: TraitDataType | DataType = TraitDataType(
            type=DataType.INTEGER, traits=["rank"]
        )
    else:
        datatype = DataType.INTEGER
    return Concept(
        name=name,
        datatype=datatype,
        purpose=Purpose.PROPERTY,
        lineage=parent,
        metadata=metadata,
        grain=final_grain,
        namespace=namespace,
        keys=keys,
        modifiers=modifiers,
        derivation=Derivation.WINDOW,
        granularity=anchor.granularity if anchor else Granularity.MULTI_ROW,
    )


def _carried_by_stream(ref: Any, stream: set[str], environment: Environment) -> bool:
    """Whether a frame ref is a value of the stream's rows: one of its keys,
    at or above its grain, or a scalar derivation of such values."""
    if ref.address in stream:
        return True
    concept = environment.concepts[ref.address]
    if concept.grain and set(concept.grain.components) <= stream:
        return True
    if concept.derivation == Derivation.BASIC and concept.lineage:
        return all(
            _carried_by_stream(arg, stream, environment)
            for arg in concept.lineage.concept_arguments
        )
    return False


def _frame_ref_grain(ref: Any, environment: Environment) -> set[str]:
    concept = environment.concepts[ref.address]
    if concept.grain and concept.grain.components:
        return set(concept.grain.components)
    return {concept.address}
