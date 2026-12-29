"""What a concept or a datasource declares: its structural signature, and
the state a duplicated environment compares against its origin."""

from __future__ import annotations

from dataclasses import dataclass
from operator import attrgetter, is_
from typing import TYPE_CHECKING
from weakref import ReferenceType

from trilogy.core.enums import JoinType
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.datasource.datasource import Datasource

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


_CONCEPT_PARTS = attrgetter(
    "lineage",
    "grain",
    "keys",
    "pseudonyms",
    "datatype",
    "modifiers",
    "purpose",
    "derivation",
    "granularity",
)


def _concept_state(concept: Concept) -> tuple:
    """What an in-place edit of a concept moves: each part by identity (held,
    so a replacement cannot reuse its id) and each set's size."""
    return (
        *_CONCEPT_PARTS(concept),
        len(concept.pseudonyms),
        len(concept.keys or ()),
        len(concept.modifiers),
    )


def _source_state(datasource: Datasource) -> tuple:
    """`_concept_state` for a datasource and each of its columns."""
    return (
        datasource.columns,
        datasource.address,
        datasource.grain,
        datasource.where,
        datasource.non_partial_for,
        datasource.status,
        datasource.column_level_partial_addresses,
        *(
            part
            for column in datasource.columns
            for part in (column, column.alias, column.concept, column.modifiers)
        ),
        len(datasource.column_level_partial_addresses),
        *(len(column.modifiers) for column in datasource.columns),
    )


def _same_state(left: tuple, right: tuple) -> bool:
    # an equal size is not always the same int object
    return len(left) == len(right) and (
        all(map(is_, left, right))
        or all(
            now is then or (type(now) is int and now == then)
            for now, then in zip(left, right)
        )
    )


def _model_state(environment: Environment) -> tuple[tuple, ...]:
    return (
        *(_concept_state(c) for c in environment.concepts.data.values()),
        *(_source_state(d) for d in environment.datasources.values()),
    )


def _same_model(left: tuple[tuple, ...], right: tuple[tuple, ...]) -> bool:
    return len(left) == len(right) and all(map(_same_state, left, right))


@dataclass(frozen=True)
class DuplicateOrigin:
    """Where a duplicated environment came from and what both held then:
    enough to say later which of its concepts are still its parent's, so the
    parent's built baseline serves them (`query_build_caches._inherited_caches`).
    Every object named here is held, so an identity check cannot false-hit on
    a recycled id."""

    parent: ReferenceType[Environment]
    parent_stamp: tuple
    parent_state: tuple[tuple, ...]
    # this environment's own concepts at duplication, in the parent's order
    concepts: tuple[Concept, ...]
    concept_states: tuple[tuple, ...]
    source_states: tuple[tuple, ...]
    stamp_tail: tuple
    merges: tuple[tuple[str, str, JoinType], ...]


def concept_structural_signature(concept: Concept) -> tuple:
    """Declared identity of a concept: every author-layer field a build or
    downstream cache can observe. Deliberately NOT ``Concept.__eq__``, which
    is a weak name/type/grain comparison that ignores lineage, keys and
    pseudonyms (see BuildConcept's matching contract)."""
    meta = concept.metadata
    return (
        type(concept).__name__,
        concept.name,
        concept.namespace,
        str(concept.datatype),
        concept.purpose,
        concept.derivation,
        concept.granularity,
        str(concept.lineage),
        str(concept.grain),
        frozenset(concept.keys or ()),
        tuple(concept.modifiers),
        frozenset(concept.pseudonyms),
        (
            (meta.line_number, meta.concept_source, meta.description, meta.hidden)
            if meta
            else None
        ),
    )


def datasource_structural_signature(datasource: Datasource) -> tuple:
    """Declared identity of a datasource, excluding runtime state: ``status``
    flips in place at publish/persist time and must survive an identical
    redeclaration rather than reset it."""
    return (
        datasource.identifier,
        str(datasource.address),
        str(datasource.grain),
        tuple(
            (str(c.alias), c.concept.address, tuple(c.modifiers))
            for c in datasource.columns
        ),
        str(datasource.where) if datasource.where else None,
        str(datasource.non_partial_for) if datasource.non_partial_for else None,
        tuple(c.address for c in datasource.incremental_by),
        tuple(c.address for c in datasource.partition_by),
        tuple(c.address for c in datasource.freshness_by),
        datasource.freshness_probe,
        datasource.refresh_script,
        str(datasource.allowed_lag) if datasource.allowed_lag else None,
        repr(datasource.order_by) if datasource.order_by else None,
        tuple(sorted(datasource.storage.items())),
        tuple(str(a) for a in datasource.assertions),
        datasource.is_root,
        datasource.is_partial,
        frozenset(datasource.column_level_partial_addresses),
    )
