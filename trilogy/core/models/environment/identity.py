"""What a concept or a datasource declares: its structural signature, and
the state a duplicated environment compares against its origin."""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from itertools import chain
from operator import attrgetter, is_, is_not, ne
from typing import TYPE_CHECKING
from weakref import ReferenceType

from trilogy.core.enums import JoinType
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.datasource.datasource import Datasource

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


_CONCEPT_FIELDS = (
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
_CONCEPT_PARTS = attrgetter(*_CONCEPT_FIELDS)
_SOURCE_PARTS = attrgetter(
    "columns",
    "address",
    "grain",
    "where",
    "non_partial_for",
    "status",
    "column_level_partial_addresses",
)
_COLUMN_PARTS = attrgetter("alias", "concept", "modifiers")


@dataclass(frozen=True)
class HeldState:
    """What an in-place edit of some objects moves: each part by identity
    (held, so a replacement cannot reuse its id) and each collection's size.
    Flat, so comparing two is one pass that runs no Python per object."""

    parts: tuple
    sizes: tuple[int, ...]

    def same(self, other: HeldState) -> bool:
        return (
            len(self.parts) == len(other.parts)
            and self.sizes == other.sizes
            and all(map(is_, self.parts, other.parts))
        )


def concept_state(concepts: Collection[Concept]) -> HeldState:
    return HeldState(
        parts=tuple(chain.from_iterable(map(_CONCEPT_PARTS, concepts))),
        sizes=(
            *[len(c.pseudonyms) for c in concepts],
            *[len(c.keys or ()) for c in concepts],
            *[len(c.modifiers) for c in concepts],
        ),
    )


def edited_concepts(now: HeldState, then: HeldState) -> set[int]:
    """Positions of the concepts edited between two states of one list."""
    if now.same(then):
        return set()
    width = len(_CONCEPT_FIELDS)
    count = len(now.parts) // width
    moved = map(is_not, now.parts, then.parts)
    resized = map(ne, now.sizes, then.sizes)
    return {i // width for i, hit in enumerate(moved) if hit} | {
        i % count for i, hit in enumerate(resized) if hit
    }


def source_state(datasources: Collection[Datasource]) -> HeldState:
    """`concept_state` for datasources and each of their columns."""
    columns = [column for d in datasources for column in d.columns]
    return HeldState(
        parts=(
            *chain.from_iterable(map(_SOURCE_PARTS, datasources)),
            *columns,
            *chain.from_iterable(map(_COLUMN_PARTS, columns)),
        ),
        sizes=(
            *[len(d.columns) for d in datasources],
            *[len(d.column_level_partial_addresses) for d in datasources],
            *[len(column.modifiers) for column in columns],
        ),
    )


@dataclass(frozen=True)
class DuplicateOrigin:
    """Where a duplicated environment came from and what both held then:
    enough to say later which of its concepts are still its parent's, so the
    parent's built baseline serves them (`query_build_caches._inherited_caches`).
    Every object named here is held, so an identity check cannot false-hit on
    a recycled id."""

    parent: ReferenceType[Environment]
    parent_stamp: tuple
    parent_concepts: HeldState
    parent_sources: HeldState
    # this environment's own concepts at duplication, in the parent's order
    concepts: tuple[Concept, ...]
    concept_state: HeldState
    source_state: HeldState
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
