"""A join's key pairs: one pair of concepts (`ConceptPair`), its null-safe
modifiers, and the key groups a join's pairs coalesce and preserve."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Generic, TypeVar

from trilogy.core.enums import Modifier
from trilogy.core.models.build.concept import BuildConcept

NodeT = TypeVar("NodeT")


OtherNodeT = TypeVar("OtherNodeT")


@dataclass
class ConceptPair(Generic[NodeT]):
    """`left`, read off `node`, equals `right` on the join's right side."""

    left: BuildConcept
    right: BuildConcept
    node: NodeT
    modifiers: list[Modifier] = field(default_factory=list)

    @property
    def is_partial(self):
        return Modifier.PARTIAL in self.modifiers

    @property
    def is_nullable(self):
        return Modifier.NULLABLE in self.modifiers


def pair_modifiers(
    pair: ConceptPair, join_modifiers: list[Modifier] | None = None
) -> list[Modifier]:
    """Every modifier the rendered comparison of `pair` honours: the pair's,
    each side concept's and the join's."""
    return (
        pair.modifiers
        + (pair.left.modifiers or [])
        + (pair.right.modifiers or [])
        + (join_modifiers or [])
    )


def pair_matches_nulls(
    pair: ConceptPair, join_modifiers: list[Modifier] | None = None
) -> bool:
    """`pair` renders null-safe: a NULL on one side can pair with one on the
    other."""
    return Modifier.NULLABLE in pair_modifiers(pair, join_modifiers)


PairT = TypeVar("PairT", bound=ConceptPair)


def coalesced_key_groups(
    pairs: Iterable[PairT], side: Callable[[PairT], str]
) -> list[list[PairT]]:
    """Pairs by the key they equate: several left sides of one key render
    `coalesce(a.k, b.k) = c.k`, any one of which may be the padded NULL. The
    sides may spell it differently (`c.ck`, `w.wk` beside `s.sk`, members of
    one `union` relation) when each side spells it once; a side equating two
    of its columns to the key holds two keys."""
    by_right: dict[str, dict[str, list[PairT]]] = {}
    for pair in pairs:
        by_right.setdefault(pair.right.address, {}).setdefault(
            pair.left.address, []
        ).append(pair)
    groups: list[list[PairT]] = []
    for by_left in by_right.values():
        sides = [side(pair) for group in by_left.values() for pair in group]
        if len(by_left) > 1 and len(sides) == len(set(sides)):
            groups.append([pair for group in by_left.values() for pair in group])
        else:
            groups.extend(by_left.values())
    return groups


def preserved_key_pairs(
    pairs: Iterable[PairT],
    padded: set[str],
    source: Callable[[PairT], str],
    rank: Callable[[PairT], str] | None = None,
) -> list[PairT]:
    """Each coalesced key read off one side no earlier join pads, which equals
    the key on every row; with every side padded the coalesce IS the key.
    The side kept is the least by `rank`, by default its `source`."""
    out: list[PairT] = []
    for group in coalesced_key_groups(pairs, source):
        preserved = [pair for pair in group if source(pair) not in padded]
        if len(group) == 1 or not preserved:
            out.extend(group)
            continue
        out.append(min(preserved, key=rank or source))
    return out
