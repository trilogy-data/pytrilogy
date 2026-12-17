"""What each side of a join carries: its concept providers."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from functools import cached_property

from trilogy.core.domain_graph import DomainGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.processing.utility import applied_atoms, padded_sources

from .join_facts import DataSource
from .join_rows import (
    _COMPLETENESS_TRANSFERRING,
    _carries_every_value,
    _same_atoms,
    leaf_tables,
    preserved_sources,
)


def key_providers(
    ds: DataSource,
    address: str,
    relation_stamps: Collection[str] = frozenset(),
    computed: bool = False,
) -> frozenset[str]:
    """The leaf tables binding ``address`` complete whose every row passing
    this source's filters is still in it: the key's values here are theirs.
    Empty when a LIMIT, a `~` stamp or a join drops a row of every one. Under
    `computed`, a source emitting the key where none of those survives (it
    derives the key, or its joins drop rows of every table binding it) is
    the leaf: two reads of every row of that one source read one value
    set, where no join pads it (`_computed_unpadded`)."""
    stamped = any(c.address == address for c in ds.partial_concepts)
    if isinstance(ds, BuildDatasource):
        binds = any(c.address == address for c in ds.output_concepts)
        if stamped or ds.non_partial_for is not None or not binds:
            return frozenset()
        return frozenset({ds.identifier})
    if (stamped and address not in relation_stamps) or ds.limit is not None:
        return frozenset()
    preserved = preserved_sources(ds.datasources, ds.joins)
    padded = padded_sources(ds.joins) if computed else set()
    out: frozenset[str] = frozenset().union(
        *(
            _computed_unpadded(
                sub, key_providers(sub, address, relation_stamps, computed), padded
            )
            for sub in ds.datasources
            if sub.identifier in preserved
        )
    )
    if out or not computed:
        return out
    if any(c.address == address for c in ds.output_concepts):
        return frozenset({ds.identifier})
    return out


def _computed_unpadded(
    sub: DataSource, found: frozenset[str], padded: Collection[str]
) -> frozenset[str]:
    """`found` unless it names a source computing the key (no leaf table) and
    a join pads `sub`: a row with `sub` padded holds a NULL key that source
    never computed (`derived_attribute` in the null-group matrix)."""
    if sub.identifier in padded and found - leaf_tables(sub):
        return frozenset()
    return found


def _concept_providers(
    datasource: DataSource, concept: BuildConcept, relation_stamps: Collection[str]
) -> frozenset[str]:
    """`key_providers`, through BASIC and ROWSET lineage, else the source
    deriving the key (`computed`)."""
    out = key_providers(datasource, concept.address, relation_stamps)
    if out:
        return out
    if concept.derivation in _COMPLETENESS_TRANSFERRING:
        args = [
            _concept_providers(datasource, arg, relation_stamps)
            for arg in concept.concept_arguments
        ]
        if args and all(args):
            return frozenset().union(*args)
    return key_providers(datasource, concept.address, relation_stamps, computed=True)


@dataclass
class _Carries:
    """`_carries_every_value` per (side, key), memoized across the pairs."""

    nodes: Mapping[str, DataSource]
    concepts: Mapping[tuple[str, str], BuildConcept]
    graph: DomainGraph
    memo: dict[tuple[str, str, bool], bool] = field(default_factory=dict)
    atoms: dict[str, list[BoolExpr]] = field(default_factory=dict)
    filter_memo: dict[tuple[str, str], bool] = field(default_factory=dict)
    leaves: dict[str, frozenset[str]] = field(default_factory=dict)

    @cached_property
    def relation_stamps(self) -> frozenset[str]:
        return frozenset(self.graph.subset_sources())

    def _atoms(self, side: str) -> list[BoolExpr]:
        if side not in self.atoms:
            self.atoms[side] = applied_atoms(self.nodes[side])
        return self.atoms[side]

    def same_filters(self, a: str, b: str) -> bool:
        """`_same_filters` of two sides, walked once per side and pair."""
        entry = (a, b)
        if entry not in self.filter_memo:
            self.filter_memo[entry] = self.filter_memo[(b, a)] = _same_atoms(
                self._atoms(a), self._atoms(b)
            )
        return self.filter_memo[entry]

    def same_leaves(self, a: str, b: str) -> bool:
        for side in (a, b):
            if side not in self.leaves:
                self.leaves[side] = leaf_tables(self.nodes[side])
        return self.leaves[a] == self.leaves[b]

    def same_rows(self, a: str, b: str) -> bool:
        """Both sides read the same tables through the same filters, so a
        NULL key group one holds the other holds too."""
        return self.same_leaves(a, b) and self.same_filters(a, b)

    def providers(self, side: str, key: str) -> frozenset[str]:
        return _concept_providers(
            self.nodes[side], self.concepts[(side, key)], self.relation_stamps
        )

    def __call__(self, side: str, key: str, boundaries: bool = True) -> bool:
        entry = (side, key, boundaries)
        if entry not in self.memo:
            self.memo[entry] = _carries_every_value(
                self.nodes[side],
                self.concepts[(side, key)],
                boundaries,
                self.relation_stamps,
                graph=self.graph,
            )
        return self.memo[entry]
