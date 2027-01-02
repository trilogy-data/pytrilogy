"""Join downgrades a merge proves: the proofs a join's sides carry and the
join types they settle."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace

from trilogy.core.enums import JoinType
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.execute.datasource import SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.grain_utility import (
    GrainSource,
    _coalesced_beside,
    _datasource_addresses,
    _exclusive_addresses,
    _join_key_addresses,
    _key_tuple_forced,
    _keys_force,
    _left_join_addresses,
    _left_join_sources,
    _opaque_addresses,
    _partial_addresses,
    _side_forced,
    _stream_sources,
    _unprovable_addresses,
)
from trilogy.core.processing.join_facts import OUTER_JOIN_TYPES
from trilogy.core.processing.join_rows import complete_key_domain
from trilogy.core.processing.utility import join_left_sources, unpadded_join_type


def _partial_keys(sources: list[GrainSource], keys: set[str]) -> set[str]:
    """The keys a side binds partially (a `~` scan, an unnest dropping empty
    arrays): it lacks values the other side holds, so a non-null key proves
    no match there (`Rewrite.key_proof_keeps_lookup_gap`)."""
    return {k for source in sources for k in keys & _partial_addresses(source)}


@dataclass(frozen=True)
class JoinProofs:
    """What the merge knows, before its joins are typed, about which sides
    every surviving row must match.

    ``proofs`` (this node's own WHERE, null-propagating atoms only) and
    ``branch_proofs`` (filters applied inside its branches) are the
    conservative harvest a FULL needs: a FULL's merged key renders as a
    cross-side COALESCE, so ``IS NOT NULL`` on it proves neither side.
    ``side_proofs`` and ``or_groups`` are the full harvest (``IS NOT NULL``,
    ``BETWEEN``, OR-of-ANDs) for a LEFT/RIGHT, whose padded side is one
    materialized relation. ``key_proofs`` are columns a consumer's join
    equality reads: a row NULL there reaches no consumer, so they force a
    side through any column it alone holds, partial or not, and through a
    join key ``key_sources`` says the merge rendered off that side alone.
    ``filtered_ids`` are the sources that applied an
    atom of the request WHERE this merge does not re-render, so each final
    row must have a match there; ``coalescing_keys`` are authored union/full
    relation keys whose preserving typing is row intent and stands, except
    beside a side whose ``padding_proofs`` reject its padding."""

    proofs: set[str] = field(default_factory=set)
    branch_proofs: set[str] = field(default_factory=set)
    side_proofs: set[str] = field(default_factory=set)
    or_groups: list[list[set[str]]] = field(default_factory=list)
    key_proofs: set[str] = field(default_factory=set)
    key_sources: Mapping[str, str] = field(default_factory=dict)
    filtered_ids: set[str] = field(default_factory=set)
    # the atoms the merge tests itself
    rendered: tuple[BoolExpr, ...] = ()
    # per filtered source, each request atom it applied as the proof sets of
    # its disjuncts (`padding_disjuncts`)
    padding_proofs: Mapping[str, list[list[set[str]]]] = field(default_factory=dict)
    coalescing_keys: set[str] = field(default_factory=set)
    # every statement-scoped relation key: a `subset` one reads as the joined
    # key too, so a WHERE on it proves no endpoint present
    relation_keys: set[str] = field(default_factory=set)
    domain_keys: set[str] = field(default_factory=set)


def _paired_key_reads(
    join: Join,
    side: Sequence[GrainSource],
    left_sources: Sequence[GrainSource],
    key_proofs: set[str],
    key_sources: Mapping[str, str],
) -> set[str]:
    """The consumer-rejected keys that force ``side`` as a WHERE proof on the
    key tuple does (`_side_forced`): read off a source this join equates on
    the key, NULL nowhere else; the same concept on both sides (a declared
    pairing such as a subset join holds no domain in common); and complete
    on ``side``, so a non-null value has a match there."""
    if join.pairs:
        same = {p.left.address for p in join.pairs if p.left.address == p.right.address}
        readers = {pair.node.identifier for pair in join.pairs}
    else:
        same = {concept.address for concept in join.concepts or []}
        readers = {source.identifier for source in left_sources}
    readers.add(join.right.identifier)
    partial = set().union(*(_partial_addresses(source) for source in side))
    return {a for a in (key_proofs & same) - partial if key_sources.get(a) in readers}


@dataclass(frozen=True)
class _ProofHarvest:
    """What a merge proves of the rows its FULL joins must keep."""

    proofs: set[str]
    side_proofs: set[str]
    or_groups: list[list[set[str]]]
    key_proofs: set[str]
    key_sources: Mapping[str, str]
    coalescing_keys: frozenset[str] | set[str]


@dataclass(frozen=True)
class _OuterSide:
    """One side of a FULL join: its own sources (the right, or the sources the
    ON clause reads on the left), every source its padded row is NULL on, its
    join keys, its addresses and those only it holds among the merge's
    datasets."""

    sources: list[GrainSource]
    streamed: list[GrainSource]
    keys: set[str]
    addresses: set[str]
    exclusive: set[str]


def _outer_side(
    sources: list[GrainSource],
    streamed: list[GrainSource],
    keys: set[str],
    addresses: set[str],
    final_datasets: Sequence[GrainSource],
) -> _OuterSide:
    return _OuterSide(
        sources,
        streamed,
        keys,
        addresses,
        _exclusive_addresses(streamed, final_datasets),
    )


def _side_present(
    side: _OuterSide,
    other: _OuterSide,
    harvest: _ProofHarvest,
    join: SourceJoin,
    left_sources: list[GrainSource],
    final_datasets: Sequence[GrainSource],
) -> bool:
    """Whether the harvest forces `side` present on every surviving row."""
    h = harvest
    only = (side.addresses - other.addresses) - _unprovable_addresses(side.sources)
    # a `union` key renders as the coalesce: no side holds it alone
    held = side.exclusive - _coalesced_beside(
        side.exclusive, h.coalescing_keys, other.exclusive
    )
    keyed = h.proofs | _paired_key_reads(
        join, side.streamed, left_sources, h.key_proofs, h.key_sources
    )
    partial = _partial_keys(side.sources, side.keys)
    return (
        _side_forced(
            keyed, [], only, side.keys, partial | (side.keys & h.coalescing_keys)
        )
        or _side_forced(
            h.side_proofs | h.proofs,
            h.or_groups,
            held,
            set(),
            _unprovable_addresses(side.streamed),
        )
        or _side_forced(
            h.side_proofs, h.or_groups, held, set(), _opaque_addresses(side.streamed)
        )
        or _key_tuple_forced(
            h.side_proofs,
            side.keys,
            partial | _coalesced_beside(side.keys, h.coalescing_keys, other.exclusive),
        )
        or _keys_force(h.key_proofs, join, side.streamed, final_datasets, h.key_sources)
    )


def downgrade_join_for_proofs(
    join: SourceJoin | UnnestJoin,
    proofs: set[str],
    final_datasets: Sequence[GrainSource],
    side_proofs: set[str] | None = None,
    or_groups: list[list[set[str]]] | None = None,
    stream: frozenset[str] = frozenset(),
    key_proofs: set[str] | None = None,
    key_sources: Mapping[str, str] | None = None,
    coalescing_keys: frozenset[str] | set[str] = frozenset(),
) -> None:
    """Narrow a FULL when ``proofs`` (concepts forced non-null in every
    surviving row) rule out the padded rows it preserves: only the side
    whose proof holds is kept, both forced is INNER. A side-only column
    bound partially or opaquely proves nothing (``_unprovable_addresses``):
    a value the region domain carries is partial on the solid stream, and a
    WHERE over it keeps the domain's rows. The key tuple forces a side only
    where it binds every key completely (`_partial_keys`). A key read off the
    join's own rows proves no side of a `union` key, which neither side holds
    every value of (a non-NULL coalesced key is either side's,
    `Rowsets.side_gate_keeps_its_side`); a WHERE proof on the key's own side
    still forces it.

    ``side_proofs`` and ``or_groups`` are the full harvest (``IS NOT NULL``
    included). They prove a side only through a column no other dataset of
    the merge holds: such a column renders off that side alone, so no
    coalesce masks its padded NULL."""
    if not isinstance(join, Join):
        return
    harvest = _ProofHarvest(
        proofs,
        side_proofs or set(),
        or_groups or [],
        key_proofs or set(),
        key_sources or {},
        coalescing_keys,
    )
    if join.join_type not in OUTER_JOIN_TYPES or not (
        proofs or harvest.side_proofs or harvest.or_groups or harvest.key_proofs
    ):
        return
    left_keys, right_keys = _join_key_addresses(join)
    left_sources = _left_join_sources(join, final_datasets)
    left = _outer_side(
        left_sources,
        _stream_sources(join, final_datasets, stream),
        left_keys,
        _left_join_addresses(join, final_datasets),
        final_datasets,
    )
    right = _outer_side(
        [join.right],
        [join.right],
        right_keys,
        _datasource_addresses(join.right),
        final_datasets,
    )
    left_forced = _side_present(
        left, right, harvest, join, left_sources, final_datasets
    )
    right_forced = _side_present(
        right, left, harvest, join, left_sources, final_datasets
    )
    join.join_type = unpadded_join_type(join.join_type, left_forced, right_forced)


def downgrade_directional_join_for_proofs(
    join: SourceJoin | UnnestJoin,
    proofs: set[str],
    or_groups: list[list[set[str]]],
    final_datasets: Sequence[GrainSource],
    stream: frozenset[str] = frozenset(),
    key_proofs: frozenset[str] | set[str] = frozenset(),
    key_sources: Mapping[str, str] | None = None,
    coalescing_keys: frozenset[str] | set[str] = frozenset(),
) -> None:
    """A LEFT/RIGHT whose padded side is forced present by ``proofs`` keeps
    no padded row, so it is INNER. Partial and opaque bindings on the padded
    side prove nothing (``_unprovable_addresses``), nor does a `union` key
    beside a preserved side showing columns of its own (`_coalesced_beside`)."""
    if not isinstance(join, Join):
        return
    if join.join_type not in (JoinType.LEFT_OUTER, JoinType.RIGHT_OUTER):
        return
    if not proofs and not or_groups and not key_proofs:
        return
    left_keys, right_keys = _join_key_addresses(join)
    left_all = _left_join_addresses(join, final_datasets)
    right_all = _datasource_addresses(join.right)
    padded_only, padded_keys, padded_sources = (
        (right_all - left_all, right_keys, [join.right])
        if join.join_type == JoinType.LEFT_OUTER
        else (left_all - right_all, left_keys, _left_join_sources(join, final_datasets))
    )
    kept_sources = (
        _stream_sources(join, final_datasets, stream)
        if join.join_type == JoinType.LEFT_OUTER
        else [join.right]
    )
    if join.join_type == JoinType.RIGHT_OUTER:
        padded_sources = _stream_sources(join, final_datasets, stream)
        padded_only |= _exclusive_addresses(padded_sources, final_datasets)
    if (
        _side_forced(
            proofs,
            or_groups,
            padded_only,
            padded_keys,
            _unprovable_addresses(padded_sources)
            | _coalesced_beside(
                padded_keys,
                coalescing_keys,
                _exclusive_addresses(kept_sources, final_datasets),
            ),
        )
        or _side_forced(
            proofs,
            or_groups,
            _exclusive_addresses(padded_sources, final_datasets),
            set(),
            _opaque_addresses(padded_sources),
        )
        or _keys_force(
            key_proofs, join, padded_sources, final_datasets, key_sources or {}
        )
    ):
        join.join_type = JoinType.INNER


def _nullable_addresses(source: GrainSource) -> frozenset[str]:
    return frozenset(c.address for c in source.nullable_concepts)


def _joins_a_coalescing_relation(join: SourceJoin, coalescing_keys: set[str]) -> bool:
    """The join is an authored union/full relation's own pairing: it crosses
    the relation's two endpoints, or names a member with no pairing to read.
    Two sources of ONE endpoint (a filtered scan beside a value keyed on the
    same key) are not the relation, nor are two sides that each already hold
    both members (a filtered copy of the paired stream joined back to it):
    the relation was paired below them."""
    pairs = join.pairs or []
    if not pairs:
        return bool({c.address for c in join.concepts or []} & coalescing_keys)
    held = [
        _datasource_addresses(source)
        for source in (*join_left_sources(join), join.right)
    ]
    return any(
        pair.left.address != pair.right.address
        and {pair.left.address, pair.right.address} & coalescing_keys
        and not all({pair.left.address, pair.right.address} <= h for h in held)
        for pair in pairs
    )


def force_domain_sides(
    join: SourceJoin | UnnestJoin, domain_keys: set[str], stream: frozenset[str]
) -> None:
    """A consumer matches ``domain_keys`` only to the concept's own values
    (`consumer_proofs.join_rejections`). A row this join pads on a side
    carrying every value of the concept holds a key that side lacks (another
    concept's value it was paired with) or NULL, and no consumer matches it.
    Only a join on that one key: a row a composite key leaves unmatched may
    hold a value of each key the side has."""
    if not isinstance(join, Join) or not domain_keys or len(join.pairs or []) != 1:
        return
    pair = join.pairs[0]
    left_forced = (
        pair.left.address in domain_keys
        and stream == {pair.node.identifier}
        and complete_key_domain(pair.node, pair.left.address)
    )
    right_forced = pair.right.address in domain_keys and complete_key_domain(
        join.right, pair.right.address
    )
    join.join_type = unpadded_join_type(join.join_type, left_forced, right_forced)


def _relation_proofs(join: SourceJoin | UnnestJoin, proofs: JoinProofs) -> JoinProofs:
    """The proofs that may narrow `join`. An authored union/full relation's own
    pairing reads its key as the coalesce of the two endpoints, so a WHERE on
    that key (`r.k = 'y'`) proves neither endpoint present there; it still
    rejects a row a later join pads with no key at all. So it does beside an
    atom that passes a NULL (`r.v0 is null and r.k = 'y'`): a row of `t`
    alone holds the key and passes that atom."""
    relation = proofs.coalescing_keys | proofs.relation_keys
    if not isinstance(join, Join) or not _joins_a_coalescing_relation(join, relation):
        return proofs
    keys = {
        address
        for pair in join.pairs or []
        for address in (pair.left.address, pair.right.address)
    } & relation
    if not keys:
        return proofs
    groups = [[d - keys for d in group] for group in proofs.or_groups]
    return replace(
        proofs,
        proofs=proofs.proofs - keys,
        branch_proofs=proofs.branch_proofs - keys,
        side_proofs=proofs.side_proofs - keys,
        or_groups=[group for group in groups if all(group)],
    )
