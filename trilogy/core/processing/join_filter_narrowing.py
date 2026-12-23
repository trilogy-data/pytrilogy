"""Joins narrowed by a filtered branch: the population a filter keeps and the
subset full joins it closes."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace

from trilogy.core.enums import Derivation, JoinType
from trilogy.core.models.build.concept import BuildConceptArgs
from trilogy.core.models.build.condition_null_proofs import (
    gather_non_null_proofs,
    gather_or_groups,
)
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import ConceptPair
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.padding import pads_allowed
from trilogy.core.processing.grain_utility import GrainSource, _partial_addresses
from trilogy.core.processing.join_proofs import (
    _joins_a_coalescing_relation,
    _nullable_addresses,
)
from trilogy.core.processing.join_resolution import scalar_scan, single_row_source
from trilogy.core.processing.join_rows import complete_key_domain
from trilogy.core.processing.join_sides import held_region_spans
from trilogy.core.processing.utility import (
    applied_atoms,
    collect_applied_conditions,
    join_left_sources,
    unpadded_join_type,
)


@dataclass(frozen=True)
class _PartnerFacts:
    """What one side of a join knows that decides whether the other side is
    the WHERE's population."""

    partial: frozenset[str] = frozenset()
    regions: frozenset[str] = frozenset()
    filtered_regions: frozenset[str] = frozenset()
    nullable: frozenset[str] = frozenset()
    identifiers: frozenset[str] = frozenset()
    # nullable keys of a side that applied the WHERE: its NULL-keyed rows passed
    filtered_nullable: frozenset[str] = frozenset()
    # filter atoms every source of the side applied
    applied: tuple[BoolExpr, ...] = ()


def _partner_facts(
    sources: Iterable[GrainSource], filtered_ids: set[str]
) -> _PartnerFacts:
    partial: set[str] = set()
    regions: set[str] = set()
    filtered_regions: set[str] = set()
    nullable: set[str] = set()
    identifiers: set[str] = set()
    filtered_nullable: set[str] = set()
    applied: list[BoolExpr] | None = None
    for source in sources:
        identifiers.add(source.identifier)
        atoms = applied_atoms(source)
        applied = (
            atoms
            if applied is None
            else [a for a in applied if any(a == b for b in atoms)]
        )
        partial |= _partial_addresses(source)
        nullable |= _nullable_addresses(source)
        spans = held_region_spans(source)
        regions |= spans
        if source.identifier in filtered_ids:
            filtered_regions |= spans
            filtered_nullable |= _nullable_addresses(source)
    return _PartnerFacts(
        frozenset(partial),
        frozenset(regions),
        frozenset(filtered_regions),
        frozenset(nullable),
        frozenset(identifiers),
        frozenset(filtered_nullable),
        tuple(applied or ()),
    )


def _applies_all_of(source: GrainSource, partner: _PartnerFacts) -> bool:
    """The partner applied every filter `source` did, so its rows passed
    whatever narrowed `source`'s."""
    atoms = applied_atoms(source)
    return bool(atoms) and all(any(a == b for b in partner.applied) for a in atoms)


def _reads_partner(source: GrainSource, partner: _PartnerFacts) -> bool:
    """This side filters the partner's own row stream: it holds every member
    the partner has, a NULL-keyed one included, less what the WHERE rejected,
    and the null-safe pairing finds each of them."""
    return isinstance(source, QueryDatasource) and any(
        parent.identifier in partner.identifiers for parent in source.datasources
    )


def _is_filter_population(
    identifier: str,
    by_id: dict[str, GrainSource],
    filtered_ids: set[str],
    join_addresses: set[str],
    partner: _PartnerFacts,
) -> bool:
    """Whether this side's row set IS the request WHERE's population.

    It has to have applied the WHERE, and it must not owe its narrowness to
    anything else. A side joined on a region's span to a partner holding that
    region's rows covers only the members its facts bound: a row missing there
    is a member nobody referenced, not a row the WHERE rejected, and the
    partner stays preserved. A partner that applied the WHERE itself and holds a
    region's rows this side lacks keeps them on any key: they passed the
    WHERE there, and are NULL on a key absent on the region (`count(customer_id)
    by status where name = 'cat'` beside `sum(amount) by status`). A partner
    whose key is NULL on some row holds a member this side never has, whatever
    made it NULL (a `?` binding, or a join below that padded it): no key pairs
    with it, so its row passed the WHERE unless what this side applied rejects
    the all-NULL row it pads (`where customer_id is null` keeps the order with
    no customer, `where state = 'GA'` drops it), unless this side filtered the
    partner's own rows and so has that member too (`_reads_partner`). Hence
    the raw `nullable_concepts`, not their provenance."""
    if identifier not in filtered_ids:
        return False
    source = by_id.get(identifier)
    if source is None:
        return True
    if (
        join_addresses & partner.filtered_nullable
        and not _rejects_padding(source)
        and not _reads_partner(source, partner)
    ):
        return False
    # A `~` side lacks members whatever the WHERE says: a WHERE on the key
    # alone (`cust_id != 10`), or one the partner applied too (`city = 'A'`
    # on the trees beside the trees' unnested lists), filters both sides
    # alike, so its narrowness is the `~`, not the WHERE.
    partial = _partial_addresses(source)
    if (join_addresses & partial) - partner.partial and (
        _filters_only_keys(source, join_addresses) or _applies_all_of(source, partner)
    ):
        return False
    held = held_region_spans(source)
    if join_addresses & partner.regions and not join_addresses & held:
        return False
    return not partner.filtered_regions - held


def _rejects_padding(source: GrainSource) -> bool:
    """Whether a condition applied in `source` fails on a row where all of its
    columns are NULL."""
    return any(
        gather_non_null_proofs(condition) or gather_or_groups(condition)
        for condition in collect_applied_conditions(source)
    )


def _filters_only_keys(source: GrainSource, keys: set[str]) -> bool:
    """Whether every condition applied in `source` reads only the join `keys`,
    which the other side holds too: it rejects none of `source`'s own rows."""
    conditions = collect_applied_conditions(source)
    return bool(conditions) and all(
        isinstance(condition, BuildConceptArgs)
        and {c.address for c in condition.row_arguments} <= keys
        for condition in conditions
    )


def _rejects_own_padding(atoms: list[list[set[str]]] | None, keys: set[str]) -> bool:
    """Some atom fails on a row where this side is padding: each of its
    disjuncts needs a column of the side other than the coalesced `keys`,
    which a padded row reads off its partner."""
    return any(
        bool(disjuncts) and all(proof - keys for proof in disjuncts)
        for disjuncts in atoms or []
    )


def tighten_join_for_filtered_branch(
    join: SourceJoin | UnnestJoin,
    filtered_ids: set[str],
    coalescing_keys: set[str],
    by_id: dict[str, GrainSource],
    stream: frozenset[str] = frozenset(),
    padding_proofs: Mapping[str, list[list[set[str]]]] | None = None,
) -> None:
    """A side that IS the request WHERE's population must match every final
    row, so a join that null-extends it resurrects rows the WHERE rejected.
    Authored coalescing relations keep their preserving typing unless the
    WHERE that side applied rejects its padding off the key: a union keeps
    both sides' rows, then the WHERE filters them (`Rowsets.lean`,
    `where_filters_a_union_join`). `stream` is everything joined before: a
    region an earlier join brought in holds rows the right side never has
    (a bucket no order references, beside a total per customer), whichever
    side the keys are read off. A total LEFT-joined on nothing is a lookup
    under a `union join` (`_keyless_type`): the stream holds rows of a side
    its WHERE never read."""
    if not isinstance(join, Join) or not filtered_ids:
        return
    if _keyless_total_lookup(join):
        return
    join_addresses = {
        address
        for pair in join.pairs or []
        for address in (pair.left.address, pair.right.address)
    } | {concept.address for concept in join.concepts or []}
    if _joins_a_coalescing_relation(join, coalescing_keys):
        proofs = padding_proofs or {}
        join.join_type = unpadded_join_type(
            join.join_type,
            any(
                _rejects_own_padding(proofs.get(source.identifier), join_addresses)
                for source in join_left_sources(join)
            ),
            _rejects_own_padding(proofs.get(join.right.identifier), join_addresses),
        )
        return
    left_ids = {source.identifier for source in join_left_sources(join)}
    left = _partner_facts(
        (by_id[identifier] for identifier in left_ids if identifier in by_id),
        filtered_ids,
    )
    held = _partner_facts(
        (by_id[identifier] for identifier in stream if identifier in by_id),
        filtered_ids,
    )
    left = replace(
        left,
        regions=left.regions | held.regions,
        filtered_regions=left.filtered_regions | held.filtered_regions,
    )
    right = join.right
    # the left's padded total row has no partner, and survives the WHERE
    right_filtered = _is_filter_population(
        right.identifier, by_id, filtered_ids, join_addresses, left
    ) and not any(
        pads_within(s) and not _returned_by_body(s) for s in join_left_sources(join)
    )
    right_facts = _partner_facts([right], filtered_ids)
    left_filtered = any(
        _is_filter_population(
            identifier, by_id, filtered_ids, join_addresses, right_facts
        )
        for identifier in left_ids
    )
    join.join_type = unpadded_join_type(join.join_type, left_filtered, right_filtered)


def _keyless_total_lookup(join: Join) -> bool:
    return (
        join.join_type == JoinType.LEFT_OUTER
        and not join.pairs
        and not join.concepts
        and single_row_source(join.right)
    )


def pads_beside_total(join: Join) -> bool:
    """A FULL join on nothing beside a one-row total, in a select that pads:
    the WHERE filtered the population, not the total's row, which survives it
    NULL-keyed (`Population.padded_survives_beside_total`)."""
    return (
        pads_allowed()
        and join.join_type == JoinType.FULL
        and not join.pairs
        and not join.concepts
        and any(
            single_row_source(s) or scalar_scan(s)
            for s in (join.right, *join_left_sources(join))
        )
    )


def pads_within(source: GrainSource) -> bool:
    """`source` holds a row padded beside a total below it, whose keys are
    NULL: no partner on the other side has them."""
    if not isinstance(source, QueryDatasource) or not pads_allowed():
        return False
    return any(
        isinstance(j, Join) and pads_beside_total(j) for j in source.joins
    ) or any(pads_within(d) for d in source.datasources)


def _returned_by_body(source: GrainSource) -> bool:
    """A rowset body's rows, its padded one included, are what the reader's
    WHERE filters."""
    return any(c.derivation == Derivation.ROWSET for c in source.output_concepts)


def _binds_subset(source: GrainSource, address: str) -> bool:
    """`source` binds `address` as a `~` subset with no NULL key."""
    return address in _partial_addresses(source) - _nullable_addresses(source)


def narrow_subset_full_join(
    join: SourceJoin | UnnestJoin,
    alive: set[str],
    padded: set[str],
    coalescing_keys: set[str],
    prior: Sequence[SourceJoin | UnnestJoin] = (),
) -> None:
    """A FULL pads only one side when the other is `~` on every key and each
    of its rows has a partner holding the key's whole domain
    (`complete_key_domain`). A `~` right pairs with a left source whose every
    row survives (`alive`); a `~` left source pairs on every stream row only
    when no earlier join padded it. So the narrowing does not depend on which
    side the walk joined first. A NULL key (`~?`) has no partner, and an
    authored union/full relation is row intent: both stay FULL.

    A complete right beside a `~` left is not padded either when a surviving
    left equated with that `~` one holds the key's whole domain: the FULL was
    typed off the `~` partner, walked before the complete left
    (`_complete_anchor`). When that left is on every stream row, non-NULL,
    every stream row has a partner too, and the join is INNER."""
    if not isinstance(join, Join) or join.join_type != JoinType.FULL:
        return
    if not join.pairs or _joins_a_coalescing_relation(join, coalescing_keys):
        return
    anchor = _complete_anchor(join, alive, prior)
    if anchor is not None and _on_every_row(anchor, padded):
        join.join_type = JoinType.INNER
    elif anchor is not None or all(
        _binds_subset(join.right, pair.right.address)
        and pair.node.identifier in alive
        and complete_key_domain(pair.node, pair.left.address)
        for pair in join.pairs
    ):
        join.join_type = JoinType.LEFT_OUTER
    elif all(
        _binds_subset(pair.node, pair.left.address)
        and pair.node.identifier not in padded
        and not pads_within(pair.node)
        and complete_key_domain(join.right, pair.right.address)
        for pair in join.pairs
    ):
        join.join_type = JoinType.RIGHT_OUTER


def _complete_anchor(
    join: Join, alive: set[str], prior: Sequence[SourceJoin | UnnestJoin]
) -> ConceptPair | None:
    """For a join on one key, from a complete right onto a `~` left, the
    surviving complete left an earlier join equated with every other left.
    Both complete sides hold the key's whole domain, so every right row has
    a partner, and the ON reads the coalesce of the lefts, which on any
    stream row is the complete left's value or NULL beside it."""
    if len({pair.right.address for pair in join.pairs}) != 1:
        return None
    address = join.pairs[0].right.address
    if not complete_key_domain(join.right, address) or address in (
        _nullable_addresses(join.right)
    ):
        return None
    if not any(
        pair.left.address in _partial_addresses(pair.node) for pair in join.pairs
    ):
        return None
    return next(
        (
            anchor
            for anchor in join.pairs
            if anchor.node.identifier in alive
            and complete_key_domain(anchor.node, anchor.left.address)
            and all(
                other is anchor or _equated_by(prior, anchor, other)
                for other in join.pairs
            )
        ),
        None,
    )


def _on_every_row(pair: ConceptPair, padded: set[str]) -> bool:
    """No earlier join padded the left, and its key is never NULL."""
    return pair.node.identifier not in padded and pair.left.address not in (
        _nullable_addresses(pair.node)
    )


def _equated_by(
    prior: Sequence[SourceJoin | UnnestJoin], a: ConceptPair, b: ConceptPair
) -> bool:
    """Whether an earlier join paired the two lefts' reads directly."""
    reads = {(a.node.identifier, a.left.address), (b.node.identifier, b.left.address)}
    return any(
        {
            (pair.node.identifier, pair.left.address),
            (j.right.identifier, pair.right.address),
        }
        == reads
        for j in prior
        if isinstance(j, Join)
        for pair in j.pairs or []
    )
