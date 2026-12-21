"""A merge's join-type narrowing passes, over its proofs and filtered branches."""

from __future__ import annotations

from collections.abc import Sequence

from trilogy.core.enums import JoinType
from trilogy.core.models.execute.datasource import SourceJoin
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import (
    ConceptPair,
    coalesced_key_groups,
    pair_matches_nulls,
)
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.grain_utility import GrainSource
from trilogy.core.processing.join_filter_narrowing import (
    narrow_subset_full_join,
    pads_beside_total,
    tighten_join_for_filtered_branch,
)
from trilogy.core.processing.join_proofs import (
    JoinProofs,
    _relation_proofs,
    downgrade_directional_join_for_proofs,
    downgrade_join_for_proofs,
    force_domain_sides,
)
from trilogy.core.processing.join_rows import preserved_sources
from trilogy.core.processing.opaque_bindings import opaque_binding_addresses
from trilogy.core.processing.utility import (
    left_deep_joins,
    padded_by,
    unpadded_join_type,
)


def narrow_join_types(
    joins: list[SourceJoin | UnnestJoin],
    proofs: JoinProofs,
    final_datasets: Sequence[GrainSource],
) -> None:
    """The planner's one narrowing decision over freshly typed joins: the
    preserving form ``get_join_type`` chose is kept only where no surviving
    row is already proven to match the preserved side."""
    by_id = {source.identifier: source for source in final_datasets}
    streams = {id(join): left for join, left in left_deep_joins(joins)}
    padded: set[str] = set()
    for index, join in enumerate(joins):
        stream = streams.get(id(join), frozenset())
        if isinstance(join, Join) and pads_beside_total(join):
            padded |= padded_by(join, stream)
            continue
        narrow_subset_full_join(
            join,
            preserved_sources(list(final_datasets), joins[:index]),
            padded,
            proofs.coalescing_keys,
            joins[:index],
        )
        own = _relation_proofs(join, proofs)
        downgrade_join_for_proofs(
            join,
            own.proofs,
            final_datasets,
            own.side_proofs,
            own.or_groups,
            stream,
            proofs.key_proofs,
            proofs.key_sources,
            proofs.coalescing_keys,
        )
        downgrade_join_for_proofs(
            join,
            own.branch_proofs,
            final_datasets,
            coalescing_keys=proofs.coalescing_keys,
        )
        force_domain_sides(join, proofs.domain_keys, stream)
        tighten_join_for_filtered_branch(
            join,
            proofs.filtered_ids,
            proofs.coalescing_keys,
            by_id,
            stream,
            proofs.padding_proofs,
        )
        if isinstance(join, Join):
            padded |= padded_by(join, stream)
    narrow_joins_read_by_inner(joins)


def narrow_directional_join_types(
    joins: list[SourceJoin | UnnestJoin],
    proofs: JoinProofs,
    final_datasets: Sequence[GrainSource],
) -> None:
    """Second narrowing step, after the directional joins' key pairs were
    pruned to their preserved source: a LEFT/RIGHT whose padded side the
    full harvest forces present is INNER."""
    streams = {id(join): left for join, left in left_deep_joins(joins)}
    for join in joins:
        own = _relation_proofs(join, proofs)
        downgrade_directional_join_for_proofs(
            join,
            own.side_proofs,
            own.or_groups,
            final_datasets,
            streams.get(id(join), frozenset()),
            proofs.key_proofs,
            proofs.key_sources,
            proofs.coalescing_keys,
        )
    narrow_joins_read_by_inner(joins)


def _pair_source_id(pair: ConceptPair) -> str:
    return pair.node.identifier


def _inner_rejected_sources(join: SourceJoin) -> set[str]:
    """Sources a plain INNER equality of ``join`` reads a key column of: a
    NULL never matches ``=``, so a row padded on that source is dropped. A
    coalesced left (several sources of one key) rejects none of them alone,
    and an opaque binding renders non-null on padded rows."""
    if join.join_type != JoinType.INNER:
        return set()
    out: set[str] = set()
    for pairs in coalesced_key_groups(join.pairs or [], _pair_source_id):
        if any(pair_matches_nulls(pair, join.modifiers) for pair in pairs):
            continue
        out.add(join.right.identifier)
        if len({pair.node.identifier for pair in pairs}) > 1:
            continue
        pair = pairs[0]
        if pair.left.address not in opaque_binding_addresses(pair.node):
            out.add(pair.node.identifier)
    return out


def narrow_joins_read_by_inner(joins: list[SourceJoin | UnnestJoin]) -> None:
    """An outer join whose padded side a later INNER equality reads keeps no
    padded row: the NULL key matches nothing there. Narrowing one join to
    INNER can prove an earlier one, so this runs to a fixpoint. It may leave
    a FULL preserving only its right side: the merge orders its sources by
    padding after every narrowing, so no key is read off the side it pads. A
    padded total keeps its FULL: it renders last."""
    changed = True
    while changed:
        changed = False
        rejected: set[str] = set()
        for join, stream in reversed(left_deep_joins(joins)):
            if isinstance(join, Join) and pads_beside_total(join):
                # its row joins last, after what the later joins filter
                continue
            new = unpadded_join_type(
                join.join_type,
                bool(stream & rejected),
                join.right.identifier in rejected,
            )
            if new != join.join_type:
                join.join_type = new
                changed = True
            rejected |= _inner_rejected_sources(join)
