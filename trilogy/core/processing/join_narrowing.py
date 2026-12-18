"""The join walk's narrowings: a covered, gated or rejected-padding join
narrowed to the rows it keeps."""

from __future__ import annotations

from trilogy.core.enums import JoinType
from trilogy.core.graph_models import address_node
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_null_proofs import padding_disjuncts
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.build.lineage import BuildRowsetItem
from trilogy.core.models.build.rowsets import rowset_of
from trilogy.core.processing import plan_trace
from trilogy.core.processing.utility import PADS_LEFT_JOIN_TYPES, PADS_RIGHT_JOIN_TYPES

from .join_facts import JoinFacts, JoinOrderOutput, SideFacts
from .join_preservation import _equated_lead, _inner_equated, _joined_onto
from .join_rows import _covered_sides
from .join_typing import _preserving, _trace_join_type, _unfiltered_copy


def _without_preserving(join_type: JoinType, sub_is_left: bool) -> JoinType:
    """`join_type` keeping none of the subset side's unmatched rows."""
    keeps_sub = PADS_RIGHT_JOIN_TYPES if sub_is_left else PADS_LEFT_JOIN_TYPES
    if join_type not in keeps_sub:
        return join_type
    if join_type == JoinType.FULL:
        return _preserving(not sub_is_left)
    return JoinType.INNER


def _keeps(join: JoinOrderOutput, left: bool) -> bool:
    """Whether `join` keeps every row of its left stream (else its right):
    it preserves that side, or each of its rows has a partner."""
    if left:
        return join.matched_left or join.type in PADS_RIGHT_JOIN_TYPES
    return join.matched_right or join.type in PADS_LEFT_JOIN_TYPES


def _intact(side: str, walked: list[str], joins: list[JoinOrderOutput]) -> bool:
    """Every row of `side` is still in the stream walked so far: no join since
    it was walked dropped one."""
    present = bool(walked) and walked[0] == side
    for join in joins:
        if join.right == side:
            if not _keeps(join, False):
                return False
            present = True
        elif present and not _keeps(join, True):
            return False
    return present


def _lookup(side: str, keys: set[str], facts: JoinFacts) -> bool:
    """`side` is keyed by the ON: a row of it the stream does not match is a
    member of the key's domain. Under a cover the covering side holds that
    member, so the row is one an earlier join dropped, not an extension the
    `~` licenses, and preserving it would bring back what the walk shed."""
    grain = facts.side(side).grain
    return bool(grain) and grain <= keys


def _grain_keys(left: str, right: str, keys: set[str], facts: JoinFacts) -> set[str]:
    """The `keys` an ON between `left` and `right` keeps: the right's grain
    alone when the ON holds all of it, since one right row per value of it
    leaves every other pair to that row (`reduce_concept_pairs`). Not a grain
    either side NULLs, which may pair null-safely and decides nothing, nor
    past a pair an author declared, which no grain implies."""
    grain = facts.side(right).grain
    if (
        not grain
        or not grain < keys
        or grain & (facts.side(left).nullables | facts.side(right).nullables)
        or (keys - grain) & facts.authored_members
    ):
        return keys
    return set(grain)


def _narrow_covered(
    join: JoinOrderOutput,
    walked: list[str],
    joins: list[JoinOrderOutput],
    facts: JoinFacts,
) -> None:
    """The planner's half of the subset proof: a join whose whole ON pairs a
    subset side with one carrying its key's whole domain keeps none of the
    subset side's unmatched rows, since it has none. A right subset side
    needs the covering left's rows all still in the stream, unless it is a
    lookup (`_lookup`) or an authored `subset` side: either's unmatched rows
    are ones an earlier join shed with their partner (95660); a subset side
    padded in earlier is kept by `ensure_content_preservation`. Of several
    lefts, the one holding every key decides (`_equated_lead`), with each
    other left covered alike unless it was joined onto the lead
    (`_joined_onto`), which leaves the ON the lead's key. A side the
    whole ON does not cover may be covered on the keys the right's grain
    keeps of it (`_grain_keys`): the ON is then those keys (`join.on`)."""
    left = _equated_lead(join, joins)
    if left is None:
        _narrow_lefts_alone(join, walked, facts)
        return
    keys = join.keys[left]
    others = [
        set(_covered_sides(other, join.right, other_keys, facts))
        for other, other_keys in join.keys.items()
        if other != left and not _joined_onto(left, other, other_keys, joins)
    ]
    whole = _covered_sides(left, join.right, keys, facts)
    kept = keys if others else _grain_keys(left, join.right, keys, facts)
    on_grain = (
        [s for s in _covered_sides(left, join.right, kept, facts) if s not in whole]
        if kept != keys
        else []
    )
    narrowed = join.type
    for sub_is_left in whole + on_grain:
        if not all(sub_is_left in covered for covered in others):
            continue
        if sub_is_left:
            join.matched_left = True
        elif _intact(left, walked, joins):
            join.matched_right = True
        elif not _lookup(join.right, keys, facts) and not facts.authored(keys):
            continue
        narrowed = _without_preserving(narrowed, sub_is_left)
        if sub_is_left in on_grain:
            join.on = frozenset(kept)
    if narrowed != join.type and plan_trace.active():
        _trace_join_type(left, join.right, keys, facts, walked, narrowed, "covered")
    join.type = narrowed


def _narrow_rejected_padding(join: JoinOrderOutput, facts: JoinFacts) -> None:
    """Under a padding join, a side past WHERE atoms the other skipped and the
    merge never re-applies, one rejecting that side's padding: a row of the
    other with no partner there is one the WHERE rejected
    (`Rowsets.padded_rows_fail_keyed_where`, 53709)."""
    lefts = list(join.keys)
    right = facts.side(join.right)
    narrowed = join.type
    if all(_rejects_its_padding(facts.side(x), right, facts) for x in lefts):
        narrowed = _without_preserving(narrowed, True)
        join.rejects_left = True
    if len(lefts) == 1 and _rejects_its_padding(right, facts.side(lefts[0]), facts):
        narrowed = _without_preserving(narrowed, False)
    if narrowed != join.type and plan_trace.active():
        _trace_join_type(lefts[0], join.right, set(), facts, [], narrowed, "rejected")
    join.type = narrowed


def _rejects_its_padding(
    rows: SideFacts, filtered: SideFacts, facts: JoinFacts
) -> bool:
    applied = facts.applied + facts.consumer_applied
    extra = [
        a
        for a in filtered.filters
        if not any(a == b for b in rows.filters) and not any(a == b for b in applied)
    ]
    return any(_null_on_padding(a, filtered) for a in extra)


def _null_on_padding(atom: BoolExpr, side: SideFacts) -> bool:
    """`atom` rejects every row `side` pads: it forces non-null a value NULL
    there, a column of the side or an aggregate keyed by columns the side
    never holds NULL in, whose NULL group is the padded rows alone."""
    by_address = {c.address: c for c in atom.row_arguments}
    proofs = padding_disjuncts(atom)
    return bool(proofs) and all(
        any(
            (c := by_address.get(a)) is not None
            and (
                isinstance(c.lineage, BuildRowsetItem)
                if not c.is_aggregate
                else _null_group_is_padding(c, side)
            )
            for a in proof
        )
        for proof in proofs
    )


def _null_group_is_padding(concept: BuildConcept, side: SideFacts) -> bool:
    """An aggregate of one rowset's columns keyed by columns `side` never holds
    NULL in: its NULL group holds only rows the side pads, where it reads NULL.
    One reading another rowset reads that rowset's values there (135371)."""
    wrapper = concept.lineage
    if not isinstance(wrapper, BuildAggregateWrapper) or not wrapper.by:
        return False
    names = {rowset_of(c) for c in wrapper.function.concept_arguments}
    return (
        len(names) == 1
        and None not in names
        and all(rowset_of(k) in names for k in wrapper.by)
        and not {address_node(k.address) for k in wrapper.by} & side.nullables
    )


def _narrow_lefts_alone(
    join: JoinOrderOutput, walked: list[str], facts: JoinFacts
) -> None:
    """Lefts that are every side walked, each joining on the same keys it
    never NULLs and each covered by the right: every row holds one of them,
    and the ON's coalesce of their keys is that left's key, so the stream
    has no unmatched row."""
    every = set().union(*join.keys.values())
    if not set(walked) <= join.keys.keys() or any(
        keys != every or keys & facts.side(left).nullables
        for left, keys in join.keys.items()
    ):
        return
    if not all(
        True in _covered_sides(left, join.right, keys, facts)
        for left, keys in join.keys.items()
    ):
        return
    join.matched_left = True
    narrowed = _without_preserving(join.type, True)
    if narrowed != join.type and plan_trace.active():
        _trace_join_type(
            walked[0], join.right, every, facts, walked, narrowed, "covered_lefts"
        )
    join.type = narrowed


def _narrow_gated(
    join: JoinOrderOutput,
    walked: list[str],
    joins: list[JoinOrderOutput],
    facts: JoinFacts,
) -> None:
    """A join keeping the unfiltered side of a pair whose filtered side holds
    the key of each unfiltered row its extra filters pass
    (`JoinFacts.gated_covered`), read off it or a side an earlier INNER
    equated it with on the key: the merge or every consumer re-applies those
    filters after its joins (`_unfiltered_copy`), so INNER drops only rows a
    WHERE drops. Several lefts only where the ON reads as one
    (`_equated_lead`): otherwise they coalesce their keys. A filtered right
    is within its unfiltered rows besides (`_gated_within`)."""
    left = _equated_lead(join, joins)
    if left is None:
        return
    keys = join.keys[left]
    for sub_is_left in (True, False):
        if not _gated_keys(left, join.right, keys, sub_is_left, joins, facts) and not (
            not sub_is_left
            and _gated_within(left, join.right, keys, walked, joins, facts)
        ):
            continue
        narrowed = _without_preserving(join.type, sub_is_left)
        if narrowed != join.type and plan_trace.active():
            _trace_join_type(left, join.right, keys, facts, [], narrowed, "gated")
        join.type = narrowed


def _gated_within(
    left: str,
    right: str,
    keys: set[str],
    walked: list[str],
    joins: list[JoinOrderOutput],
    facts: JoinFacts,
) -> bool:
    """`right` reads the stream of a side whose every row is still walked past
    extra filters (`JoinFacts.gated_covered`), so each key of it is one of
    that side's: read off `left`, or a side an INNER equated `left` with on
    it. A key `right` NULLs may pair null-safely, which proves nothing."""
    return bool(keys) and all(
        key not in facts.side(right).nullables
        and any(
            (witness, right, key) in facts.gated_covered
            and _intact(witness, walked, joins)
            and (witness == left or _inner_equated(left, witness, {key}, joins))
            for witness in facts.sides
        )
        for key in keys
    )


def _gated_keys(
    left: str,
    right: str,
    keys: set[str],
    sub_is_left: bool,
    joins: list[JoinOrderOutput],
    facts: JoinFacts,
) -> bool:
    """Each key read off `left`'s unfiltered rows, or a witness an INNER
    equated them with, which only a key `rows` never NULLs speaks for: the
    witness may pair a NULL null-safely that this join's own pair does not."""
    rows, filtered = (left, right) if sub_is_left else (right, left)
    return bool(keys) and all(
        any(
            (witness, filtered, key) in facts.gated_covered
            and _unfiltered_copy(
                facts.side(witness),
                facts.side(filtered),
                facts.applied + facts.consumer_applied,
            )
            is True
            for witness in facts.sides
            if witness == rows
            or key not in facts.side(rows).nullables
            and _inner_equated(rows, witness, {key}, joins)
        )
        for key in keys
    )
