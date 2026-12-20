"""The join walk: the order a merge's sides join in, the type of each join
(nullable, extent and value padding) and the content preservation
checked after."""

from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import replace
from functools import partial

from trilogy.core.enums import JoinType
from trilogy.core.processing.utility import PADS_LEFT_JOIN_TYPES, PADS_RIGHT_JOIN_TYPES

from .join_facts import OUTER_JOIN_TYPES, JoinFacts, JoinOrderOutput
from .join_narrowing import _narrow_covered, _narrow_gated, _narrow_rejected_padding
from .join_preservation import _inner_equated, ensure_content_preservation
from .join_rows import _full_keys
from .join_typing import get_join_type


def reduce_join_types(join_types: set[JoinType]) -> JoinType:
    if JoinType.FULL in join_types:
        return JoinType.FULL
    has_left = JoinType.LEFT_OUTER in join_types
    has_right = JoinType.RIGHT_OUTER in join_types
    if has_left and has_right:
        return JoinType.FULL
    if has_left:
        return JoinType.LEFT_OUTER
    if has_right:
        return JoinType.RIGHT_OUTER
    return JoinType.INNER


def _keyless_order(facts: JoinFacts, ds: str) -> tuple[bool, tuple[int, str]]:
    """A keyless side joins in the stated order; one holding no column of
    its own joins after."""
    others = frozenset().union(
        *(side.columns for node, side in facts.sides.items() if node != ds)
    )
    return (not facts.side(ds).columns - others, facts.rank(ds))


def _join_onto(right: str, walked: list[str], facts: JoinFacts) -> JoinOrderOutput:
    """`right` joined onto every side already walked that the plan pairs it
    with, on what the plan pairs them on. Of two lefts on the same keys, the
    one walked first is kept and the other is redundant."""
    joinkeys: dict[str, set[str]] = {}
    join_types: set[JoinType] = set()
    deduped: list[tuple[str, set[str]]] = []
    for left in walked:
        keys = set(facts.walked_pair(left, right, walked))
        if not keys:
            continue
        # A FULL-join key must keep EVERY left source that provides it: the
        # row may exist on only one of them, so the ON clause has to coalesce
        # across all (`coalesce(l1.k, l2.k) = r.k`). Non-FULL keys dedup, and
        # so does an EQUAL key both sides carry whole (`_full_keys`).
        if not _full_keys(left, right, keys, facts) and any(
            v == keys
            and not (
                keys & facts.side(left).partials and keys & facts.side(prior).partials
            )
            for prior, v in joinkeys.items()
        ):
            deduped.append((left, keys))
            continue
        join_types.add(get_join_type(left, right, keys, facts, walked))
        joinkeys[left] = keys
    return JoinOrderOutput(
        right=right,
        type=reduce_join_types(join_types),
        keys=joinkeys,
        redundant=dict(deduped),
    )


def _equate_redundant_lefts(
    join: JoinOrderOutput, joins: list[JoinOrderOutput]
) -> None:
    """A left left out as redundant beside one holding its keys reads the
    key off that one only when an earlier join equated the two on it. A join
    onto both equates them through `join.right`: the INNER join that brought
    the later one in onto the first takes the keys too
    (`Filters.gate_equates_both_lefts`)."""
    if join.type not in (JoinType.INNER, JoinType.LEFT_OUTER):
        return
    for left, keys in join.redundant.items():
        prior = next(p for p, v in join.keys.items() if v == keys)
        if _inner_equated(prior, left, keys, joins):
            continue
        for earlier in joins:
            if earlier.type == JoinType.INNER and earlier.right == left:
                if prior in earlier.keys:
                    earlier.keys[prior] |= keys
                break


def _preserved_past_inner(joins: list[JoinOrderOutput]) -> str | None:
    """The first right a join preserves against the sides walked before it
    (RIGHT OUTER) when an earlier join between them is INNER: on the right's
    rows that INNER already dropped every walked side's values wherever its
    partner missed, which no later promotion gives back."""
    inner = False
    for join in joins:
        if join.type == JoinType.RIGHT_OUTER and inner:
            return join.right
        inner = inner or (join.type == JoinType.INNER and bool(join.keys))
    return None


def resolve_join_order_v2(facts: JoinFacts) -> list[JoinOrderOutput]:
    """Order the merge's sides (`facts.sides`) into a join tree by walking
    the plan's pairings (`facts.pair_keys`): two sides pair on what it pairs
    them on, and on nothing else. Each step joins the side stated first
    (`facts.rank`) among the unjoined ones the plan pairs with a joined one;
    a side pairing with none seeds a tree only when none does. The walk
    chooses nothing itself, so the plan is deterministic across runs.

    The stated order (`_stated_order`) is shape: no term of it decides
    rows. Two facts about rows outrank it. A merge whose rows are one
    side's states that side (`facts.seed`), and the walk starts from it.
    And the walk repairs a side preserved past an INNER join among the
    sides walked before it (`_preserved_past_inner`): that
    side seeds the walk instead, so each of them hangs off its rows on its
    own pairing.
    ``ensure_content_preservation`` keeps every later join from dropping the
    rows an earlier one preserved.
    """
    output = _walk(facts, facts.seed)
    seed = None if facts.seed else _preserved_past_inner(output)
    if seed is not None:
        output = _walk(facts, seed)
    ensure_content_preservation(
        output,
        facts.axis_keys,
        facts.demanded_domains,
        {node: side.grain for node, side in facts.sides.items()},
        facts.read_through,
    )
    output = _lookups_past_padding(_read_through_lookups(output, facts.read_through))
    restore_full_join_providers(output)
    return output


def _read_through_lookups(
    joins: list[JoinOrderOutput], read_through: frozenset[tuple[str, str, str]]
) -> list[JoinOrderOutput]:
    """A FULL join of a side the stream's root read every row of
    (`JoinFacts.read_through`) is a lookup off the root, whichever left the walk
    paired it with: the side's rows the root lacks are ones its WHERE rejected,
    and preserved they come back padded (23072)."""
    if not joins or len(joins[0].lefts) != 1:
        return joins
    first = joins[0]
    root = (
        first.right if first.type == JoinType.RIGHT_OUTER else next(iter(first.lefts))
    )
    out = [first]
    for index, join in enumerate(joins[1:], 1):
        keys = set().union(*join.keys.values())
        if (
            join.type == JoinType.FULL
            and keys
            and all((root, join.right, k) in read_through for k in keys)
            and not any(
                prior.type in (JoinType.INNER, JoinType.RIGHT_OUTER)
                for prior in joins[1:index]
            )
        ):
            join = replace(join, type=JoinType.LEFT_OUTER, keys={root: keys})
        out.append(join)
    return out


def _lookups_past_padding(joins: list[JoinOrderOutput]) -> list[JoinOrderOutput]:
    """A LEFT lookup nothing later joins onto moves past a later join that
    pads the stream it reads its key off: on the padded rows the key reads
    NULL, which the lookup's own NULL group answers (`min(r.v0) by t.w0` on
    a row of `r` alone, `Rowsets.padded_key_groups_read_once`). Joined
    before, it met no padded row."""
    out = list(joins)
    for join in list(joins):
        index = out.index(join)
        rest = out[index + 1 :]
        if (
            join.type != JoinType.LEFT_OUTER
            or any(join.right in later.lefts | set(later.redundant) for later in rest)
            or not any(later.type in PADS_LEFT_JOIN_TYPES for later in rest)
        ):
            continue
        out.remove(join)
        out.append(join)
    return out


def _stitched(facts: JoinFacts, sides: Iterable[str], walked: set[str]) -> list[str]:
    """The `sides` whose stitches (`JoinFacts.stitches`) are all walked."""
    return [s for s in sides if facts.stitches.get(s, frozenset()) <= walked]


def _unawaited(
    facts: JoinFacts, sides: Iterable[str], unjoined: Collection[str]
) -> list[str]:
    """The `sides` not awaiting a guest: a side's NULL group on a guest-padded
    key stands for the rows of a side lacking that key that hosts them or
    carries a scoped join key, so it pairs only once that side has padded the
    stream (`juicy` grouped by `t.w1` holds a NULL group for rows of `r`
    alone; `min(t.w0) by r.city` for rows keyed by `t.tag` alone)."""
    return [
        side
        for side in sides
        if not any(
            (facts.side(other).hosts or facts.side(other).columns & facts.scoped_keys)
            and not facts.side(side).guest_padded & facts.side(other).columns
            for other in unjoined
            if other != side and facts.side(side).guest_padded
        )
    ]


def _paired_sides(facts: JoinFacts) -> set[str]:
    """The sides the plan pairs with another on some key."""
    return {
        side
        for pair, keys in facts.pair_keys.items()
        if len(pair) == 2 and keys
        for side in pair
    }


def _touching(facts: JoinFacts, unjoined: set[str], walked: list[str]) -> list[str]:
    """The unjoined sides the plan pairs with a walked one, those not awaiting
    a guest (`_unawaited`) when there are any."""
    touching = [
        side
        for side in unjoined
        if any(facts.walked_pair(side, left, walked) for left in walked)
    ]
    return _unawaited(facts, touching, unjoined) or touching


def _island_seeds(facts: JoinFacts, unjoined: set[str]) -> Collection[str]:
    """A NULL group on a guest-padded key stands for rows a later join pads,
    so a side awaiting that join seeds no tree unless it holds a scoped key:
    seeded, it met the guest's rows before any were padded (74623, 12995);
    keyed, it pairs on the key first (96964)."""
    unawaited = _unawaited(facts, unjoined, unjoined)
    return [
        s
        for s in unjoined
        if s in unawaited or facts.side(s).columns & facts.scoped_keys
    ] or unjoined


def _next_right(
    facts: JoinFacts, unjoined: set[str], walked: list[str], eligible_left: set[str]
) -> tuple[str, bool]:
    """The side the walk joins next, and whether it pairs with a walked one."""
    touching = _touching(facts, unjoined, walked)
    whole = [side for side in touching if facts.whole(side, walked)]
    whole = [s for s in whole if not facts.awaits_its_key(s, walked)] or whole
    seeds = _island_seeds(facts, unjoined)
    right = min(
        _stitched(facts, whole, eligible_left)
        or whole
        or _stitched(facts, touching, eligible_left)
        or touching
        or _stitched(facts, seeds, eligible_left)
        or seeds,
        key=facts.rank,
    )
    return right, bool(touching)


def _walked_join(
    right: str, walked: list[str], output: list[JoinOrderOutput], facts: JoinFacts
) -> JoinOrderOutput:
    """`right` joined onto the walked sides, narrowed against the joins so far."""
    join = _join_onto(right, walked, facts)
    _equate_redundant_lefts(join, output)
    if facts.covered:
        _narrow_covered(join, walked, output, facts)
    if facts.gated_covered:
        _narrow_gated(join, walked, output, facts)
    if facts.padded_join:
        _narrow_rejected_padding(join, facts)
    return join


def _join_unpaired(
    facts: JoinFacts, eligible_left: set[str], output: list[JoinOrderOutput]
) -> None:
    """Every side the plan pairs is joined; the rest pair with nothing, so
    they join on nothing and the keyless-join guard judges them. A one-row
    side (a `by *` total) is empty only when its input is, or a gate on it
    failed: it cross-joins, never pads."""
    for ds in sorted(
        (x for x in facts.sides if x not in eligible_left),
        key=partial(_keyless_order, facts),
    ):
        if eligible_left:
            one_row = facts.side(ds).one_row or all(
                facts.side(x).one_row for x in eligible_left
            )
            output.append(
                JoinOrderOutput(
                    left=min(eligible_left, key=facts.rank),
                    right=ds,
                    type=_keyless_type(ds, one_row, facts, eligible_left),
                    keys={},
                    matched_left=_total_beside_its_rows(ds, eligible_left, facts),
                )
            )
        eligible_left.add(ds)


def _walk(facts: JoinFacts, seed: str | None = None) -> list[JoinOrderOutput]:
    """One walk over the plan's pairings, from `seed` when given. Each step
    joins the side the merge states first (`facts.rank`) among those the plan
    pairs with a joined one on all that relates them (`JoinFacts.whole`)
    whose stitches are walked (`_stitched`), then among the rest of them;
    when it pairs none, the first of the rest seeds another island the same
    way."""
    paired = _paired_sides(facts)
    output: list[JoinOrderOutput] = []
    walked: list[str] = [seed] if seed else []
    eligible_left: set[str] = set(walked)

    while unjoined := paired - eligible_left:
        right, touching = _next_right(facts, unjoined, walked, eligible_left)
        if touching:
            output.append(_walked_join(right, walked, output, facts))
        elif eligible_left:
            # a second island: its seed joins on nothing and the keyless-join
            # guard judges it
            output.append(
                JoinOrderOutput(
                    right=right, type=_island_type(right, eligible_left, facts), keys={}
                )
            )
        eligible_left.add(right)
        walked.append(right)
    _join_unpaired(facts, eligible_left, output)
    return output


def _keyless_type(
    total: str, one_row: bool, facts: JoinFacts, walked: Collection[str]
) -> JoinType:
    """A one-row side cross-joins, never pads: empty, its input was. Not under
    a `union` or `subset` join, whose stream holds rows a total of one side
    never read (a row of `r` alone beside `avg(t.w0) by *`; 138254): there it
    is a lookup, NULL on those rows; `narrow_keyless_joins` makes a WHERE
    gate's INNER again. A stored one (`property <*>.watermark`) may be empty,
    so it is a lookup of the rows beside it: they are kept, and none are
    minted when they are empty (#1366)."""
    if not one_row:
        return _stored_scalar_type(total, facts, walked)
    if facts.padded_join and facts.side(total).one_row:
        return JoinType.LEFT_OUTER
    return JoinType.INNER


def _stored_scalar_type(
    right: str, facts: JoinFacts, walked: Collection[str]
) -> JoinType:
    """A keyless join with a single-row side on exactly one end preserves the
    other end, the one holding rows; else FULL."""
    right_scalar = facts.side(right).single_row
    if right_scalar == all(facts.side(x).single_row for x in walked):
        return JoinType.FULL
    return JoinType.LEFT_OUTER if right_scalar else JoinType.RIGHT_OUTER


def _island_type(right: str, walked: Collection[str], facts: JoinFacts) -> JoinType:
    """A second island joins on nothing: INNER, unless one side is a total
    under a padding join and the other holds rows (`_keyless_type`)."""
    totals = [facts.side(x).one_row for x in walked]
    if not facts.padded_join or facts.side(right).one_row == all(totals):
        return JoinType.INNER
    return JoinType.LEFT_OUTER if facts.side(right).one_row else JoinType.RIGHT_OUTER


def _total_beside_its_rows(
    total: str, walked: Collection[str], facts: JoinFacts
) -> bool:
    """A one-row total over a bare table, joined onto sides every row of which
    holds a row of that table: the stream having a row means the table does,
    so the total has its row and the join keeps every row of the stream."""
    table = facts.side(total).total_of
    return (
        table is not None
        and facts.side(total).one_row
        and all(table in facts.side(side).row_tables for side in walked)
    )


def restore_full_join_providers(joins: list[JoinOrderOutput]) -> None:
    """A FULL join's ON clause coalesces across every left source providing
    its keys, as `is_full_key` pre-empts for registry keys: the row may exist
    on only one of them (a customer whose orders a WHERE rejected is on the
    orders stream, not on the aggregate over them). So does any join whose
    kept provider an earlier join padded, if it preserves rows itself: on the
    padded rows the key is read off the provider left out (a product a
    user's lines name, beside a total the WHERE emptied). Read after the types are final, so a join
    `ensure_content_preservation` widened gets its providers back too;
    `prune_preserved_join_keys` drops the ones no join padded."""
    padded: set[str] = set()
    joined: set[str] = set()
    for join in joins:
        joined |= join.lefts
        if join.type == JoinType.FULL or (
            join.type in OUTER_JOIN_TYPES and padded & set(join.keys)
        ):
            for left, keys in join.redundant.items():
                join.keys.setdefault(left, keys)
        if join.type in PADS_RIGHT_JOIN_TYPES:
            padded.add(join.right)
        if join.type in PADS_LEFT_JOIN_TYPES:
            padded |= joined
        joined.add(join.right)
