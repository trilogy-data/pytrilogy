"""A join's type: what each side pads (nullable, extent and value padding)
and the type that follows."""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import replace

from trilogy.core.enums import JoinType
from trilogy.core.graph_models import address_node
from trilogy.core.models.build.condition_null_proofs import non_null_proofs
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.processing import plan_trace
from trilogy.core.processing.condition_absence import args_holding_on_absent

from .join_facts import JoinFacts, SideFacts, whole_groups
from .join_rows import _full_keys, _pads_for_different_members, _passed_all


def _preserving(left: bool) -> JoinType:
    """The directional join keeping the left side's rows, else the right's."""
    return JoinType.LEFT_OUTER if left else JoinType.RIGHT_OUTER


def _is_nullable_grain_aligned_merge(
    left: SideFacts, right: SideFacts, all_connecting_keys: set[str]
) -> bool:
    """Both sides are complete group-sets at the merge grain (each side's
    grain sits within the connecting keys, so each row is a result in its own
    right rather than feeder content for the other side) and no side can pair
    completely on intact keys. Only extent nullability (a `?` binding, outer
    join padding) weakens a domain claim; when the keys free of it still cover
    one side's grain, that side's intact claim makes the pairing total (a
    value-nullable attribute riding a solid key that determines it) and the
    ordinary directional/INNER typing stands."""
    if not (
        left.grain
        and right.grain
        and left.grain <= all_connecting_keys
        and right.grain <= all_connecting_keys
    ):
        return False
    solid = all_connecting_keys - left.extent_nullables - right.extent_nullables
    return not (left.grain <= solid or right.grain <= solid)


def _unpaired_value_nulls(
    keys: set[str], held: frozenset[str], feeder: SideFacts, holder: SideFacts
) -> bool:
    """A NULL the feeder carries on a join key with nothing to pair it.

    On the region's own key (``held``) an extent NULL always vetoes: a guest
    names no member. Otherwise a value NULL vetoes only when the holder has no
    value NULL of its own, since two value NULLs pair null-safely. A key the
    feeder NULLs for a `~?` guest pairs only with a holder padded for the same
    guests."""
    for key in keys:
        feeder_value = key in feeder.value_nullables
        feeder_extent = key in feeder.extent_nullables
        if not (feeder_value or feeder_extent):
            continue
        if key in held and feeder_extent:
            return True
        if key in feeder.guest_padded:
            if key not in holder.guest_padded:
                return True
            continue
        if not (feeder_value and key in holder.value_nullables):
            return True
    return False


def _sole_host(left: str, right: str, keys: set[str], facts: JoinFacts) -> str | None:
    """The side that ALONE hosts the node's extension rows, when there is one.

    Preservation exists to keep those rows, and they ride the HOST: the side
    covering every `~`-licensed key the node emits (or the node's grain when
    none are in play). The other side is then a feeder whose unmatched rows
    carry no reachable content. Symmetric or absent hosting, and an authored
    axis, leave the typing to the rules below.
    """
    if facts.authored(keys):
        return None
    left_hosts = facts.side(left).hosts
    if left_hosts == facts.side(right).hosts:
        return None
    return left if left_hosts else right


def _holds_another_family(
    held: frozenset[str], sides: Collection[str], facts: JoinFacts
) -> bool:
    """Some side holds a region other than the one ``held`` spans. Counted
    over the plan's regions, not the spans held: one composite-key region
    contributes every span of its grain."""
    theirs: frozenset[str] = frozenset().union(
        *(facts.side(side).held_spans for side in sides)
    )
    return any(
        region & theirs and not region & held for region in facts.region_partition
    )


def _region_contract_join(
    left: str, right: str, keys: set[str], facts: JoinFacts, joined: Collection[str]
) -> tuple[JoinType | None, bool]:
    """The region contract: a side holding a region's rows, joined on that
    region's span, is preserved; the other side is too only where its key
    carries a value NULL (a guest order), else its unmatched rows are members
    nobody referenced.

    Returns the type when the contract decides the pair, and whether hosting
    is suppressed for the rules below: two holders of one region (its domain
    and a reader of it) pair on what they hold, and neither out-hosts the
    other by its bindings.
    """
    if facts.authored(keys):
        return None, False
    left_facts, right_facts = facts.side(left), facts.side(right)
    left_holds = bool(left_facts.held_spans & keys)
    right_holds = bool(right_facts.held_spans & keys)
    if left_holds and right_holds:
        return None, True
    if not (left_holds or right_holds):
        return None, False
    holder, feeder = (
        (left_facts, right_facts) if left_holds else (right_facts, left_facts)
    )
    # Another family's extension rows are NULL on this key, so only FULL
    # keeps them, and only the stream joined against the holder can carry
    # them: the side being added when the holder is already joined (whatever
    # else is joined rides the preserved side), everything joined when the
    # holder is the one being added.
    against = {right} if left_holds else {left, *joined}
    if _unpaired_value_nulls(
        keys, holder.held_spans, feeder, holder
    ) or _holds_another_family(holder.held_spans & keys, against, facts):
        return JoinType.FULL, False
    return _preserving(left_holds), False


def _bound_alike(left: SideFacts, right: SideFacts, key: str) -> bool:
    """Both sides bind `key` through the same leaf `~` columns, neither alone
    holding a region's rows: the cities of no tree stand in regions the trees'
    cities do not."""
    bound = left.span_bindings.get(key)
    return (
        bool(bound)
        and bound == right.span_bindings.get(key)
        and left.held_spans == right.held_spans
    )


def _unextended_join(
    left: str, right: str, keys: set[str], facts: JoinFacts
) -> tuple[JoinType | None, set[str] | None]:
    """A `~` key this merge does not extend (`_unextended`): another group
    owns its extension members (v4_helper/extent_ownership.py), or no one
    here asks for them. Its `~` mark grants no row intent: anchor the side
    holding rows that reference it and let equality shed the members they
    never referenced.

    Returns the type when the key decides the pair, else the keys partiality
    should be re-read over (the key excluded) when both sides bind it.
    """
    left_facts, right_facts = facts.side(left), facts.side(right)
    span_keys = (
        keys & _unextended(keys, facts) & (left_facts.partials | right_facts.partials)
    )
    if not span_keys:
        return None, None
    left_binds = bool(span_keys & left_facts.partials)
    right_binds = bool(span_keys & right_facts.partials)
    if left_binds != right_binds:
        binder = left_facts if left_binds else right_facts
        # A binder keyed by the span itself (a `~` notes table beside the
        # customers) is a lookup, not a fact referencing it: its rows the
        # other side lacks are extension rows, so the other side anchors.
        # Facts grouped by the span are no such lookup where their NULL group
        # holds facts naming no member (the trees of no city).
        if (
            binder.grain
            and binder.grain <= span_keys
            and not span_keys & binder.value_nullables
        ):
            return _preserving(right_binds), None
        # A binder partial on the other side's own row keys holds a slice of
        # its rows (an unnest of the trees with a list), not facts referencing
        # the span: the slice is no row anchor.
        other = right_facts if left_binds else left_facts
        if (own := other.grain - span_keys) and own <= binder.partials:
            return None, None
        # A binder the other side covers (`JoinFacts.covered`) is INNER in
        # the walk, before the anchoring's stamp reaches the merges above.
        return _preserving(left_binds), None
    # Both sides bind it. Two projections of ONE binding cover the same subset,
    # so the span carries no row intent between them and the remaining keys
    # decide the typing. PEER facts (sales and returns each referencing their
    # own slice of the group domain) each hold rows the other lacks, and
    # dropping either side's is a chasm, not an extension: their typing stands
    # whoever owns the extent.
    if all(_bound_alike(left_facts, right_facts, key) for key in span_keys):
        return None, keys - span_keys
    # A side keyed by the span itself is its dimension, not a peer fact: the
    # members it holds and the other side lacks are the region's extension
    # rows (`aircraft_model` and `aircraft` both binding `~model_code`)
    left_dim = bool(left_facts.grain) and left_facts.grain <= span_keys
    right_dim = bool(right_facts.grain) and right_facts.grain <= span_keys
    if left_dim != right_dim:
        return _preserving(right_dim), None
    return None, None


def _unextended(keys: set[str], facts: JoinFacts) -> frozenset[str]:
    """The keys this merge does not extend: spans another group holds and,
    unless an authored relation types the pair, every key outside the
    demanded domains (a span of a region with no row for the merge's scope,
    a `~` key the node never emits)."""
    if facts.authored(keys):
        return facts.held_keys
    return facts.held_keys | (frozenset(keys) - facts.demanded_domains)


def _one_binding(left: SideFacts, right: SideFacts) -> frozenset[str]:
    """`~` keys both sides bind through the same leaf `~` columns: two
    projections of one binding cover the same subset, so the `~` carries no
    row intent between them and the other rules type the pair."""
    return frozenset(
        key for key in left.partials & right.partials if _bound_alike(left, right, key)
    )


def _partial_domain_join(
    left: str, right: str, keys: set[str], facts: JoinFacts, host: str | None
) -> JoinType:
    """A partial side declares a SUBSET domain. Subset speaks to VALUES and
    NULL is not a value, so partiality and nullability never interact here:
    render preserving. The walk drops the subset side's preservation when the
    other side carries the key's whole domain (`_narrow_covered`); the
    optimizer's narrowing pass proves what only the rendered plan shows."""
    left_facts, right_facts = facts.side(left), facts.side(right)
    left_sub = bool(keys & left_facts.partials)
    if (
        keys
        and keys <= facts.statement_anchor_keys
        and left_sub != bool(keys & right_facts.partials)
    ):
        return _preserving(not left_sub)
    # Preserving the feeder of a sole host (``_sole_host``) manufactures padded
    # join keys the FINAL merge then null-pairs across extension families. A
    # feeder carrying VALUE nulls (`~?`) on the key stays row-preserving
    # though: its NULL-keyed rows are real fact rows equality would drop.
    # Padding NULLs on the feeder are exactly what the direction exists to
    # shed, so only value nulls veto.
    if host is not None:
        # a key null-extended off a value-null one below (a guest order's
        # address) is a value null here too
        feeder = right_facts if host == left else left_facts
        if not _unpaired_value_nulls(keys, frozenset(), feeder, facts.side(host)):
            return _preserving(host == left)
    return JoinType.FULL


def _nullable_join(
    left: str, right: str, keys: set[str], facts: JoinFacts, host: str | None
) -> JoinType:
    """Neither side partial: each binding declares the key's full domain
    (EQUAL, mutual subset), whose narrowed form is INNER. NULL-key rows must
    still never drop: when both sides are nullable the null-safe equality
    (get_modifiers) pairs the NULL groups, and a nullable side with no
    null-safe partner keeps the join preserving toward it."""
    left_facts, right_facts = facts.side(left), facts.side(right)
    left_ungated = _gate_passes_padding(left_facts, right_facts, facts.applied)
    if left_ungated is not None:
        return _gated_join(keys, facts, left_facts, right_facts, left_ungated)
    # a NULL key on one side is a row the other side's own filters rejected
    left_is_nullable = bool(
        keys & left_facts.nullables - _rejected_nulls(right_facts, left_facts)
    )
    right_is_nullable = bool(
        keys & right_facts.nullables - _rejected_nulls(left_facts, right_facts)
    )
    if left_is_nullable and right_is_nullable:
        if host is not None:
            return _hosted_null_join(left, keys, facts, host, left_facts, right_facts)
        return _both_nullable_join(keys, facts, left_facts, right_facts)
    if left_is_nullable != right_is_nullable:
        return _one_nullable_join(
            keys, facts, left_facts, right_facts, left_is_nullable
        )
    unfiltered = _unfiltered_copy(left_facts, right_facts, facts.applied)
    if unfiltered is not None:
        return _preserving(unfiltered)
    return JoinType.INNER


def _gated_join(
    keys: set[str],
    facts: JoinFacts,
    left_facts: SideFacts,
    right_facts: SideFacts,
    left_ungated: bool,
) -> JoinType:
    """INNER, dropping the rows the gate rejected, unless the gated side holds
    a value NULL group the rows beside it have none of (a tree of no city
    beside the cities): its own rows passed the gate."""
    rows, gated = (
        (left_facts, right_facts) if left_ungated else (right_facts, left_facts)
    )
    if keys & gated.value_nullables - rows.value_nullables and not facts.authored(keys):
        return _preserving(not left_ungated)
    return JoinType.INNER


def _hosted_null_join(
    left: str,
    keys: set[str],
    facts: JoinFacts,
    host: str,
    left_facts: SideFacts,
    right_facts: SideFacts,
) -> JoinType:
    """Null-pairing is only sound when the padded rows name the same thing.
    The host's padding is the grain-bearing extension family; the feeder's
    padding lacks grain columns entirely, so pairing the two invents rows
    (extension-family cross products). Preserve the host and let plain
    equality drop the feeder's padding. A feeder's guest NULL is a fact row,
    not extension padding: it pairs only with the host's NULL for the same
    rows."""
    feeder, held = (
        (right_facts, left_facts) if host == left else (left_facts, right_facts)
    )
    if keys & feeder.guest_padded and (
        _null_groups_unanchored(keys, left_facts, right_facts)
        or _padding_unheld(keys, feeder, held, facts)
    ):
        return JoinType.FULL
    return _preserving(host == left)


def _both_nullable_join(
    keys: set[str], facts: JoinFacts, left_facts: SideFacts, right_facts: SideFacts
) -> JoinType:
    """Both sides nullable on `keys`, neither hosting: the null-safe equality
    pairs the NULL groups unless they name different rows."""
    by_extent = _extent_null_join(keys, facts, left_facts, right_facts)
    if by_extent is not None:
        return by_extent
    # Padding for different spans never pairs (`get_node_joins` drops the
    # null-safe equality), so INNER would shed both extension families.
    if _pads_for_different_members(left_facts, right_facts, keys, facts.span_families):
        return JoinType.FULL
    # Grain-aligned sides both weakened their EQUAL-domain claims on the
    # merge axis itself, so INNER would drop each side's exclusive members;
    # preserve both and let the null-safe equality pair the NULL groups.
    if _is_nullable_grain_aligned_merge(left_facts, right_facts, keys):
        return JoinType.FULL
    return _value_null_join(keys, facts, left_facts, right_facts)


def _extent_null_join(
    keys: set[str], facts: JoinFacts, left_facts: SideFacts, right_facts: SideFacts
) -> JoinType | None:
    """A value NULL on one side (a guest order's address, grouped) names a
    real row; the other side's padding names nothing. Keep the row, and the
    region's rows only the other side holds (a model no aircraft flies). An
    authored axis declines this like every other direction inference: the
    relation declares the pairing, so a NULL a side happens to carry on the
    declared key is not this rule's to read."""
    left_values = bool(keys & left_facts.extent_nullables)
    if left_values == bool(keys & right_facts.extent_nullables) or facts.authored(keys):
        return None
    padded, other = (
        (left_facts, right_facts) if left_values else (right_facts, left_facts)
    )
    if not _guest_padding_only(keys, padded, facts) or _padding_unheld(
        keys, padded, other, facts
    ):
        if _pads_alone(other, padded, keys):
            return JoinType.FULL
        return _preserving(left_values)
    # the groups an atom over the joined rows kept pair only with the
    # rows it kept (83855; 131051 dropped padded ones)
    if facts.applied or facts.consumer_applied:
        return JoinType.INNER
    return _preserving(not left_values)


def _value_null_join(
    keys: set[str], facts: JoinFacts, left_facts: SideFacts, right_facts: SideFacts
) -> JoinType:
    """A value NULL group the other side has none of pairs with nothing,
    null-safe or not: keep it. Off a declared relation, whether each of two
    sides reading other rows holds rows naming no member (a `?` binding) is
    data: keep both, less the rows filters only the other side passed rejected.
    A NULL the concept declares is a member like any other, which a complete
    binding holds: that pairing stays INNER."""
    left_value = bool(keys & left_facts.value_nullables)
    if left_value != bool(keys & right_facts.value_nullables) and not facts.authored(
        keys
    ):
        return _preserving(left_value)
    if (
        left_value
        and bool(keys & (left_facts.extent_nullables | right_facts.extent_nullables))
        and not facts.authored(keys)
        and _null_groups_unanchored(keys, left_facts, right_facts)
    ):
        return _passed_rows_join(left_facts, right_facts)
    if facts.authored(keys):
        return JoinType.INNER
    left_alone = _pads_alone(left_facts, right_facts, keys)
    right_alone = _pads_alone(right_facts, left_facts, keys)
    if left_alone and right_alone:
        return JoinType.FULL
    if left_alone or right_alone:
        return _preserving(left_alone)
    return JoinType.INNER


def _pads_alone(side: SideFacts, other: SideFacts, keys: set[str]) -> bool:
    """`side` holds a region's rows, NULL on every key, that `other` has no
    row of. `other` NULL on every key too may pair with them, which only two
    sides grouped to the keys need no proof of: a pair or a row of its own, the
    group shows once. A side past a filter may hold a row only the filter
    names, which is no row to keep."""
    if side.filters or (
        keys <= other.nullables and not whole_groups(side, other, keys)
    ):
        return False
    every = frozenset.intersection(
        *(side.span_padding.get(key, frozenset()) for key in keys)
    )
    theirs = other.held_spans.union(
        *(other.span_padding.get(key, frozenset()) for key in keys)
    )
    return bool(every - theirs)


def _one_nullable_join(
    keys: set[str],
    facts: JoinFacts,
    left_facts: SideFacts,
    right_facts: SideFacts,
    left_is_nullable: bool,
) -> JoinType:
    """A nullable key weakens that side's EQUAL-domain claim to "some subset,
    plus a NULL group". Between a fact and its lookup that still directs the
    join: the other side is a feeder whose unmatched rows carry no content.
    But when both sides are complete group-sets at the merge grain and the
    nullability rides the merge axis, a directional join would silently drop
    the non-nullable side's exclusive members, the very rows its intact
    domain claim promises. Preserve both, padded."""
    if _is_nullable_grain_aligned_merge(left_facts, right_facts, keys):
        return JoinType.FULL
    # A nullable side whose rows the other side's rows determine is that
    # side's lookup, not its fact: a NULL key it holds without being a
    # value names no row of the other side's (a species dimension beside
    # the trees a WHERE kept, #972), so the fact's rows are the ones kept.
    lookup = left_facts if left_is_nullable else right_facts
    fact = right_facts if left_is_nullable else left_facts
    if (
        _dimension_of(lookup, fact)
        and not keys & (lookup.value_nullables | lookup.guest_padded)
        and not facts.authored(keys)
    ):
        if _pads_alone(lookup, fact, keys):
            return JoinType.FULL
        return _preserving(not left_is_nullable)
    return _preserving(left_is_nullable)


def _guest_padding_only(keys: set[str], side: SideFacts, facts: JoinFacts) -> bool:
    """`side`'s NULL group on `keys` is minted only where a query-scoped join
    padded the other side (`p0 by r.big` over the rows of `t` that `r`
    lacks), so it pairs null-safe with those padded rows of the stream
    (`Rowsets.padded_key_groups_read_once`)."""
    extent = keys & side.extent_nullables
    return bool(facts.scoped_keys and extent) and extent <= side.guest_padded


def _padding_unheld(
    keys: set[str], padded: SideFacts, other: SideFacts, facts: JoinFacts
) -> bool:
    """`padded`'s NULL group on `keys` holds rows a query-scoped join padded,
    and `other` holds a rowset's own rows, which that join never padded, nor
    does this merge pair them with their partner: no row of `other` pairs with
    that group (`Rowsets.own_rows_hold_no_padding`)."""
    return (
        bool(keys & padded.guest_padded)
        and not other.reads_scoped_join
        and not any(pair & facts.scoped_keys for pair in facts.pair_keys.values())
    )


def _null_groups_unanchored(keys: set[str], left: SideFacts, right: SideFacts) -> bool:
    """Each side's NULL-key group is its own data: no key of the join is
    solid on both sides (one would say which row is which), and the sides
    read other tables."""
    if keys - left.nullables - right.nullables:
        return False
    return left.leaves != right.leaves


def _passed_rows_join(left: SideFacts, right: SideFacts) -> JoinType:
    """Keeps a side's unmatched rows where it passed every filter the other
    did: one that skipped a filter may hold rows the filter rejected (a WHERE
    over an aggregate the join applies)."""
    left_passed = _passed_all(left.filters, right.filters)
    right_passed = _passed_all(right.filters, left.filters)
    if left_passed and right_passed:
        return JoinType.FULL
    if left_passed or right_passed:
        return _preserving(left_passed)
    return JoinType.INNER


def _rejected_nulls(passed: SideFacts, skipped: SideFacts) -> set[str]:
    """The keys, as join nodes, that filters `passed` went through and
    `skipped` did not force non-null: a NULL there is a row they rejected."""

    return {
        address_node(a)
        for atom in passed.filters
        if not any(atom == b for b in skipped.filters)
        for a in non_null_proofs(atom)
    }


def _gated_pair(
    left: SideFacts, right: SideFacts, applied: Sequence[BoolExpr]
) -> tuple[bool, list[BoolExpr]] | None:
    """One side past filters the other skipped, which the merge applies itself
    after every join, its grain determined by the other's rows (a
    WHERE-filtered total over them, or a filtered copy): whether the left is
    the unfiltered side, and the filters only the other passed."""
    left_in_right = _passed_all(right.filters, left.filters)
    if left_in_right == _passed_all(left.filters, right.filters):
        return None
    rows, filtered = (left, right) if left_in_right else (right, left)
    if not filtered.grain or not filtered.grain <= rows.grain | rows.determined:
        return None
    extra = [a for a in filtered.filters if not any(a == b for b in rows.filters)]
    if not _passed_all(applied, extra):
        return None
    return left_in_right, extra


def _gate_passes_padding(
    left: SideFacts, right: SideFacts, applied: Sequence[BoolExpr]
) -> bool | None:
    """A gated pair (`_gated_pair`) one of whose filters holds on its padding
    (`sum(x) by k is null`): whether the left is the ungated side. A row the
    gated side lacks failed the gate, and preserved it would pass it
    (`NullReject.gated_side_padding_passes_gate`)."""
    pair = _gated_pair(left, right, applied)
    if pair is None or not any(map(_passes_on_padding, pair[1])):
        return None
    return pair[0]


def _unfiltered_copy(
    left: SideFacts, right: SideFacts, applied: Sequence[BoolExpr]
) -> bool | None:
    """A gated pair (`_gated_pair`) none of whose filters holds on its
    padding: whether the left is the unfiltered side. INNER would apply those
    filters to the unfiltered rows before a later join reads them, so the
    unfiltered rows are kept."""
    pair = _gated_pair(left, right, applied)
    if pair is None or any(map(_passes_on_padding, pair[1])):
        return None
    return pair[0]


def _passes_on_padding(atom: BoolExpr) -> bool:
    """Whether `atom` can hold on a row the filtered side pads: re-applied
    after the join it would pass the rows it rejected
    (`SelectGrain.gate_on_padding_passes_rejected`)."""
    return bool(args_holding_on_absent(atom))


def _dimension_of(lookup: SideFacts, fact: SideFacts) -> bool:
    """`fact`'s rows determine `lookup`'s grain, and not conversely."""
    return (
        bool(lookup.grain)
        and bool(fact.grain)
        and lookup.grain <= fact.grain | fact.determined
        and not fact.grain <= lookup.grain | lookup.determined
    )


def get_join_type(
    left: str,
    right: str,
    all_connecting_keys: set[str],
    facts: JoinFacts,
    joined: Collection[str] = frozenset(),
) -> JoinType:
    """Type one pair of a merge's sides, by the first rule that decides it.
    ``joined`` is every side the join tree holds when ``right`` is added.

    Rendering is row-preserving by default: a relation declares DOMAIN
    knowledge, never row intent, and no join silently drops a row
    (docs/subset_union_join_design.md). The walk's cover proofs
    (`_narrow_covered`, `narrow_covered_joins`) restore a directional/INNER
    form only when provably row-identical.
    """
    join_type, rule = _decide_join_type(left, right, all_connecting_keys, facts, joined)
    if plan_trace.active():
        _trace_join_type(
            left, right, all_connecting_keys, facts, joined, join_type, rule
        )
    return join_type


def _trace_join_type(
    left: str,
    right: str,
    keys: set[str],
    facts: JoinFacts,
    joined: Collection[str],
    join_type: JoinType,
    rule: str,
) -> None:
    plan_trace.record(
        f"{left} ~ {right}: {join_type.value}",
        plan_trace.JoinTypeStep(
            left=left,
            right=right,
            keys=sorted(keys),
            joined=sorted(joined),
            type=join_type.value,
            rule=rule,
            left_facts=plan_trace.jsonable(facts.side(left)),
            right_facts=plan_trace.jsonable(facts.side(right)),
            merge_facts=plan_trace.jsonable(replace(facts, sides={})),
        ),
    )


def _independent_full_keys(
    left: str, right: str, keys: set[str], facts: JoinFacts
) -> bool:
    """A FULL-declared key the pair joins on as an axis of its own. One both
    sides' grains, among the pair's other keys, determine (`parent` beside
    `id`) pairs no row the grain does not, and the pairing drops it."""
    full = _full_keys(left, right, keys, facts)
    if not full:
        return False
    rest = keys - full
    return not all(
        side.grain and side.grain <= rest and full <= side.determined
        for side in (facts.side(left), facts.side(right))
    )


def _decide_join_type(
    left: str,
    right: str,
    all_connecting_keys: set[str],
    facts: JoinFacts,
    joined: Collection[str],
) -> tuple[JoinType, str]:
    """`get_join_type`'s answer and the name of the rule that decided it."""
    # UNION-declared keys (query-scoped `full join` / `union join`, non-partial
    # merges): neither domain contains the other, so FULL with the key
    # coalesced; the registry also vetoes narrowing, and keeps the key complete.
    if all_connecting_keys and all(
        (left, right, k) in facts.read_through for k in all_connecting_keys
    ):
        return JoinType.LEFT_OUTER, "read_through"
    if all_connecting_keys and all(
        (right, left, k) in facts.read_through for k in all_connecting_keys
    ):
        return JoinType.RIGHT_OUTER, "read_through"
    if _independent_full_keys(left, right, all_connecting_keys, facts):
        return JoinType.FULL, "full_join_keys"

    region_type, region_hosts_equally = _region_contract_join(
        left, right, all_connecting_keys, facts, joined
    )
    if region_type is not None:
        return region_type, "region_contract"
    # two holders of one region (its domain and a reader of it) pair on what
    # they hold, and neither out-hosts the other by its bindings
    host = (
        None
        if region_hosts_equally
        else _sole_host(left, right, all_connecting_keys, facts)
    )

    extent_type, typed_keys = _unextended_join(left, right, all_connecting_keys, facts)
    if extent_type is not None:
        return extent_type, "unextended"
    left_facts, right_facts = facts.side(left), facts.side(right)
    partial_keys = all_connecting_keys if typed_keys is None else typed_keys
    partial_keys = partial_keys - _one_binding(left_facts, right_facts)
    if partial_keys & (left_facts.partials | right_facts.partials):
        return (
            _partial_domain_join(left, right, all_connecting_keys, facts, host),
            "partial_domain",
        )

    # A grouping-set NULL is padding, not a value: the subtotal/grand-total row
    # a ROLLUP/CUBE/GROUPING SETS emits has no counterpart on a side that does
    # not pad the same key, so null-safe equality has nothing to pair it with
    # and the INNER form below would silently drop it. Preserve toward the
    # padded side. Both sides padded is the ordinary case again: same grouping
    # sets, so the NULL groups do pair.
    left_pads = bool(all_connecting_keys & left_facts.rollup_padded)
    if left_pads != bool(all_connecting_keys & right_facts.rollup_padded):
        return _preserving(left_pads), "rollup_padding"
    if _guest_lookup(left, right, all_connecting_keys, facts, joined):
        return JoinType.LEFT_OUTER, "guest_lookup"
    return _nullable_join(left, right, all_connecting_keys, facts, host), "nullable"


def _guest_lookup(
    left: str, right: str, keys: set[str], facts: JoinFacts, joined: Collection[str]
) -> bool:
    """`right`'s NULL group on `keys` is guest padding only, and the walk
    joins it after a side holding the scoped join (`_unawaited`): the stream
    holds the padded rows that group stands for, NULL on `left`'s key, so
    `right` is a lookup of the stream (`sum(r.v1) by t.tag` beside the rows of
    `r` that `t` lacks; 195572). Preserved, it reseeds the walk off itself."""
    right_facts = facts.side(right)
    return (
        bool(keys)
        and not keys & facts.side(left).nullables
        and _guest_padding_only(keys, right_facts, facts)
        and any(
            facts.side(side).hosts or facts.side(side).columns & facts.scoped_keys
            for side in joined
            if side not in (left, right)
        )
    )
