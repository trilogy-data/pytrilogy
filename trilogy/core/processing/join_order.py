"""The join walk: the order a merge's sides join in, the type of each join
(nullable, extent and value padding) and the content preservation
checked after."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import replace
from functools import partial

from trilogy.core.enums import (
    JoinType,
)
from trilogy.core.graph_models import address_node
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildConcept,
    BuildRowsetItem,
    rowset_of,
)
from trilogy.core.processing import plan_trace
from trilogy.core.processing.condition_utility import (
    args_holding_on_absent,
    non_null_proofs,
    padding_disjuncts,
)
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    PADS_RIGHT_JOIN_TYPES,
    unpadded_join_type,
)

from .join_facts import (
    OUTER_JOIN_TYPES,
    JoinFacts,
    JoinOrderOutput,
    SideFacts,
)
from .join_rows import (
    _covered_sides,
    _full_keys,
    _pads_for_different_members,
    _passed_all,
)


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
    """Both sides bind `key` through the same leaf `~` columns."""
    bound = left.span_bindings.get(key)
    return bool(bound) and bound == right.span_bindings.get(key)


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
        if binder.grain and binder.grain <= span_keys:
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
    if _gate_passes_padding(left_facts, right_facts, facts.applied):
        return JoinType.INNER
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
    real row; the other side's padding names nothing. Keep the row. An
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
    data: keep both. A NULL the concept declares is a member like any other,
    which a complete binding holds: that pairing stays INNER."""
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
        return JoinType.FULL
    return JoinType.INNER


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
    read other tables through the same filters. Sides whose filters differ
    may be a gate and its gated rows (a WHERE over an aggregate the join
    applies), whose INNER drops rows by intent."""
    if keys - left.nullables - right.nullables:
        return False
    return (
        left.leaves != right.leaves
        and all(any(a == b for b in right.filters) for a in left.filters)
        and all(any(a == b for b in left.filters) for a in right.filters)
    )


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
) -> bool:
    """A gated pair (`_gated_pair`) one of whose filters holds on its padding
    (`sum(x) by k is null`): a row the gated side lacks failed the gate, and
    preserved it would pass it (`NullReject.gated_side_padding_passes_gate`)."""
    pair = _gated_pair(left, right, applied)
    return pair is not None and any(map(_passes_on_padding, pair[1]))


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


def ensure_content_preservation(
    joins: list[JoinOrderOutput],
    authored_axis_keys: frozenset[str] = frozenset(),
    demanded_domains: frozenset[str] = frozenset(),
    grains: Mapping[str, frozenset[str]] | None = None,
    read_through: frozenset[tuple[str, str, str]] = frozenset(),
) -> None:
    """`grains` is each side's grain: a right its join's keys identify is a
    lookup, whose unmatched rows are its domain's, not an axis's content. A
    right that read every row of the stream (`JoinFacts.read_through`) keeps
    its own rows only: the stream's others are the ones it rejected."""
    for idx, review_join in enumerate(joins):
        predecessors = joins[:idx]
        if review_join.type == JoinType.FULL or review_join.rejects_left:
            continue
        if review_join.type == JoinType.RIGHT_OUTER and all(
            keys and all((review_join.right, left, k) in read_through for k in keys)
            for left, keys in review_join.keys.items()
        ):
            continue
        has_prior_left = False
        has_prior_right = False
        review_keys: set[str] = set().union(*review_join.keys.values())
        right_grain = (grains or {}).get(review_join.right, frozenset())
        lookup_off_axis = bool(
            right_grain
            and right_grain <= review_keys
            and not review_keys & authored_axis_keys
        )
        # a stream every row of which has a partner keeps its padded rows
        # without being preserved
        matched = review_join.matched_left and _stream_matched(
            review_join, predecessors
        )
        for pred in predecessors:
            on_pred_right = pred.right in review_join.lefts
            on_pred_left = any(x in review_join.lefts for x in pred.lefts)
            # A prior FULL padded rows into the accumulated stream, so this
            # join preserves its LEFT stream. It preserves its RIGHT relation
            # too when the FULL is an AUTHORED axis (row intent for both
            # sides' content), or when this join is keyed ON the FULL's own
            # spine (coalesced across both families) and the spine is a domain
            # this merge demands. A join keyed OFF the spine hangs off one
            # family: only get_join_type can license preserving it. Nor is a
            # lookup off the axis the axis's content: a date no sale fell on
            # is no customer's row, however the customers were merged.
            if pred.type == JoinType.FULL and (on_pred_right or on_pred_left):
                has_prior_left = True
                pred_keys: set[str] = set().union(*pred.keys.values())
                if (
                    review_keys
                    and review_keys <= pred_keys
                    and review_keys <= demanded_domains
                ) or (pred_keys & authored_axis_keys and not lookup_off_axis):
                    has_prior_right = True
                continue
            # Either way the padded relation is in the ACCUMULATED stream,
            # the left of this join, so that is the side to preserve.
            # Preserving this join's own right relation after a prior RIGHT
            # handed it unmatched rows nothing licensed: the users dimension
            # padded into a solid fact stream (`orders RIGHT JOIN items`, then
            # users keyed off orders), and a CASE over its columns took its
            # ELSE on the padding.
            if (pred.type == JoinType.LEFT_OUTER and on_pred_right) or (
                pred.type == JoinType.RIGHT_OUTER and on_pred_left
            ):
                has_prior_left = True
        # a prior right preservation only comes with a prior left one
        if has_prior_left:
            widened = unpadded_join_type(
                JoinType.FULL,
                review_join.type not in PADS_LEFT_JOIN_TYPES and not has_prior_right,
                review_join.type not in PADS_RIGHT_JOIN_TYPES and matched,
            )
            if widened != review_join.type:
                review_join.own_type = review_join.type
                review_join.type = widened


def _keyless_order(facts: JoinFacts, ds: str) -> tuple[bool, tuple[int, str]]:
    """A keyless side joins in the stated order; one holding no column of
    its own joins after."""
    others = frozenset().union(
        *(side.columns for node, side in facts.sides.items() if node != ds)
    )
    return (not facts.side(ds).columns - others, facts.rank(ds))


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


def _equated_lead(join: JoinOrderOutput, joins: list[JoinOrderOutput]) -> str | None:
    """The left a join's whole ON reads as one: its only left, or one holding
    every key that an earlier join equated each other left with on the keys
    that left joins on (`_inner_equated`, `_joined_onto`). The ON's
    `coalesce(a.k, b.k)` is then `a.k` on every row, so the pair is that
    left's."""
    if len(join.keys) == 1:
        return next(iter(join.keys))
    every = set().union(*join.keys.values())
    for lead, keys in join.keys.items():
        if keys == every and all(
            _inner_equated(lead, other, other_keys, joins)
            or _joined_onto(lead, other, other_keys, joins)
            for other, other_keys in join.keys.items()
            if other != lead
        ):
            return lead
    return None


def _joined_onto(a: str, b: str, keys: set[str], joins: list[JoinOrderOutput]) -> bool:
    """A join of `a` and `b` alone on every one of `keys` after which a row
    holds `b` only beside the `a` row it matched (`b` LEFT joined onto `a`,
    or `a` RIGHT joined onto `b`), so `b.k` is NULL or `a.k`."""
    for join in joins:
        if join.right == b and join.type == JoinType.LEFT_OUTER:
            left = a
        elif join.right == a and join.type == JoinType.RIGHT_OUTER:
            left = b
        else:
            continue
        if join.keys.keys() == {left} and keys <= join.keys[left]:
            return True
    return False


def _stream_matched(join: JoinOrderOutput, joins: list[JoinOrderOutput]) -> bool:
    """No join before `join` padded a row the proof that its left stream is
    matched (`JoinOrderOutput.matched_left`) does not hold for: one without
    the left its ON reads (`_equated_lead`), or, of lefts that are the
    stream's only sides, one without any of them."""
    lead = _equated_lead(join, joins)
    if lead is None:
        return all({j.right, *j.lefts} <= join.keys.keys() for j in joins)
    stream = set(joins[0].lefts) if joins else set()
    for pred in joins:
        if lead in stream and pred.type in PADS_LEFT_JOIN_TYPES:
            return False
        if pred.right == lead and pred.type in PADS_RIGHT_JOIN_TYPES:
            return False
        stream.add(pred.right)
    return True


def _inner_equated(
    a: str, b: str, keys: set[str], joins: list[JoinOrderOutput]
) -> bool:
    """An INNER join between `a` and `b` paired every one of `keys`: on every
    row since, the two hold the same value of each (both padded alike after)."""
    return any(
        join.type == JoinType.INNER
        and (
            join.right == b
            and keys <= join.keys.get(a, set())
            or join.right == a
            and keys <= join.keys.get(b, set())
        )
        for join in joins
    )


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
                    type=_keyless_type(ds, one_row, facts),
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


def _keyless_type(total: str, one_row: bool, facts: JoinFacts) -> JoinType:
    """A one-row side cross-joins, never pads: empty, its input was. Not under
    a `union` or `subset` join, whose stream holds rows a total of one side
    never read (a row of `r` alone beside `avg(t.w0) by *`; 138254): there it
    is a lookup, NULL on those rows; `narrow_keyless_joins` makes a WHERE
    gate's INNER again."""
    if not one_row:
        return JoinType.FULL
    if facts.padded_join and facts.side(total).one_row:
        return JoinType.LEFT_OUTER
    return JoinType.INNER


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
