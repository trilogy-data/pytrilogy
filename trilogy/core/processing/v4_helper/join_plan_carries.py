"""FINAL's carries: the keys each contributor carries for its siblings and the
identity the plan settles on."""

from collections.abc import Iterable, Sequence

from trilogy.core.enums import Derivation, Granularity, Purpose
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure

from .concept_graph_base import _statement_scoped_relation_members
from .constants import GROUPING_DERIVATIONS
from .join_plan_held import _held_by, _paired_grain, _renderable
from .join_plan_identity import _grouped, lineage_pinned_grain
from .join_plan_model import _ROW_STREAMS, _FinalSides, _over_groups_only
from .models import GroupAttrs, pairing_keys


def _fd_determined(
    environment: BuildEnvironment, keys: Iterable[str], concept: BuildConcept
) -> bool:
    return concept.address in strict_fd_closure(environment, keys)


def _relevant_carry_keys(
    environment: BuildEnvironment,
    concepts: Sequence[BuildConcept],
    candidates: frozenset[str],
    members: frozenset[str],
) -> frozenset[str]:
    """Of `candidates`, the keys a ROOT delivering `concepts` pairs on: one it
    delivers, an authored statement-relation member (the declared axis, which
    an FD test cannot vouch for when a `unique` business key determines the
    outputs), a member it holds beside the outputs (a bridge: `customer_id`
    beside `product_name`, connected through the fact's order), or a key that
    determines something it delivers. A single-row output pairs with every
    row, and keeping a key for it would re-source a scalar at that grain."""
    concepts = [c for c in concepts if c.granularity != Granularity.SINGLE_ROW]
    if not candidates or not concepts:
        return frozenset()
    delivered = {c.address for c in concepts}
    statement_members = _statement_scoped_relation_members(environment)
    relevant: set[str] = set()
    for key in candidates:
        if (
            key in delivered
            or (key in statement_members and environment.concepts.get(key) is not None)
            or key in members
            or any(_fd_determined(environment, {key}, c) for c in concepts)
        ):
            relevant.add(key)
    # A key the delivered rows determine is a lookup onto a coarser sibling
    # (`tree_id` -> `genus` beside a value by genus): widening to it keeps them.
    # An authored relation's member pairs as authored, never as a lookup.
    relevant |= (
        pairing_keys(candidates & strict_fd_closure(environment, delivered))
        - environment.all_scoped_join_group_members()
    )
    # A composite grain reaches a dimension through a foreign key OFF it
    # (`(item, ticket)` -> customer -> region): jointly, and by no key alone.
    if any(
        c.address not in candidates
        and not _fd_determined(environment, relevant, c)
        and _fd_determined(environment, candidates, c)
        for c in concepts
    ):
        return candidates
    return frozenset(relevant)


def root_carry_demand(
    attrs: dict[str, GroupAttrs],
    gid: str,
    cover: Sequence[str],
    concepts: Sequence[BuildConcept],
    pins: dict[str, frozenset[str]],
    axes: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The keys a ROOT contributor must carry to pair with its siblings.

    Candidates are the axes some sibling's rows are identified by (its
    identity, or the grain keys it emits: a group at user grain emits the user
    key whether or not it advertises it). A region domain pairs on its spans
    alone; widening it to anything else re-sources it through the fact.

    A ROOT already carrying a candidate among its own concepts pairs on that
    alone, when those keys determine what it delivers: preserving the others
    would drag in whatever fact carries them, and the merge would stitch every
    key null-safely, pairing join-manufactured NULLs under `~` partials. A
    span carrying `order_id` beside a `product_id` the composite `(order_id,
    line_no)` determines repeats per line, so there the others stay."""
    group = attrs[gid]
    base = group.extent_spans or axes
    merge_grain = frozenset().union(*pins.values())
    sibling_keys = frozenset().union(
        *(_paired_grain(attrs[other]) for other in cover if other != gid)
    )
    candidates = base & (merge_grain | sibling_keys)
    members = frozenset(group.members)
    demand = _relevant_carry_keys(
        environment,
        concepts,
        candidates,
        members
        | _renderable(members, candidates, environment, frozenset({Derivation.BASIC})),
    )
    own = demand & ({c.address for c in concepts} | set(group.output_concepts))
    if own and all(
        c.address in demand or _fd_determined(environment, own, c) for c in concepts
    ):
        # a sibling holding none of the own keys pairs on a key they look up
        # (a species scan beside a rolled `tree_form`); a key equal to the own
        # ones (a subset join's member) is theirs already
        unpaired = frozenset().union(
            *(
                paired & demand
                for other in cover
                if other != gid
                and not (
                    paired := pins.get(other, frozenset()) | _paired_grain(attrs[other])
                )
                & own
            )
        )
        looked_up = unpaired & strict_fd_closure(environment, own)
        return own | frozenset(
            k for k in looked_up if not own <= strict_fd_closure(environment, {k})
        )
    return demand


def _root_lookups(
    group: GroupAttrs,
    identities: list[frozenset[str]],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The stored keys of a supplier it shares none with that an extra ROOT
    scan's own outputs determine: widening it to them looks each row's value
    up and adds none (the species scan beside a window by species, widened to
    `tree_form` to pair a value by form). A supplier it shares a key with
    pairs on that key."""
    if group.extent_spans:
        return frozenset()
    own = frozenset(group.output_concepts)
    # a filtered stream shares the select's keys with every supplier: it is
    # widened to the rest of a supplier's grain too (`city` held, `tree_form`
    # looked up, to pair a value by both)
    shares_none = group.derivation != Derivation.FILTER
    keys = pairing_keys(
        frozenset().union(
            *(i for i in identities if not (shares_none and pairing_keys(i) & own))
        )
    )
    return frozenset(
        key
        for key in keys & strict_fd_closure(environment, own)
        if key not in own
        and key not in environment.all_scoped_join_group_members()
        and (concept := environment.concepts.get(key)) is not None
        and concept.derivation == Derivation.ROOT
    )


def _filtered_row_keys(
    attrs: dict[str, GroupAttrs],
    gid: str,
    contracted: dict[str, frozenset[str]] | None,
) -> frozenset[str]:
    """A filtered column's grain is the select's, its rows the ones it filters:
    the keys a consumer asks it to carry name them (`Rows.coarse_pair_squares`)."""
    if attrs[gid].derivation != Derivation.FILTER or not contracted:
        return frozenset()
    return contracted.get(gid, frozenset())


def _filter_output_keys(
    group: GroupAttrs, environment: BuildEnvironment
) -> frozenset[str]:
    """A filter's rows are one per value of each key it outputs, its grain's
    or not: `city` beside `tree_form ? species in <set>` at `species` keeps
    one row per city (`Filters.filter_rows_keyed_by_outputs`)."""
    if group.derivation != Derivation.FILTER:
        return frozenset()
    return frozenset(
        a
        for a in group.output_concepts
        if (c := environment.concepts.get(a)) is not None
        and c.purpose == Purpose.KEY
        and c.derivation == Derivation.ROOT
    )


def _delivered_value_grain(
    group: GroupAttrs,
    delivered: Sequence[BuildConcept],
    held: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """A filter's rows delivering a grouped value they carry (`count(tree_id)
    by city, tree_form` beside `v0`) are keyed by that value's grain, held
    or not among the filter's own columns: pairing on less fans the value
    out (`Filters.delivered_value_pairs_on_its_grain`)."""
    if group.derivation != Derivation.FILTER:
        return frozenset()
    grouped = [c.address for c in delivered if _grouped(c.address, environment)]
    return lineage_pinned_grain(grouped, environment) & held


def _looked_up_keys(
    keys: frozenset[str],
    identity: frozenset[str],
    others: Iterable[frozenset[str]],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Of `keys`, the ROOT properties whose own keys `identity` holds: a value
    over groups alone reaches no column its groups lack, save one a scan of
    the property beside its keys looks up per row (`tree_form` by `species`).
    A side holding both already pairs it through them: no lookup."""
    others = list(others)
    return frozenset(
        a
        for a in keys
        if (c := environment.concepts.get(a)) is not None
        and c.derivation == Derivation.ROOT
        and c.purpose == Purpose.PROPERTY
        and c.keys
        and set(c.keys) <= identity
        and not any({a, *c.keys} <= held for held in others)
    )


def _final_carry_demands(
    sides: _FinalSides,
    pins: dict[str, frozenset[str]],
    axes: frozenset[str],
    identity: dict[str, frozenset[str]],
    contracted: dict[str, frozenset[str]] | None,
) -> dict[str, frozenset[str]]:
    attrs, supplying = sides.attrs, sides.supplying
    carry_demands = {
        gid: root_carry_demand(
            attrs,
            gid,
            supplying,
            sides.cover[gid],
            {g: pins[g] for g in supplying},
            axes,
            sides.environment,
        )
        for gid in sides.contributors
        if attrs[gid].derivation == Derivation.ROOT
    }
    for gid, keys in (contracted or {}).items():
        carry_demands[gid] = carry_demands.get(gid, frozenset()) | keys
    for gid in sides.contributors:
        if gid not in supplying and attrs[gid].derivation in _ROW_STREAMS:
            carry_demands[gid] = carry_demands.get(gid, frozenset()) | _root_lookups(
                attrs[gid], [identity[g] for g in supplying], sides.environment
            )
    return carry_demands


def _settled_identity(
    sides: _FinalSides,
    identity: dict[str, frozenset[str]],
    carry_demands: dict[str, frozenset[str]],
    contracted: dict[str, frozenset[str]] | None,
) -> dict[str, frozenset[str]]:
    """A row stream is identified by the grain keys its rows turn out to hold
    (`sale_recency` at customer and sale date holds both off its inputs);
    settled before what each side is widened to is read off the identities."""
    attrs, environment = sides.attrs, sides.environment
    return {
        gid: identity[gid]
        | (
            (attrs[gid].grain_components | _filtered_row_keys(attrs, gid, contracted))
            & _held_by(sides, carry_demands, gid)
            if attrs[gid].derivation not in GROUPING_DERIVATIONS
            else frozenset()
        )
        | _filter_output_keys(attrs[gid], environment)
        | _delivered_value_grain(
            attrs[gid],
            sides.cover[gid],
            _held_by(sides, carry_demands, gid),
            environment,
        )
        for gid in sides.contributors
    }


def _only_gates(sides: _FinalSides, gid: str) -> bool:
    group = sides.attrs[gid]
    return (
        gid not in sides.supplying
        and group.is_condition
        and group.derivation in GROUPING_DERIVATIONS
    )


def _reached_keys(
    sides: _FinalSides, gid: str, identity: dict[str, frozenset[str]]
) -> frozenset[str]:
    """`gid`'s keys that lead to a side supplying a column: one it holds, or
    one its rows determine (`species` beside the trees)."""
    return identity[gid] & frozenset().union(
        *(
            (
                strict_fd_closure(sides.environment, identity[o])
                if sides.attrs[o].derivation in _ROW_STREAMS
                else identity[o]
            )
            for o in sides.contributors
            if o != gid and not _only_gates(sides, o)
        )
    )


def _grouped_siblings(
    sides: _FinalSides,
    siblings: frozenset[str],
    gid: str,
    identity: dict[str, frozenset[str]],
    sibling_keys: frozenset[str],
) -> frozenset[str]:
    """A grouped side carries a grouped or filter sibling's key its own keys
    determine (`species` of `tree_id`) and the keys it shares do not, and a
    filter's value it holds every key of (`v0` by `city` beside a window by
    `fc, v0`: `Filters.pair_on_looked_up_value`). A BASIC sibling's keys
    count too: a value over aggregates at `species` and `tree_form` stands at
    `species`, and a bridge at `tree_form` keys neither side
    (`SelectGrain.coarse_bridge_fans_out`). A key shared with a WHERE
    aggregate's group alone reaches no other side: that group carries nothing
    past its own keys (`count(tree) by city` gating a count by `region`)."""
    attrs, environment = sides.attrs, sides.environment
    shared = _reached_keys(sides, gid, identity) & sibling_keys
    grouped_keys = frozenset(
        k
        for o in sides.contributors
        if o != gid
        and (
            attrs[o].derivation in GROUPING_DERIVATIONS
            or attrs[o].derivation in (Derivation.FILTER, Derivation.BASIC)
        )
        for k in identity[o]
        if (c := environment.concepts.get(k)) is not None
        and c.derivation in _ROW_STREAMS
    )
    siblings |= (
        grouped_keys & strict_fd_closure(environment, identity[gid])
    ) - strict_fd_closure(environment, shared)
    return siblings | frozenset(
        k
        for o in sides.contributors
        if o != gid
        and attrs[o].derivation == Derivation.FILTER
        and identity[o]
        and identity[o] <= identity[gid]
        for k in attrs[o].output_concepts
        if k in sibling_keys and k not in identity[gid]
    )


def _sibling_keys(
    sides: _FinalSides,
    gid: str,
    identity: dict[str, frozenset[str]],
    carry_demands: dict[str, frozenset[str]],
    carries: dict[str, frozenset[str]],
) -> frozenset[str]:
    """The siblings' keys `gid` may be widened to; an extra side is joined as
    built, never widened to a sibling's key."""
    attrs = sides.attrs
    sibling_keys = frozenset().union(
        *(identity[o] for o in sides.contributors if o != gid)
    )
    if gid not in sides.supplying:
        return frozenset()
    if not (
        _over_groups_only(sides.group_graph, attrs, gid)
        or (attrs[gid].derivation in GROUPING_DERIVATIONS)
    ):
        return sibling_keys
    siblings = _looked_up_keys(
        sibling_keys,
        identity[gid],
        # a side already planned holds what it looks up
        (
            carries.get(o) or _held_by(sides, carry_demands, o, identity[o])
            for o in sides.contributors
            if o != gid
        ),
        sides.environment,
    )
    if attrs[gid].derivation in GROUPING_DERIVATIONS:
        return _grouped_siblings(sides, siblings, gid, identity, sibling_keys)
    return siblings


def _final_carries(
    sides: _FinalSides,
    identity: dict[str, frozenset[str]],
    carry_demands: dict[str, frozenset[str]],
    members: frozenset[str],
) -> dict[str, frozenset[str]]:
    attrs, environment = sides.attrs, sides.environment
    carries: dict[str, frozenset[str]] = {}
    for gid in sides.contributors:
        siblings = _sibling_keys(sides, gid, identity, carry_demands, carries)
        held = _held_by(sides, carry_demands, gid, identity[gid], siblings)
        # a group's rows look up a property of its keys (`tree_form` beside
        # `species`) to pair with a sibling holding only the property; a WHERE
        # aggregate's group only gates the rows, pairing on its own keys
        if (
            attrs[gid].derivation in GROUPING_DERIVATIONS
            and not attrs[gid].is_condition
        ):
            held |= siblings
        # an extra row stream is joined as built: its input rows' columns are
        # no column of it (a filter at `tree_id` over rows holding `city`)
        if gid not in sides.supplying and attrs[gid].derivation == Derivation.FILTER:
            held &= (
                frozenset(attrs[gid].output_concepts)
                | identity[gid]
                | carry_demands.get(gid, frozenset())
            )
        carries[gid] = (
            held
            | _renderable(held, members, environment)
            | _renderable(held, siblings, environment, frozenset({Derivation.BASIC}))
        )
    return carries
