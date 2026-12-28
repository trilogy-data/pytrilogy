"""A parent's grain against its consumer's contract: the projection-grain
contract, a wrap to the merge grain, forced dedups and the filtered rows
a consumer reads."""

from collections import defaultdict
from collections.abc import (
    Collection,
    Iterable,
    Sequence,
)
from dataclasses import dataclass

from trilogy.core.enums import (
    Derivation,
    Granularity,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    strict_fd_closure,
    strict_fd_determines,
    strict_fd_determines_all,
)
from trilogy.core.processing.aggregate_rollup import (
    _is_rollable_aggregate,
    pending_rollups,
)
from trilogy.core.processing.nodes import (
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
)
from trilogy.utility import unique

from .models import (
    GroupAttrs,
    InputChannel,
)
from .projection import (
    concept_satisfiable,
    parent_output_addresses,
)
from .strategy_common import (
    _concept_at,
    _concepts_at,
    _grain_components,
    _iter_strategy_nodes,
)


def _forced_dedup(
    node: StrategyNode,
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
    partial_within: Collection[str] | None = None,
) -> GroupNode:
    """`node`'s rows, once per tuple of `outputs`. With `partial_within`, only
    what lies in it stays marked partial."""
    return GroupNode(
        output_concepts=outputs,
        input_concepts=outputs,
        environment=environment,
        parents=[node],
        partial_concepts=[
            c
            for c in node.partial_concepts
            if partial_within is None or c.address in partial_within
        ],
        preexisting_conditions=node.preexisting_conditions,
        force_group=True,
    )


def _resolved_grain(node: StrategyNode) -> frozenset[str]:
    return frozenset(node.resolve().grain.components)


def _filter_built_columns(
    environment: BuildEnvironment, node: StrategyNode, grain: Iterable[str]
) -> frozenset[str]:
    """What a built filter can be read on: its outputs, and each key of the grain
    it claims that is a row function of them (`form0` off `tree_form`,
    `Filters.filter_derives_its_row_keys`)."""
    held = {o.address for o in node.output_concepts}
    pending = set(grain) - held
    while True:
        derived = {
            key
            for key in pending
            if (concept := environment.concepts.get(key)) is not None
            and concept.derivation == Derivation.BASIC
            and {a.address for a in concept.concept_arguments} <= held
        }
        if not derived:
            return frozenset(held)
        held |= derived
        pending -= derived


def _filter_group_keys(node: StrategyNode) -> frozenset[str] | None:
    """The keys a filter built off one group's rows alone is unique at: that
    group's, whatever grain it claims (`Filters.filter_over_groups_keys_them`)."""
    if len(node.parents) != 1:
        return None
    parent = node.parents[0]
    if not isinstance(parent, GroupNode):
        return None
    keys = frozenset(c.address for c in parent.output_concepts if not c.is_aggregate)
    passed_finer = any(
        c.is_aggregate and not set(c.grain.components) <= keys
        for c in parent.output_concepts
    )
    return None if passed_finer else keys


def _input_contract_projection_grain(
    group_attrs: GroupAttrs, parent_group_ids: set[str] | None = None
) -> frozenset[str]:
    """The consumer's projection grain, once any present row parent may take it."""
    if any(
        contract.may_project_dimension
        and (parent_group_ids is None or contract.parent_group_id in parent_group_ids)
        for contract in group_attrs.input_contracts
    ):
        return group_attrs.input_grain | group_attrs.projection_grain
    return frozenset()


def _input_contract_carry_demands(
    group_attrs: GroupAttrs,
) -> dict[str, frozenset[str]]:
    """What each row parent's edge asks it to carry into the consumer's merge;
    a group merged below the consumer has no edge to it, and is asked nothing."""
    return {
        contract.parent_group_id: contract.preserve_keys
        for contract in group_attrs.input_contracts
        if contract.channel == InputChannel.ROW_STREAM
    }


def _renders_grouped(node: StrategyNode) -> bool:
    """A node holding rows a source plan grouped, though its group's stage-2
    rows are not: a ROOT deduplicated at its datasource or rolled up off a
    summary, the one choice stage 2 does not make. The planner's own forced
    groups (a FINAL or region dedup, `_distinct_rows`) never decide a
    projection."""
    return any(n.grouped_at_source for n in _iter_strategy_nodes(node))


def _fd_at_grain(
    concept: BuildConcept,
    grain_components: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    if concept.address in grain_components:
        return True
    concept_grain = _grain_components(concept)
    if concept_grain and concept_grain <= grain_components:
        return True
    concept_keys = frozenset(concept.keys or set())
    if concept_keys and concept_keys <= grain_components:
        return True
    return strict_fd_determines(environment, grain_components, concept.address)


def _rows_finer_than(
    node: StrategyNode, grain: frozenset[str], environment: BuildEnvironment
) -> bool:
    rows = _resolved_grain(node)
    return bool(rows) and not (
        rows <= grain or strict_fd_determines_all(environment, grain, rows)
    )


def _single_row_node(node: StrategyNode) -> bool:
    return bool(node.output_concepts) and all(
        c.granularity == Granularity.SINGLE_ROW for c in node.output_concepts
    )


def _satisfy_parent_projection_contract(
    parents: list[StrategyNode],
    shaped: list[bool],
    needed: set[str],
    projection_grain_components: frozenset[str],
    environment: BuildEnvironment,
    supplied: list[set[str]],
    kept: Sequence[set[str]] = (),
) -> list[StrategyNode]:
    """Physically satisfy a declared parent projection-grain contract.

    Stage 2 chooses the projection grain. This adapter only decides whether a
    parent can be safely wrapped to satisfy that grain before it merges with an
    already-shaped sibling; it must not infer a target grain from sibling
    outputs or group attrs. `shaped[i]` says parent `i`'s rows are already
    shaped: it is never projected, and with none shaped nothing is.
    `supplied[i]` is what parent `i` supplies its siblings: in a per-group
    merge, what its group renders (`renders`), not what its node outputs.
    `kept[i]` are columns a projection of parent `i` keeps whatever a
    sibling claims.
    """
    if len(parents) <= 1 or not projection_grain_components:
        return parents

    # Pre-grouping a dimension parent to the group grain only makes sense to
    # protect an ALREADY-grouped sibling (an aggregate at the group grain) from
    # being fanned out by a row-grain detail merge. When every parent is a
    # row-grain scan feeding INTO this aggregate, there is no such sibling;
    # projecting one to the group grain just strips its finer row-grain join
    # key and the merge degrades to a 1=1 cross product.
    if not any(shaped):
        return parents

    # A leaf scan reports no inputs, which keeps it whole: its rows are the
    # sibling's join partner. Beside only one-row constants (a `by *` total,
    # joined on 1=1) nothing pairs on its rows, so it is projected like a
    # merge would be (#964).
    constants_only = all(
        _single_row_node(parent)
        for parent, is_shaped in zip(parents, shaped)
        if is_shaped
    )
    projected: list[StrategyNode] = []
    for idx, parent in enumerate(parents):
        if shaped[idx]:
            projected.append(parent)
            continue
        # What is available TO this parent is its own parents' outputs, not
        # what a sibling supplies: a WINDOW sibling READS `event_time` and
        # supplies only `lag(event_time)`, so crediting it with its inputs
        # would strip `event_time` off the dimension parent.
        own = {output.address for output in parent.usable_outputs}
        decision = _projection_for(
            parent,
            needed,
            projection_grain_components,
            environment,
            own if constants_only and not parent.parents else None,
            [held for j, held in enumerate(supplied) if j != idx],
        )
        if decision is not None and kept:
            decision = _keeping(decision, kept[idx], parent, environment)
        if decision is None or (
            decision.regroup and _distinct_already(parent, decision.concepts)
        ):
            projected.append(parent)
        elif decision.regroup:
            projected.append(
                GroupNode(
                    output_concepts=decision.concepts,
                    input_concepts=decision.concepts,
                    environment=environment,
                    parents=[parent],
                )
            )
        else:
            projected.extend(
                _wrap_for_grain(
                    parent, decision.concepts, environment, projection_grain_components
                )
            )
    return projected


def _distinct_already(parent: StrategyNode, concepts: list[BuildConcept]) -> bool:
    """Grouping `parent` to `concepts` keeps every row: they hold its grain.
    The group would name its rows as another relation's, which no later merge
    of the same rows recognizes."""
    grain = _resolved_grain(parent)
    return bool(grain) and grain <= {c.address for c in concepts}


@dataclass(frozen=True)
class _ParentProjection:
    concepts: list[BuildConcept]
    # group to the concepts themselves, keeping a bridge key, rather than wrap
    regroup: bool = False


def _keeping(
    decision: _ParentProjection,
    kept: set[str],
    parent: StrategyNode,
    environment: BuildEnvironment,
) -> _ParentProjection:
    """`decision` carrying the `kept` columns it would drop that are values of
    the columns it keeps (`Filters.elected_value_is_kept`). One keyed off a
    column it drops, a sibling renders by that key."""
    columns = {c.address for c in decision.concepts}
    dropped = (kept & {o.address for o in parent.usable_outputs}) - columns
    dropped = _fd_at_grain_addresses(dropped, frozenset(columns), environment)
    if not dropped:
        return decision
    return _ParentProjection(
        decision.concepts + _concepts_at(environment, sorted(dropped)),
        decision.regroup,
    )


def _fd_at_grain_addresses(
    addresses: set[str], grain: frozenset[str], environment: BuildEnvironment
) -> set[str]:
    return {
        addr
        for addr in addresses
        if (c := _concept_at(environment, addr)) is not None
        and _fd_at_grain(c, grain, environment)
    }


def _unbridged(
    projected: set[str], siblings: list[set[str]], environment: BuildEnvironment
) -> list[set[str]]:
    """The siblings a parent projected to `projected` does not meet: neither
    sharing a column with it nor paired with a sibling that does. Siblings
    pair on unfiltered columns: a filtered value is NULL on the rows it
    rejects."""
    pairing = [
        {
            a
            for a in held
            if (c := _concept_at(environment, a)) is None
            or c.derivation != Derivation.FILTER
        }
        for held in siblings
    ]
    reached: set[str] = set().union(
        *(pairs for held, pairs in zip(siblings, pairing) if held & projected)
    )
    pending = [held for held in siblings if not held & projected]
    while met := [held for held in pending if held & reached]:
        pending = [held for held in pending if not held & reached]
        reached = reached.union(*met)
    return pending


def _bridge_projection(
    parent: StrategyNode,
    fd_needed: set[str],
    carry: set[str],
    available: set[str],
    siblings: list[set[str]],
    projection_grain_components: frozenset[str],
    environment: BuildEnvironment,
) -> _ParentProjection | None:
    """The parent regrouped to keep its bridge to a barrier sibling it
    shares no projected key with, or None when it shares one with each."""
    other_outputs: set[str] = set().union(*siblings)
    # When the dimension's projected grain (fd_needed) shares NO key with the
    # barrier sibling, the post-projection merge has nothing to join on and
    # cross-joins ON 1=1: the bridge between the two is a projection-grain
    # key the sibling outputs but fd_needed dropped (an aggregate's
    # input-grain key, `ride_date` linking `start_station.id` to the inner
    # `daily_rides` aggregate). Keep that bridge by grouping to the combined
    # grain, a per-(dim,key) dedup CTE. Guarded on disjointness so the
    # normal case (a dimension that already shares its keys with the
    # aggregate) is left to `_wrap_for_grain` untouched. The bridge may only
    # be DERIVABLE here (the dimension carries `ride_start_time`, from which
    # `ride_date` projects), so test satisfiability.
    join_keys = {
        addr
        for addr in projection_grain_components
        if addr not in fd_needed
        and addr in other_outputs
        and (c := _concept_at(environment, addr)) is not None
        and concept_satisfiable(c, available)
    }
    # a key shared with one sibling pairs only the siblings that one meets:
    # one holding `city` beside one holding `species` and `tree_form` meets
    # the parent's `tree_form` on nothing
    # (`Filters.split_keys_pair_on_the_row_stream`)
    unbridged = _unbridged(fd_needed, siblings, environment)
    if not any(join_keys & held for held in unbridged):
        return None
    # The GroupNode reads from `parent`, so its grain may only include
    # concepts the parent actually outputs. `fd_needed` is derived from
    # what is available to the parent (its own parents' outputs) and can
    # contain an FD attribute the parent drops, e.g. a row key that is
    # FD-determined by the row grain but lives only as a WHERE filter
    # applied at the scan, never as a column here. Grouping on it would
    # fail input validation; keep only real outputs.
    own_outputs = {output.address for output in parent.usable_outputs}
    return _ParentProjection(
        _concepts_at(
            environment, sorted((fd_needed | join_keys | carry) & own_outputs)
        ),
        regroup=True,
    )


def _projection_for(
    parent: StrategyNode,
    needed: set[str],
    projection_grain_components: frozenset[str],
    environment: BuildEnvironment,
    available: set[str] | None,
    siblings: list[set[str]],
) -> _ParentProjection | None:
    """How one unshaped parent is projected to the contract grain beside
    `siblings`, each given as what it supplies; None keeps it as built.
    `available` overrides what the parent's own parents offer it."""
    grain = projection_grain_components
    other_outputs: set[str] = set().union(*siblings)
    own_outputs = {output.address for output in parent.usable_outputs}
    if available is None:
        available = parent_output_addresses(parent)
    parent_needed = available & needed
    fd_candidates = _fd_at_grain_addresses(parent_needed, grain, environment)
    # A sibling supplies a grain key, and an attribute this parent only
    # reads (#972: the species' fit beside a class computed off the trees):
    # neither is this parent's to project, and a projection to a column it
    # does not output cannot render.
    fd_needed = {
        addr
        for addr in fd_candidates
        if addr not in other_outputs or (addr not in grain and addr in own_outputs)
    }
    if parent_needed - fd_candidates:
        return None
    concepts = _concepts_at(environment, sorted(fd_needed))
    # `parent_needed` is measured off the parent's INPUTS, so a value the
    # parent computes itself (a BASIC sibling's `revenue`, a date
    # projection) is invisible to it, and the projection below would strip
    # it, leaving the consuming aggregate with no source for that output.
    # Carry those through. Restricted to FD-at-grain so the projection's
    # row count is unchanged, and to what no sibling parent already
    # supplies, so this never re-shapes a plain dimension re-join. One
    # that is NOT FD at the grain (`quantity as q` beside `count(...) by
    # item_desc`) cannot be projected to it at all: the parent stays as
    # built, like an input in `non_fd_needed`.
    own_needed = {
        address
        for address in own_outputs
        if address in needed
        and address not in parent_needed
        and address not in other_outputs
    }
    carry = _fd_at_grain_addresses(own_needed, grain, environment)
    # a value computed over finer rows, FD at the grain, is projected to
    # it (a class by species off the trees, #972); a leaf scan reports no
    # inputs and stays whole (see above), and rows at the grain already
    # need no projection
    if own_needed - carry or not (
        concepts
        or (carry and parent.parents and _rows_finer_than(parent, grain, environment))
    ):
        return None
    concepts.extend(_concepts_at(environment, sorted(carry)))
    bridged = _bridge_projection(
        parent, fd_needed, carry, available, siblings, grain, environment
    )
    return bridged or _ParentProjection(concepts)


def _orthogonal_dedup(
    parent_node: StrategyNode,
    needed_concepts: list[BuildConcept],
    merge_grain_components: frozenset[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """`parent_node` collapsed to distinct rows of the needed projection and
    the merge keys it carries; itself when it cannot supply them."""
    parent_usable = {o.address for o in parent_node.usable_outputs}
    distinct_by_addr: dict[str, BuildConcept] = {}
    for needed in needed_concepts:
        distinct_by_addr.setdefault(needed.address, needed)
    for addr in sorted(merge_grain_components & parent_usable):
        key_concept = _concept_at(environment, addr)
        if key_concept is not None:
            distinct_by_addr.setdefault(addr, key_concept)
    distinct_outputs = list(distinct_by_addr.values())
    if any(o.address not in parent_usable for o in distinct_outputs):
        return parent_node
    return _forced_dedup(parent_node, distinct_outputs, environment)


def _determined_by_axis(
    concept: BuildConcept,
    grain_components: frozenset[str],
    axis: frozenset[str],
    environment: BuildEnvironment,
    rows_within_axis: bool,
) -> bool:
    """Whether the rows' identity `axis` determines `concept`, so it rides
    that identity rather than its own grain. A grain reaching past the axis
    rides it too, off rows finer than it (`r.v1` by `r.city, r.species` the
    axis `r.species` fixes, 235531)."""
    return (
        (
            grain_components.isdisjoint(axis)
            or (not grain_components <= axis and not rows_within_axis)
        )
        # The concept-map FD closure is the authority on "is this
        # determined by that": it walks grain, keys and equivalence
        # classes transitively (nation.id -> customer.id), which
        # neither a raw `keys` subset test nor
        # `BuildGrain.from_concepts` does on its own; `from_concepts`
        # folds the property hierarchy only, so an enum declared `key
        # city` that a source binds at grain(tree_id) never folds into
        # it.
        and strict_fd_determines(environment, axis, concept.address)
    ) or (
        # a value at a grain the rows determine (`sum(x) by city, species`
        # beside `tree_id`): bucketed at its own grain it pairs with the
        # rows on the keys both carry, short of `city`
        concept.is_aggregate
        and not grain_components <= axis
        and all(strict_fd_determines(environment, axis, c) for c in grain_components)
    )


def _bucket_grain(
    concept: BuildConcept,
    merge_grain_components: frozenset[str],
    parent_grain_components: frozenset[str],
    parent_outputs: set[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The grain `concept` is projected at off the parent."""
    # Each concept's natural grain is the key it functionally depends on
    # (e.g. text_id is a property of customer.id, so its grain is
    # {customer.id}). `BuildGrain.from_concepts([c])` is the wrong helper
    # here: that asks "what grain do these concepts collectively require",
    # which can include the concept itself as a self-key.
    grain_components = _grain_components(concept)
    # A dimension reached *through* the merge grain key (its `keys` are the
    # merge grain) is functionally determined by it and already lives in
    # this parent at that grain, e.g. `order.customer.id` (keys={order.id})
    # selected next to `sum(...) by order.id`. Deduping it to its own
    # key-grain ({order.customer.id}) drops `order.id`, so the FINAL merge
    # loses its join key and degrades to `ON 1=1` (fan-out). Project it at
    # the merge grain instead, keeping the join key. Only the part of the
    # merge grain this parent can SUPPLY participates: a parent that
    # carries `customer_sk` but not the sibling aggregate's `state` still
    # projects its FD dims at {customer_sk}; demanding the full axis would
    # shatter the scan into self-grain buckets with no join key.
    #
    # With no merge grain to supply (a pure projection: no aggregate, no
    # rowset, so the join plan pins nothing) fall back to
    # the parent's own grain, then to the concept's own keys. A dimension
    # this parent's rows determine must ride that identity rather than
    # dedup to its own key-grain, or two properties of one key bound by a
    # single key-grain source become two keyless GroupNodes and the merge
    # pairs every key with every value.
    axis = (merge_grain_components or parent_grain_components) & parent_outputs
    if not axis:
        axis = frozenset(concept.keys or ()) & parent_outputs
    # A member of the identity the rows are unique on: bucketed alone,
    # it shares no key with the axis's other members.
    rows_within_axis = bool(parent_grain_components) and (
        parent_grain_components <= strict_fd_closure(environment, axis)
    )
    if concept.address in axis or (
        axis
        and _determined_by_axis(
            concept, grain_components, axis, environment, rows_within_axis
        )
    ):
        return axis
    return grain_components


def _grain_wrap(
    parent_node: StrategyNode,
    grain_comps: frozenset[str],
    concepts: list[BuildConcept],
    parent_grain_components: frozenset[str],
    parent_outputs: set[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """`parent_node` aggregated to one bucket's grain; itself when already
    there, when it is one row, or when it cannot supply the bucket."""
    if (
        grain_comps == parent_grain_components
        or not grain_comps
        or _single_row_node(parent_node)
    ):
        return parent_node
    if not grain_comps <= parent_outputs:
        return parent_node
    grain_concepts = _concepts_at(environment, grain_comps)
    # Dedup by address, keep concept order stable.
    outputs_by_addr: dict[str, BuildConcept] = {}
    for c in concepts + grain_concepts:
        outputs_by_addr.setdefault(c.address, c)
    outputs = list(outputs_by_addr.values())
    if any(output.address not in parent_outputs for output in outputs):
        return parent_node
    return GroupNode(
        output_concepts=outputs,
        input_concepts=outputs,
        environment=environment,
        parents=[parent_node],
    )


def _wrap_for_grain(
    parent_node: StrategyNode,
    needed_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    merge_grain_components: frozenset[str] = frozenset(),
    dedup_orthogonal: bool = False,
) -> list[StrategyNode]:
    """When a parent feeds a merge edge, its grain may be wider than the
    natural grain of the concepts the merge actually wants; joining the
    parent's wider-grain rows into a per-key aggregate blows up cardinality.

    For each natural-grain bucket among `needed_concepts`, emit a GroupNode
    that aggregates `parent_node` to that grain and exposes only those
    concepts plus the grain keys. Buckets whose grain already matches the
    parent's grain pass through unchanged. Applies to intermediate aggregates
    as well as roots (a `sum(...) by (a, b)` whose downstream merge only needs
    grain `{a}` for one column)."""
    if not needed_concepts:
        return [parent_node]

    # A needed concept that is NOT functionally determined by the merge grain is
    # a finer/orthogonal row key (e.g. `product_id` next to a `group(store_id) by
    # wh_id` whose merge grain is {store_id, wh_id}). Bucketing it to its own
    # natural grain shatters the scan into per-key GroupNodes that share no join
    # key, so the FINAL merge cross-joins them ON 1=1 (a forced-join disambiguator
    # selecting a group property alongside an unrelated key). Keep the parent
    # whole at its row grain; the FINAL dedup groups it down to the output grain.
    # UNLESS the caller says that dedup never runs (`dedup_orthogonal`: a
    # ROLLUP/CUBE/GROUPING SETS sibling makes the FINAL skip it, since a dedup
    # would re-aggregate the subtotal rows); then collapse to distinct rows of
    # the needed projection + join keys HERE, one GroupNode so the join keys
    # stay beside the orthogonal dims (a leaf dim outside the grouping key list
    # must join back per distinct pair, not per source row).
    if merge_grain_components and any(
        not _fd_at_grain(concept, merge_grain_components, environment)
        for concept in needed_concepts
    ):
        if not dedup_orthogonal:
            return [parent_node]
        return [
            _orthogonal_dedup(
                parent_node, needed_concepts, merge_grain_components, environment
            )
        ]

    parent_grain = parent_node.grain or parent_node.resolve().grain
    parent_grain_components = frozenset(parent_grain.components)
    parent_outputs = {o.address for o in parent_node.usable_outputs}
    by_grain: dict[frozenset[str], list[BuildConcept]] = defaultdict(list)
    for concept in needed_concepts:
        grain_components = _bucket_grain(
            concept,
            merge_grain_components,
            parent_grain_components,
            parent_outputs,
            environment,
        )
        by_grain[grain_components].append(concept)
    return [
        _grain_wrap(
            parent_node,
            grain_comps,
            concepts,
            parent_grain_components,
            parent_outputs,
            environment,
        )
        for grain_comps, concepts in by_grain.items()
    ]


def _dedup_to_targets(
    node: StrategyNode, targets: list[BuildConcept], environment: BuildEnvironment
) -> StrategyNode:
    if isinstance(node, MergeNode):
        # Narrow to the requested grain *before* force-grouping: a MergeNode
        # exposes its join/filter columns as outputs, so force_group alone
        # would GROUP BY the full merge grain and dedup nothing.
        node.force_group = True
        node.set_output_concepts(
            unique(targets, "address"), rebuild=False, change_visibility=False
        )
        node.rebuild_cache()
        return node
    # A rollable aggregate exposed by a row-preserving scan being grouped to a
    # coarser grain is a precomputed value at the finer grain (a
    # materialized-root rollup from a finer summary table), so re-aggregate it
    # with SUM rather than dedup it. Exact-grain materialized aggregates never
    # reach here: their scan already matches the target grain, so no group is
    # required.
    rollup = _stored_partials(node, targets)
    return GroupNode(
        output_concepts=targets,
        input_concepts=targets,
        environment=environment,
        parents=[node],
        partial_concepts=list(node.partial_concepts),
        preexisting_conditions=node.preexisting_conditions,
        hidden_concepts=set(node.hidden_concepts) if node.hidden_concepts else None,
        rollup_concepts=rollup or None,
    )


def _stored_partials(
    node: StrategyNode, targets: list[BuildConcept]
) -> list[BuildConcept]:
    """The rollable aggregates of `targets` that `node` holds as partials, at a
    grain finer than their own. One at its own grain is final, a value of its
    keys, which a coarser dedup groups by and never re-sums
    (`SelectGrain.by_keys_split_tuple`)."""
    resolved = node.resolve()
    # a finished aggregate joined beside finer rows is no partial of them
    held = {c.address for c in resolved.rollup_concepts}
    rollable = [
        o
        for o in targets
        if o.address in held and o.is_aggregate and _is_rollable_aggregate(o)
    ]
    return pending_rollups(rollable, resolved.grain) if rollable else []


def _filtered_rows(
    parents: list[StrategyNode], where: BuildWhereClause, environment: BuildEnvironment
) -> SelectNode:
    """`parents`' rows under `where`, with every column they output."""
    outputs = list(
        {o.address: o for parent in parents for o in parent.output_concepts}.values()
    )
    return SelectNode(
        input_concepts=outputs,
        output_concepts=outputs,
        environment=environment,
        parents=parents,
        conditions=where.conditional,
    )
