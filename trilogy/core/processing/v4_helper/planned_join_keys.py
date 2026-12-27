"""The join keys a node carries: widenings with carried keys, passthrough
groups and unnests."""

from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.rowsets import rowset_of
from trilogy.core.processing.nodes import (
    GroupNode,
    StrategyNode,
    UnnestNode,
    WindowNode,
)

from .planned_key_widening import (
    _WIDENABLE_PROJECTIONS,
    _carry_needs_own_node,
    _reads_pending_partial,
    _widen_scan_chain,
)
from .projection import (
    iter_row_lineage,
    lineage_existence_parts,
    parent_output_addresses,
    renderable_addresses,
    renders_at,
    widen_projection,
)
from .strategy_common import _row_lineage_closure


def _widen_passthrough_group(
    group: StrategyNode, join_key_concepts: list[BuildConcept]
) -> None:
    group_outputs = {o.address for o in group.output_concepts}
    # `inner` must rebuild per key (it is `group`'s parent, so a stale QDS would
    # be what `group` resolves against); `group` itself only needs one at the end.
    group_dirty = False
    for concept in join_key_concepts:
        if concept.address in group_outputs:
            continue
        for inner in group.parents:
            # `force_group` on the inner scan is fine here: the wrapping
            # GroupNode being widened performs the dedup either way.
            if not _widen_scan_chain(inner, concept):
                continue
            group_dirty |= widen_projection(
                group, [concept], input_candidates=[concept], rebuild=False
            )
            group_outputs.add(concept.address)
            break
    if group_dirty:
        group.rebuild_cache()


def _carried_handle_is_partial(
    environment: BuildEnvironment, concept: BuildConcept, available: set[str]
) -> bool:
    """A rowset handle carried onto a non-rowset scan is a PARTIAL binding
    when the scan's own member of the handle's scoped relation spans only
    part of the handle's domain: the member is a declared SUBSET side, or the
    relation is coalescing (`union`) so any single arm under-covers the axis.
    The anchor of a subset relation still carries the handle complete. Without
    the marking the scan's spelling of the handle reads as a full binding, the
    boundary dedups away as extraneous, and the readback adopts the scan's own
    key domain."""
    if concept.derivation != Derivation.ROWSET:
        return False
    subset_sides = environment.domain_graph.subset_sources()
    coalescing = environment.domain_graph.coalescing_relation_members()
    for canonical, members in environment.scoped_join_key_groups.items():
        if concept.address != canonical and concept.address not in members:
            continue
        bound = ((members | {canonical}) - {concept.address}) & available
        if not bound:
            continue
        if bound & subset_sides or members & coalescing:
            return True
    return False


def _carry_reads_a_set(concept: BuildConcept, parent: StrategyNode) -> bool:
    """Synthesizing ``concept`` on ``parent`` probes a set by address, and the
    rows the parent reads passed a condition probing a set of that address. A
    set's text is two sets where a WHERE reads every row and a select target
    the rows it kept (`Filters.kept_set_is_no_where_set`): the probe would read
    the WHERE's (`Filters.carried_key_reads_kept_set`)."""
    probed = set().union(
        *(lineage_existence_parts(c)[0] for c in iter_row_lineage(concept))
    )
    return bool(probed) and not probed.isdisjoint(_ancestor_sets(parent))


def _ancestor_sets(node: StrategyNode) -> set[str]:
    """The sets a condition gating the rows `node` reads probes."""
    out: set[str] = set()
    seen: set[int] = set()
    stack = list(node.parents)
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if current.conditions is not None:
            out |= {
                c.address
                for group in current.conditions.existence_arguments
                for c in group
            }
        stack.extend(current.parents)
    return out


def _carries_join_key(
    parent: StrategyNode,
    concept: BuildConcept,
    available: set[str],
    parent_rowsets: set[str],
) -> bool:
    """Whether leaf projection `parent` can render join key `concept` off
    what it can render (`available`)."""
    # A handle names a column of its own boundary. Another rowset's
    # boundary holding a mate of it (`union join agg.item = ss.item`)
    # would render the mate's value under the handle's address.
    if parent_rowsets and (name := rowset_of(concept)) and name not in parent_rowsets:
        return False
    if not renders_at(parent, concept, available):
        return False
    # Carrying a key the parent does not already emit means SYNTHESIZING
    # it from that parent's row inputs. A grain-collapsing derivation
    # cannot render that way (it needs its own aggregate/window node),
    # so widening a plain scan onto one emits a column nothing can
    # source (`avg(amount) by part` asked of the bare `rows` scan).
    if _carry_needs_own_node(concept, available):
        return False
    if _carry_reads_a_set(concept, parent):
        return False
    return not _reads_pending_partial(parent, concept)


def _widen_with_carried_keys(
    parent: StrategyNode,
    carried: list[BuildConcept],
    input_candidates: list[BuildConcept],
    available: set[str],
    parent_rowsets: set[str],
    environment: BuildEnvironment,
) -> None:
    """Widen `parent` onto the carried keys, partial where it holds them so."""
    # Outputs and partials both feed the same resolve; batch them into
    # one rebuild at the end.
    dirty = widen_projection(
        parent,
        carried,
        input_candidates=input_candidates,
        available_addresses=available,
        rebuild=False,
    )
    if any(o.derivation == Derivation.ROWSET for o in parent.output_concepts):
        existing_partials = {c.address for c in parent.partial_concepts}
        parent.partial_concepts.extend(
            [
                c
                for c in carried
                if c.derivation != Derivation.ROWSET
                and c.address not in existing_partials
            ]
        )
        dirty = True
    if not parent_rowsets:
        existing_partials = {c.address for c in parent.partial_concepts}
        partial_handles = [
            c
            for c in carried
            if c.address not in existing_partials
            and _carried_handle_is_partial(environment, c, available)
        ]
        if partial_handles:
            parent.partial_concepts.extend(partial_handles)
            dirty = True
    if dirty:
        parent.rebuild_cache()


def _carry_join_keys(
    parents: list[StrategyNode],
    join_key_concepts: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    for parent in parents:
        # A pure dedup GroupNode (every output rides through from its parents;
        # nothing aggregated locally, force_group dedups included) can safely
        # carry a declared join key: the key joins its parents' row stream, and
        # the dedup grain widens with it. Widen the inner scan first, then the
        # group's own projection.
        if isinstance(parent, GroupNode):
            inner_available = parent_output_addresses(parent)
            if parent.parents and all(
                o.address in inner_available for o in parent.output_concepts
            ):
                _widen_passthrough_group(parent, join_key_concepts)
            continue
        if isinstance(parent, (UnnestNode, WindowNode)):
            _widen_row_passthrough(parent, join_key_concepts)
            continue
        if parent.force_group or not isinstance(parent, _WIDENABLE_PROJECTIONS):
            continue
        # A leaf datasource scan can still emit any column its datasource binds,
        # so a partial merge key (a fact's `?d1` column that canonicalizes to the
        # declared join key) is carried as the join key instead of the merge
        # cross-joining the sibling that owns the key's complete domain (a
        # date-spine LEFT_OUTER merge: facts.d1->s1 vs the spine's complete s1 ->
        # `FULL JOIN ... on 1=1` cartesian).
        available = renderable_addresses(parent)
        if not available:
            continue
        parent_outputs = {concept.address for concept in parent.output_concepts}
        parent_rowsets = environment.rowsets_of(parent_outputs)
        # An existence concept is consumed via a subselect, not joined as a
        # row column, so it can't be carried as a widenable output.
        existence = {concept.address for concept in parent.existence_concepts}
        carried = [
            concept
            for concept in join_key_concepts
            if concept.address not in parent_outputs
            and concept.address not in existence
            and _carries_join_key(parent, concept, available, parent_rowsets)
        ]
        if carried:
            input_candidates = [
                c for concept in carried for c in _row_lineage_closure(concept)
            ]
            _widen_with_carried_keys(
                parent,
                carried,
                input_candidates,
                available,
                parent_rowsets,
                environment,
            )


def _widen_row_passthrough(
    node: UnnestNode | WindowNode, join_key_concepts: list[BuildConcept]
) -> None:
    """An unnest repeats each parent row per element and a window emits each
    once, so either carries any column its parent already emits beside the
    element or the rank; it computes nothing else. An unnest's
    element is emitted under any merge twin of it too (`ecoregion_id` beside
    `unnest(native_ecoregions)`), which is no parent column to carry."""
    outputs = {
        address for c in node.output_concepts for address in (c.address, *c.pseudonyms)
    }
    from_parents = parent_output_addresses(node)
    carried = [
        c
        for c in join_key_concepts
        if c.address not in outputs and c.address in from_parents
    ]
    if carried:
        widen_projection(node, carried, input_candidates=carried)
