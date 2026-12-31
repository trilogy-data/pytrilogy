"""A scan chain widened to carry a join key."""

from collections.abc import Collection

from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines_all
from trilogy.core.models.build.null_reads import null_sensitive
from trilogy.core.processing.aggregate_rollup import reads_partial_coarser
from trilogy.core.processing.nodes import (
    FilterNode,
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
    UnionNode,
)
from trilogy.core.processing.scan_partials import scan_partial_addresses

from .constants import ROW_SHAPE_BARRIER_DERIVATIONS
from .projection import (
    concept_satisfiable,
    parent_output_addresses,
    renderable_addresses,
    renders_at,
    row_lineage_arguments,
    widen_projection,
)
from .strategy_common import _row_lineage_closure


def _row_source_parents(node: StrategyNode) -> list[StrategyNode]:
    """`node`'s parents less a membership's set feeders, which it reads by a
    subselect and never as rows: a scan of a table with one wired feeder has
    no row parent."""
    sets = {c.address for c in node.existence_concepts}
    return [
        p
        for p in node.parents
        if not sets or not {o.address for o in p.output_concepts} <= sets
    ]


# A declared join key is normally one hop from the scan that binds it; the cap
# stops a pathological chain from walking the whole plan per key.
_JOIN_KEY_CHAIN_LIMIT = 4


# Node kinds whose projection can be widened with a column derived from their
# own row inputs without changing which rows they emit: plain projections,
# non-grouping merges, virt-filter/WHERE projections (a FilterNode restricts
# rows, never regroups them) and unions (widened arm-by-arm, all or nothing).
_WIDENABLE_PROJECTIONS = (SelectNode, MergeNode, FilterNode, UnionNode)


def _widen_scan_chain(
    node: StrategyNode,
    concept: BuildConcept,
    depth: int = 0,
    environment: BuildEnvironment | None = None,
) -> bool:
    """Project `concept` off `node`, widening the passthrough projection chain
    beneath it when `node`'s own inputs cannot satisfy it. Returns whether the
    concept ends up on `node`.

    A merge parent can sit one or more projections above the scan that binds the
    key (`count(grain(k) ? ...)` inserts a hash projection under the dedup group,
    itself over the fact merge). Only the scan sees the key's column, so without
    descending to it the declared key stops being carryable and the merge
    cross-joins ON 1=1."""
    if concept.address in {o.address for o in node.output_concepts}:
        # a hidden join handle is carried, but no consumer reads it
        if concept.address in node.hidden_concepts:
            node.unhide_output_concepts([concept])
        return True
    if not isinstance(node, _WIDENABLE_PROJECTIONS) or _pads_null_sensitive(
        node, concept
    ):
        return False
    available = renderable_addresses(node)
    if not renders_at(node, concept, available):
        if depth >= _JOIN_KEY_CHAIN_LIMIT:
            return False
        # A single-stream projection (SelectNode, FilterNode) would change what
        # the widened column means if it descended a fan-in; a MergeNode joins
        # its parents, so any arm that binds the key can supply it. A union is
        # widened only from what every arm already renders: descending its arms
        # one by one could leave some carrying a column the stack lacks. A
        # grain-collapsing parent is never widened: that would move its
        # grouping key.
        if isinstance(node, UnionNode):
            return False
        # A set a membership reads is no stream of this node's rows.
        rows = _row_source_parents(node)
        if isinstance(node, (SelectNode, FilterNode)) and len(rows) != 1:
            return False
        if not any(
            _widen_below(below, concept, depth + 1, environment) for below in rows
        ) and not _widen_inputs_below(node, concept, available, depth):
            return False
        available = renderable_addresses(node)
    # an aggregate or window computed here would read this node's rows, not
    # the statement's (a rank over a scan's raw launches)
    if _carry_needs_own_node(concept, available) or _reads_pending_partial(
        node, concept
    ):
        return False
    widen_projection(
        node,
        [concept],
        input_candidates=_row_lineage_closure(concept),
        available_addresses=available,
    )
    return True


def _reads_pending_partial(node: StrategyNode, concept: BuildConcept) -> bool:
    """A value over a partial `node` holds per finer key is computed once the
    partial is re-summed, never carried here as a key."""
    resolved = node.resolve()
    return reads_partial_coarser([concept], resolved.rollup_concepts, resolved.grain)


def _widen_below(
    node: StrategyNode,
    concept: BuildConcept,
    depth: int,
    environment: BuildEnvironment | None,
) -> bool:
    if isinstance(node, _WIDENABLE_PROJECTIONS) and not node.force_group:
        return _widen_scan_chain(node, concept, depth, environment)
    return environment is not None and _widen_determined_dedup(
        node, concept, depth, environment
    )


def _widen_determined_dedup(
    node: StrategyNode,
    concept: BuildConcept,
    depth: int,
    environment: BuildEnvironment,
) -> bool:
    """A dedup group (every output passed through from its parents) carries a
    column its outputs determine: its rows stay one per group (`tree_form` on
    a dedup holding `species`)."""
    if not isinstance(node, GroupNode) or not node.parents:
        return False
    outputs = {o.address for o in node.output_concepts}
    if not outputs <= parent_output_addresses(node) or not strict_fd_determines_all(
        environment, outputs, {concept.address}
    ):
        return False
    if not any(
        _widen_scan_chain(inner, concept, depth + 1, environment)
        for inner in node.parents
    ):
        return False
    widen_projection(node, [concept], input_candidates=[concept])
    return True


def _pads_null_sensitive(node: StrategyNode, concept: BuildConcept) -> bool:
    """A scan binding `concept` partially computes it on its own rows only; a
    null-sensitive one (a CASE with an ELSE) takes a value on the rows a join
    pads, so it is computed above that join (`network_build._candidate`)."""
    return (
        isinstance(node, SelectNode)
        and node.datasource is not None
        and null_sensitive(concept)
        and bool(
            scan_partial_addresses(
                node.datasource,
                [concept],
                {c.concept.address for c in node.datasource.columns},
                partial_is_full=node.partial_is_full,
            )
        )
    )


def computes_for_every_member(
    node: StrategyNode, value: BuildConcept, keys: set[str]
) -> bool:
    """`node`'s rows are the members of `keys`, each of them, and hold what
    `value` reads: no NULL key, and no binding that may lack a member."""
    resolved = node.copy().resolve()
    return (
        isinstance(node, _WIDENABLE_PROJECTIONS)
        and keys <= {o.address for o in node.output_concepts}
        and not keys & {c.address for c in resolved.nullable_concepts}
        and not keys & {c.address for c in resolved.partial_concepts}
        and not _pads_null_sensitive(node, value)
        and not _reads_pending_partial(node, value)
        and renders_at(node, value, renderable_addresses(node))
    )


def _widen_inputs_below(
    node: StrategyNode, concept: BuildConcept, available: set[str], depth: int
) -> bool:
    """Carry `concept`'s missing row inputs up from `node`'s parents, so a
    merge computes it on its joined rows."""
    if not isinstance(node, MergeNode):
        return False
    for arg in row_lineage_arguments(concept):
        if concept_satisfiable(arg, available):
            continue
        if not any(
            isinstance(below, _WIDENABLE_PROJECTIONS)
            and not below.force_group
            and _widen_scan_chain(below, arg, depth + 1)
            for below in node.parents
        ):
            return False
        available = renderable_addresses(node)
    return concept_satisfiable(concept, available)


def _carry_needs_own_node(
    concept: BuildConcept, available: Collection[str] = frozenset()
) -> bool:
    """True when synthesizing ``concept`` from a parent's row stream would need
    a row-shaping node of its own (aggregate, window, recursion, ...), so it
    cannot be widened onto a scan.

    A ROWSET handle terminates the walk: its value arrives materialized at the
    rowset boundary rather than being recomputed here, so a derived key over one
    (`agg.period + 53`) stays carryable onto a scan its relation binds. So
    does a column already ``available``: its value is the statement's, and an
    expression over it (`rank > 1`) is computed per row.
    """
    stack = [concept]
    seen: set[str] = set()
    while stack:
        current = stack.pop()
        if current.address in seen:
            continue
        seen.add(current.address)
        if (
            current.derivation == Derivation.ROWSET
            or current.address in available
            or not current.pseudonyms.isdisjoint(available)
        ):
            continue
        if current.derivation in ROW_SHAPE_BARRIER_DERIVATIONS:
            return True
        if current.lineage:
            stack.extend(current.lineage.concept_arguments)
    return False
