"""The parent nodes a group reads: candidates, roots a slice reads and
the parents a descendant covers."""

from collections.abc import Sequence

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines_all
from trilogy.core.processing.join_key_groups import axis_scalar_reads
from trilogy.core.processing.nodes import FilterNode, StrategyNode

from .constants import AGGREGATING_DERIVATIONS, GROUPING_DERIVATIONS
from .edges import EdgeMap
from .existence_wiring import _CleanFeederCache
from .extent_ownership import takes_a_value_on_padding
from .group_graph_base import read_row_parents
from .group_parent_slices import _counted_spans, _parent_for_consumer, _ParentReads
from .group_parts import ParentBuild, RootRequest
from .history import V4History
from .models import GroupAttrs
from .planned_keys import _may_cover
from .strategy_common import _one_entity_beside_paired_facts


def _valued_on_another_fact(
    members: Sequence[str], environment: BuildEnvironment
) -> bool:
    """A row derivation that takes a value where its own keys are absent
    (`case when amount > 6 ... else 'small'`), under a plan whose rows only a
    join of facts holds: no single source witnesses them, so the shared scan
    pads each fact's keys on the other's rows. It is computed on a slice of its
    own fact, before that padding."""
    keyspace = environment.span_scope.keyspace
    if not keyspace.rows_pair_facts:
        return False
    return any(
        takes_a_value_on_padding(
            m,
            keyspace.row_absent(keyspace.keys_of(m)),
            keyspace,
            environment,
        )
        for m in members
    )


def _reads_only_merged_attributes(
    members: Sequence[str], environment: BuildEnvironment
) -> bool:
    """A row derivation of merged attributes alone (`s_year + 1` under `union
    join w_year = s_year`) is a value of the attribute: computed on a slice of
    it, never on the rows that pair the arms."""
    concepts = [environment.concepts.get(m) for m in members]
    return bool(concepts) and all(
        c is not None and axis_scalar_reads(c, environment) for c in concepts
    )


def _drops_relation_side(
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    pgid: str,
    node: StrategyNode,
    other_pgid: str,
    other: StrategyNode,
    beside: list[tuple[set[str], StrategyNode]],
) -> bool:
    """A WHERE gate over a rowset boundary's rows stands in for it only
    holding the boundary's join keys: one keyed by `t.city` pairs with no
    other side of `t.k = r.k`, and in `t`'s place it was crossed with `r` on
    nothing (`Rowsets.gate_keeps_its_relation`). A key's mate in a group that
    does not coalesce (`subset`, `merge`) is the key on every row, so a gate
    keyed by `t.k` holds `r.k` too; a `union` mate is NULL on the other
    side's rows. A key the gate carries beside its grain holds only where
    that grain determines the rowset's rows: `max(r.v0) by r.species` does
    not hold `r.tree_form` over rows keyed by `r.v0` too (135559). Any other
    group stands in the same way beside a sibling read for the key's mate
    (`beside`, what each other parent supplies past the stand-in): an
    aggregate at `r.species, t.w0` beside `t` met `t`'s rows on `t.w0` alone
    (`Rowsets.stand_in_keeps_its_relation`). A sibling the stand-in meets on
    its key (`by r.species, t.tree_id`) or on no column is paired right."""
    if attrs[pgid].derivation != Derivation.ROWSET:
        return False
    names = environment.rowsets_of(c.address for c in node.output_concepts)
    keys = environment.rowset_relation_keys(names)
    grain = set(attrs[other_pgid].grain_components) | other.resolve().grain.components
    if not attrs[other_pgid].is_condition and not any(
        supplied & _held_keys(environment, keys)
        and _fans_out(environment, grain, sibling)
        for supplied, sibling in beside
    ):
        return False
    held = grain
    if strict_fd_determines_all(environment, grain, node.resolve().grain.components):
        held = grain | {c.address for c in other.output_concepts}
    return bool(keys) and not _held_keys(environment, keys) & held


def _fans_out(
    environment: BuildEnvironment, grain: set[str], node: StrategyNode
) -> bool:
    """A pairing with `node` on `grain`'s columns of it is many to one: with
    none shared, the merge bridges the two on carried keys instead."""
    shared = grain & {c.address for c in node.output_concepts}
    return bool(shared) and not strict_fd_determines_all(
        environment, shared, node.resolve().grain.components
    )


def _held_keys(environment: BuildEnvironment, keys: set[str]) -> set[str]:
    coalescing = environment.domain_graph.coalescing_relation_members()
    held = set(keys)
    for group in environment.scoped_join_relations():
        if group & keys and not group & coalescing:
            held |= group
    return held


def _parent_candidates(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    gid: str,
    aggregate_inputs: Sequence[str],
) -> list[tuple[str, StrategyNode]]:
    """`gid`'s built row parents; an aggregate's are the inputs it reads."""
    candidates: list[tuple[str, StrategyNode]] = []
    # Existence-kind edges feed a subselect, not the row stream;
    # `_wire_existence` wires them as side-channel parents post-build.
    for pgid in read_row_parents(group_graph, group_edges, attrs, gid):
        node = built.get(pgid)
        if node is not None:
            candidates.append((pgid, node))

    if attrs[gid].derivation == Derivation.AGGREGATE:
        candidates = [(pgid, built[pgid]) for pgid in aggregate_inputs if pgid in built]
    elif attrs[gid].inlined_members:
        raise ValueError(
            f"[v4] {gid} was planned to be computed inline along with "
            f"{list(attrs[gid].inlined_members)}, but is built. This is a "
            "planner bug."
        )
    return candidates


def _slices_roots(consumer: GroupAttrs, environment: BuildEnvironment) -> bool:
    # an unnest repeats its parent's rows, and its readers pair with it on
    # them: a slice of the list alone pairs on nothing
    return consumer.derivation != Derivation.UNNEST and (
        consumer.derivation in GROUPING_DERIVATIONS
        or _valued_on_another_fact(consumer.primary_members, environment)
        or _reads_only_merged_attributes(consumer.primary_members, environment)
        or _one_entity_beside_paired_facts(consumer.primary_members, environment)
    )


def _provides(reads: _ParentReads, pgid: str, node: StrategyNode) -> set[str]:
    if isinstance(node, FilterNode) and node.conditions is not None:
        return set(reads.attrs[pgid].primary_members) & reads.needed
    return {
        address
        for o in node.output_concepts
        for address in (o.address, *(set(o.pseudonyms) & reads.spelled_only))
        if address in reads.needed
    }


def _covers(
    reads: _ParentReads,
    gid: str,
    covered: tuple[str, StrategyNode],
    cover: tuple[str, StrategyNode],
    beside: list[tuple[set[str], StrategyNode]],
) -> bool:
    (pgid, node), (other_pgid, other_node) = covered, cover
    return (
        other_pgid != pgid
        and _may_cover(
            reads.group_graph,
            reads.attrs,
            gid,
            pgid,
            other_pgid,
            row_feeder=not node.existence_concepts and not node.force_group,
        )
        and _provides(reads, pgid, node) <= _provides(reads, other_pgid, other_node)
        and not _drops_relation_side(
            reads.attrs, reads.environment, pgid, node, other_pgid, other_node, beside
        )
    )


def _counts_its_own_rows(reads: _ParentReads, pgid: str, node: StrategyNode) -> bool:
    """A total reads `pgid` for members the select's rows leave out: a WHERE's
    aggregate by the same key holds the column and not those members."""
    return bool(
        reads.slices_roots
        and _counted_spans(
            reads.root_requests.get(pgid),
            _provides(reads, pgid, node),
            reads.environment.span_scope,
        )
    )


def _covered_by_descendant(
    reads: _ParentReads,
    gid: str,
    pgid: str,
    node: StrategyNode,
    candidates: list[tuple[str, StrategyNode]],
) -> bool:
    """Two parents can each cover the other: a row stream below a set and a
    grouping sibling the set reads, both holding what the consumer needs.
    Dropped both, the consumer loses the columns they hold, so the lineage
    descendant stays (73510)."""
    return any(
        _covers(
            reads,
            gid,
            (pgid, node),
            other,
            _beside(reads, gid, candidates, pgid, other),
        )
        and (
            pgid in nx.ancestors(reads.group_graph, other[0])
            or not _covers(
                reads,
                gid,
                other,
                (pgid, node),
                _beside(reads, gid, candidates, other[0], (pgid, node)),
            )
        )
        for other in candidates
    )


def _beside(
    reads: _ParentReads,
    gid: str,
    candidates: list[tuple[str, StrategyNode]],
    pgid: str,
    cover: tuple[str, StrategyNode],
) -> list[tuple[set[str], StrategyNode]]:
    """Each parent beside a covered one, with what it supplies that the cover
    does not. An aggregating consumer has none: it reads its inputs at their
    grain, so a pairing that repeats a stand-in's rows is deduplicated."""
    if reads.attrs[gid].derivation in AGGREGATING_DERIVATIONS:
        return []
    held = _provides(reads, *cover)
    return [
        (_provides(reads, sibling, node) - held, node)
        for sibling, node in candidates
        if sibling not in (pgid, cover[0])
    ]


def _parent_nodes_for(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    gid: str,
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    *,
    needed: set[str],
    root_requests: dict[str, RootRequest],
    mandatory_list: list[BuildConcept],
    complete_partials: bool = True,
    staged_conditions: list[BuildWhereClause] | None = None,
    feeder_cache: "_CleanFeederCache | None" = None,
    arms_delivered: bool = False,
    aggregate_inputs: Sequence[str] = (),
) -> list[ParentBuild]:
    """Look up the already-built StrategyNodes for `gid`'s lineage
    predecessors. Topological order guarantees they exist (or that the
    generator was skipped, in which case we just skip that parent).

    Drop an ancestor predecessor X when some descendant predecessor Y
    already provides everything X would contribute to `needed` (the set
    of concepts this group actually consumes). Pass-through nodes like
    filter re-expose their parent's columns, so root often ends up
    redundant once filter is in the candidate set. Including both creates
    multi-parent ambiguity for non-merge generators: no JOIN gets
    emitted and the SQL renderer references the dropped parent by name,
    yielding a binder error."""
    candidates = _parent_candidates(
        group_graph, group_edges, attrs, built, gid, aggregate_inputs
    )
    consumer = attrs[gid]
    reads = _ParentReads(
        group_graph,
        attrs,
        built,
        environment,
        graph,
        history,
        needed,
        needed - {o.address for _, node in candidates for o in node.output_concepts},
        root_requests,
        consumer,
        _slices_roots(consumer, environment),
        complete_partials,
        staged_conditions,
        feeder_cache,
        arms_delivered,
    )
    return [
        ParentBuild(pgid, _parent_for_consumer(reads, pgid, node))
        for pgid, node in candidates
        if _counts_its_own_rows(reads, pgid, node)
        or not _covered_by_descendant(reads, gid, pgid, node, candidates)
    ]
