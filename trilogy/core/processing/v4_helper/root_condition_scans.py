"""The roots a condition's calculation reads: its d1 subgraph and the
existence-only roots it prunes."""

from collections.abc import Iterable, Sequence

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Purpose
from trilogy.core.models.build.datasource import BuildDatasource

from .constants import (
    GROUPING_DERIVATIONS,
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import EdgeMap, edge_kind, feeds_existence
from .group_rule_base import overlap_components
from .models import ConceptAttrs, GroupBucket
from .root_partition_base import _RootDemand


def _needs_pristine_scan(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    n: str,
) -> bool:
    """The calc reads a row POPULATION, so its scan must not see the
    SELECT-side WHERE atoms."""
    derivation = concept_attrs[n].derivation
    if derivation in ROW_SHAPE_BARRIER_DERIVATIONS and derivation != Derivation.UNNEST:
        return True
    # An existence source (a semijoin RHS, `x in <set>`) is a separate
    # discovery: its defining lineage must source from a private root, not
    # the SELECT's common root. Otherwise the fact columns that exist only
    # to define the set sit in the shared root and drag the SELECT's
    # dimension projection onto the fact instead of its own dim tables.
    return feeds_existence(concept_graph, concept_edges, n)


def _constrains_scanned_output(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    n: str,
) -> bool:
    """The calc filters a d0 output the SELECT scans directly: the
    cycle-avoidance reason for a split (see `_d1_calc_subgraph`)."""
    return any(
        edge_kind(concept_edges, n, succ) == EdgeKind.CONSTRAINT
        and concept_attrs[succ].derivation not in GROUPING_DERIVATIONS
        for succ in concept_graph.successors(n)
    )


def _lineage_roots(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    seeds: list[str],
) -> set[str]:
    """Blank-phase ROOT ancestors of `seeds`, walking lineage edges."""
    roots: set[str] = set()
    visited: set[str] = set()
    stack = list(seeds)
    while stack:
        cur = stack.pop()
        for pred, _ in concept_graph.in_edges(cur):
            if edge_kind(concept_edges, pred, cur) != EdgeKind.LINEAGE:
                continue
            if pred in visited:
                continue
            visited.add(pred)
            pa = concept_attrs[pred]
            if pa.derivation == Derivation.ROOT and pa.depth_label != DepthLabel.D1:
                roots.add(pred)
            else:
                stack.append(pred)
    return roots


def _d1_calc_subgraph(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    datasources: Sequence[BuildDatasource],
) -> tuple[dict[int | None, list[set[str]]], set[str]]:
    """Identify (d1_calc_roots by `then where` stage, d1_subgraph_nodes).

    Every condition-phase node (label suffix ``@condition``) is d1. A
    blank-phase root feeds a private root_d1 scan when it feeds a d1 node that
    is either a row-shape barrier or semijoin-set definition (``where x >
    avg(price)``: it must see rows free of sibling WHERE atoms), or a
    condition on a non-grouping d0 output co-sourced in the same root bucket
    (folding it in would 2-cycle). A scalar BASIC condition needs neither.

    The second reason yields when the private scan could not join back to the
    rows it filters (`_split_strands_condition_scan`). Roots are keyed by
    stage qualifier (None for the plain condition phase): a later stage's scan
    carries the earlier stages' bounds, so it is never shared across stages."""
    d1_subgraph: set[str] = {
        n for n in concept_graph.nodes if concept_attrs[n].depth_label == DepthLabel.D1
    }
    if not d1_subgraph:
        return {}, set()

    # Walk lineage upward from each d1 node that needs an independent scan; the
    # blank-phase ROOT ancestors are the roots whose condition scan must stay
    # separate from the SELECT-side scan. One walk per stage qualifier: a root
    # feeding two stages' computations belongs to both feeders (the scan is
    # duplicated per population, which is the point of the split).
    pristine = [
        n
        for n in d1_subgraph
        if _needs_pristine_scan(concept_graph, concept_edges, concept_attrs, n)
    ]
    cycle_only = [
        n
        for n in d1_subgraph
        if n not in pristine
        and _constrains_scanned_output(concept_graph, concept_edges, concept_attrs, n)
    ]
    stage_of = {n: concept_attrs[n].condition_stage for n in d1_subgraph}
    roots_by_stage: dict[int | None, list[set[str]]] = {}
    for stage in {stage_of[n] for n in (*pristine, *cycle_only)}:
        # Each semijoin set is its own discovery; other pristine calcs share
        # one scan, which is what relates (or fails to relate) their facts.
        set_roots: list[set[str]] = []
        rest: list[set[str]] = []
        for n in pristine:
            if stage_of[n] != stage:
                continue
            roots = _lineage_roots(concept_graph, concept_edges, concept_attrs, [n])
            if feeds_existence(concept_graph, concept_edges, n):
                set_roots.append(roots)
            else:
                rest.append(roots)
        hard_sets = [
            *set_roots,
            set().union(*(r for r in rest if not any(r <= s for s in set_roots))),
        ]
        hard: set[str] = set().union(*hard_sets)
        soft = (
            _lineage_roots(
                concept_graph,
                concept_edges,
                concept_attrs,
                [n for n in cycle_only if stage_of[n] == stage],
            )
            - hard
        )
        if soft and _split_strands_condition_scan(
            concept_graph,
            concept_edges,
            concept_attrs,
            soft,
            d1_subgraph,
            datasources,
        ):
            soft = set()
        roots_by_stage[stage] = _disjoint_scans(hard_sets, soft)
    return roots_by_stage, d1_subgraph


def _disjoint_scans(hard_sets: list[set[str]], soft: set[str]) -> list[set[str]]:
    """One scan per group of pristine root sets sharing a root: sets defined
    on two facts must not be bridged into one scan, which joins rows neither
    population owns. A cycle-avoidance root
    rides the scans it shares a root with, or every scan when it shares none
    (alone it has no key back to the rows it filters)."""
    sets = [s for s in hard_sets if s]
    if soft:
        sets.append(soft)
        if all(soft.isdisjoint(s) for s in sets[:-1]):
            sets = [set().union(*sets)]
    scans = [
        set().union(*(sets[i] for i in component))
        for component in overlap_components(sets)
    ]
    return sorted(scans, key=lambda scan: sorted(scan))


def _root_join_axis(attrs: ConceptAttrs) -> set[str]:
    """Addresses a standalone scan of this root could join a sibling scan on:
    its own key identity, the keys/grain it hangs off, and any merged pseudonym
    it answers for."""
    axis = set(attrs.grain_components) | set(attrs.keys) | set(attrs.pseudonyms)
    if attrs.purpose == Purpose.KEY:
        axis.add(attrs.address)
    return axis


def _axis_and_addresses(roots: Iterable[ConceptAttrs]) -> tuple[set[str], set[str]]:
    """The join axis of a set of roots, and every address they answer for."""
    axis: set[str] = set()
    addresses: set[str] = set()
    for attrs in roots:
        axis |= _root_join_axis(attrs)
        addresses |= {attrs.address, *attrs.pseudonyms}
    return axis, addresses


def _condition_exclusive_root(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    d1_subgraph: set[str],
    root: str,
) -> bool:
    """Whether every concept this root computes lives in the condition phase.

    Such a root is on the SELECT's row stream only by co-sourcing: nothing the
    SELECT projects reads it. A root that also feeds a blank-phase concept is
    the same physical scan the SELECT already has, so its keys ARE available on
    both sides of the merge. Lineage edges only: the condition node's
    CONSTRAINT edge points back at the blank-phase concept it filters, which is
    the relationship being asked about, not evidence against it."""
    stack = [root]
    seen = {root}
    reached = False
    while stack:
        current = stack.pop()
        for succ in concept_graph.successors(current):
            if edge_kind(concept_edges, current, succ) != EdgeKind.LINEAGE:
                continue
            if succ in seen:
                continue
            seen.add(succ)
            reached = True
            if succ not in d1_subgraph:
                return False
            stack.append(succ)
    return reached


def _bound_column_components(
    datasources: Sequence[BuildDatasource],
) -> list[set[str]]:
    """Address components of the PHYSICAL join graph: two datasources land in
    one component when some address (or pseudonym) is a bound column of both.

    Only bound columns count. A concept a datasource could produce by deriving
    it (`unnest(native_ecoregions)`) is exactly what does NOT link two scans on
    its own: realizing that link is bridge planning, and bridge planning only
    happens inside one ROOT request."""
    ds_addresses = [
        {a for c in datasource.output_concepts for a in (c.address, *c.pseudonyms)}
        for datasource in datasources
    ]
    return [
        set().union(*(ds_addresses[i] for i in component))
        for component in overlap_components(ds_addresses)
    ]


def _split_strands_condition_scan(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    split_roots: set[str],
    d1_subgraph: set[str],
    datasources: Sequence[BuildDatasource],
) -> bool:
    """Whether scanning `split_roots` privately would leave that scan no join
    key back to the rows it filters, so co-sourcing in one ROOT request (where
    the bridge planner finds the connector) is the only keyed plan.

    The SELECT side is every blank-phase root the SELECT reads; a
    condition-exclusive root is not one. Both sides must have a join axis (a
    grainless condition root cross-joins by construction and keeps its
    split), the axes must be disjoint, and no chain of bound datasource
    columns may relate the two sides: two star-schema dimensions share no key
    either, but still meet over the fact table."""
    condition_axis, condition_addresses = _axis_and_addresses(
        concept_attrs[node] for node in split_roots
    )
    select_axis, select_addresses = _axis_and_addresses(
        attrs
        for node in concept_graph.nodes
        if (attrs := concept_attrs[node]).derivation == Derivation.ROOT
        and attrs.depth_label != DepthLabel.D1
        and not _condition_exclusive_root(
            concept_graph, concept_edges, d1_subgraph, node
        )
    )
    if not condition_axis or not select_axis:
        return False
    if not condition_axis.isdisjoint(select_axis):
        return False
    return not any(
        component & condition_addresses and component & select_addresses
        for component in _bound_column_components(datasources)
    )


def _prune_existence_exclusive_roots(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    buckets: dict[str, GroupBucket],
    d1_calc_roots: set[str],
    d1_subgraph: set[str],
    protected_addresses: frozenset[str],
) -> None:
    """Drop from the shared ROOT bucket the roots that exist ONLY to define a
    semijoin-RHS set, once they have been duplicated into the private root_d1
    bucket.

    A semijoin set (``buyers <- pcid ? channel='STORE' and date.year=2002``)
    is sourced as a separate discovery. Its defining fact columns feed nothing
    but that set; left in the common root they force it to source from the
    fact, dragging the dimension projection onto the fact too. Removing them
    lets the shared root source the dimension standalone, while the semijoin's
    join key (which also feeds the outer aggregate) stays, sourced from both
    sides and joined by the ``IN``.

    A root is existence-exclusive when every concept it feeds is a condition
    node and the condition subgraph it feeds reaches an existence source
    (transitively: a root feeding the set's filter through an intermediate
    BASIC is just as set-exclusive as one feeding it directly). A root that is
    itself a mandatory output or an outer-WHERE row argument is NEVER
    existence-exclusive: the SELECT (or a main-side condition atom) needs it
    from the shared root regardless of what else it feeds."""
    if not d1_calc_roots:
        return
    exclusive_addrs: set[str] = set()
    for root in d1_calc_roots:
        if concept_attrs[root].address in protected_addresses:
            continue
        successors = list(concept_graph.successors(root))
        if not successors or not all(s in d1_subgraph for s in successors):
            continue
        if _feeds_only_sets(concept_graph, concept_edges, d1_subgraph, successors):
            exclusive_addrs.add(concept_attrs[root].address)
    if not exclusive_addrs:
        return
    for bucket in buckets.values():
        if (
            bucket.derivation != Derivation.ROOT
            or bucket.depth_label != DepthLabel.ROOT
        ):
            continue
        bucket.drop_members(
            {
                i
                for i, address in enumerate(bucket.primary_members)
                if address in exclusive_addrs
            }
        )


def _feeds_only_sets(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    d1_subgraph: set[str],
    seeds: list[str],
) -> bool:
    """Every condition node downstream of the seeds ends in a semijoin set:
    none escapes the condition subgraph but through the set (`city` keying
    both a set's `count(tree_id) by city > 1` and the outer gate's `count by
    city > 2` must stay on the shared root, the gate's join key)."""
    stack = list(seeds)
    seen: set[str] = set()
    reached = False
    while stack:
        cur = stack.pop()
        if cur in seen:
            continue
        seen.add(cur)
        for succ in concept_graph.successors(cur):
            if edge_kind(concept_edges, cur, succ) == EdgeKind.EXISTENCE:
                reached = True
            elif succ not in d1_subgraph:
                return False
            else:
                stack.append(succ)
    return reached


def _condition_calc_roots(
    d: _RootDemand, datasources: Sequence[BuildDatasource]
) -> tuple[dict[int | None, list[set[str]]], set[str], set[str]]:
    """The d1 calc subgraph's roots by stage, its nodes, and every root it
    reads; existence-only roots come off the row stream."""
    roots_by_stage, condition_nodes = _d1_calc_subgraph(
        d.concept_graph, d.concept_edges, d.concept_attrs, datasources
    )
    condition_roots: set[str] = set().union(
        *(roots for sets in roots_by_stage.values() for roots in sets)
    )
    _prune_existence_exclusive_roots(
        d.concept_graph,
        d.concept_edges,
        d.concept_attrs,
        d.buckets,
        condition_roots,
        condition_nodes,
        protected_addresses=d.output_addresses | d.condition_arg_addresses,
    )
    return roots_by_stage, condition_nodes, condition_roots
