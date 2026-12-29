"""The concept graph's relation passes: unsourced relation mates, collapsed
relation origins and rowset handle relations."""

from collections.abc import Iterable

from trilogy.core.domain_edges import EdgeScope
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs
from trilogy.core.models.build.conditions import (
    BuildOperandArgs,
    BuildParenthetical,
    BuildSubselectComparison,
    BuildWhereClause,
)
from trilogy.core.models.build.environment import BuildEnvironment, EnvCache
from trilogy.core.models.build.functional_dependency import origin_relation_stored
from trilogy.core.models.build.rowsets import rowset_of

from .concept_graph_base import (
    _own_concept,
    _relation_members_declared_by,
    _statement_scoped_relation_members,
    _Walk,
    node_id,
    through_renames,
)
from .concept_graph_walk import _add_concept
from .constants import EdgeKind
from .edges import add_edge
from .projection import lineage_crosses_row_shape_barrier, origin_inputs_sourceable


def _children(expr: BuildConceptArgs) -> Iterable[object]:
    if isinstance(expr, BuildOperandArgs):
        return expr.operands
    return (expr.content,) if isinstance(expr, BuildParenthetical) else ()


def _memberships(expr: object) -> Iterable[BuildSubselectComparison]:
    if isinstance(expr, BuildSubselectComparison):
        yield expr
    elif isinstance(expr, BuildConceptArgs):
        for child in _children(expr):
            yield from _memberships(child)


def _unsourced_relation_mates(
    mandatory_list: list[BuildConcept],
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """Rowset-handle key-group mates the statement never references, requested
    so their scope enters the plan. Without this the mate's rowset is
    absent entirely: a coalescing axis silently collapses to the demanded
    side's own domain, and a subset-declared RAW member stays partial and trips
    the final no-complete-source guard.

    - COALESCING (`union`/`full`) member demanded: projecting one member of
      the group yields the unified axis, so its unauthored rowset mates are
      requested.
    - SUBSET side demanded as a RAW (datasource-bound) member: its only
      binding is partial under the declaration and only the anchor rowset
      carries the axis domain (`subset join cust = members.mid`). A demanded
      ROWSET member never requests its anchor: complete at its own opaque
      boundary, the declaration is pure domain metadata and the plan
      collapses to that side alone. A COMPOSITE relation onto one anchor
      rowset is withheld too; the composite raw-LHS shape is a clean error.

    AUTHORED mates are never requested here: a member the author references
    (projects, null-tests) sources per-side values and presence from its own
    scope via the probe machinery, and the walk already carries it.
    """
    if not environment.scoped_join_key_groups:
        return []
    # a rename projects its source: `a.k as k` demands the member `a.k`
    demanded = {c.address for c in through_renames(mandatory_list)} | {
        c.address for clause in conditions for c in clause.concept_arguments
    }
    authored = environment.statement_authored_addresses
    coalescing = environment.domain_graph.coalescing_relation_members()
    subset_map = environment.domain_graph.subset_join_map()

    def _rowset_mate(address: str) -> BuildConcept | None:
        mate = _own_concept(address, environment)
        if (
            mate is None
            or rowset_of(mate) is None
            or address in demanded
            or (authored is not None and address in authored)
        ):
            return None
        return mate

    out: dict[str, BuildConcept] = {}
    anchor_rowset_counts: dict[str, int] = {}
    for anchor in set(subset_map.values()):
        name = environment.rowset_of(anchor)
        if name is not None:
            anchor_rowset_counts[name] = anchor_rowset_counts.get(name, 0) + 1
    for canonical, members in environment.scoped_join_key_groups.items():
        for member in sorted({canonical, *members} & demanded):
            member_concept = _own_concept(member, environment)
            if member_concept is None:
                continue
            if member in coalescing:
                for other in sorted({canonical, *members} - {member}):
                    mate = _rowset_mate(other)
                    if mate is not None:
                        out[mate.address] = mate
            member_anchor = subset_map.get(member)
            if (
                member_anchor is not None
                and rowset_of(member_concept) is None
                and anchor_rowset_counts.get(
                    environment.rowset_of(member_anchor) or "", 0
                )
                == 1
            ):
                mate = _rowset_mate(member_anchor)
                if mate is not None:
                    out[mate.address] = mate
    return [out[addr] for addr in sorted(out)]


_ORIGIN_MEMBERS: EnvCache[frozenset[str]] = EnvCache()


def computed_origin_relation_members(environment: BuildEnvironment) -> frozenset[str]:
    """Members of relations (ANY scope) whose collapse left a ROW-SHAPE
    computed origin in `alias_origin_lookup` (`merge recursive_parent into
    root_parent.id`, the origin a RECURSIVE).

    Such a relation is an equality between two DIFFERENT lineages, exactly like
    a statement-scoped computed join key: the collapsed side's computation IS
    the join, the completion merge null-extends, and the axis must surface as
    graph structure. Spelling-identity merges (both sides bare keys) stay
    excluded; they pair INNER and never redefine row identity. So does a
    scalar-derived origin (`merge ka into kb` with `ka <- a.l_key + 1`): each
    side renders its own variant inline on its scan through the derived
    merge-key rail (`_datasource_renders_derived`), and routing it through the
    relation axis instead loses the preserving FULL's null-extended rows. So
    does an origin whose relation a datasource already stores (see
    `origin_relation_stored`): the computation is then a redundant second
    lineage for a column a scan reads, not the join."""
    cached = _ORIGIN_MEMBERS.lookup(environment)
    if cached is not None:
        return cached
    return _ORIGIN_MEMBERS.store(environment, _origin_relation_members(environment))


def _origin_relation_members(environment: BuildEnvironment) -> frozenset[str]:
    if not environment.scoped_join_key_groups:
        return frozenset()
    bound = {
        c.address for ds in environment.datasources.values() for c in ds.output_concepts
    }
    out: set[str] = set()
    for relation in environment.scoped_join_relations():
        for member in relation:
            resolved = environment.concepts.get(member)
            origin = environment.alias_origin_lookup.get(member)
            if (
                resolved is not None
                and resolved.address != member
                and origin is not None
                and origin.lineage is not None
                and lineage_crosses_row_shape_barrier(origin)
                and not origin_relation_stored(origin, resolved, environment)
                and origin_inputs_sourceable(origin, bound)
            ):
                out |= relation
                break
    return frozenset(out)


def _lineage_leaves(concepts: list[BuildConcept]) -> list[BuildConcept]:
    """The rowset handles and ROOT concepts ``concepts`` read, walking lineage."""
    leaves: list[BuildConcept] = []
    seen: set[str] = set()
    stack = list(concepts)
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        if concept.lineage is None or rowset_of(concept) is not None:
            leaves.append(concept)
            continue
        stack.extend(concept.lineage.concept_arguments)
    return leaves


def _add_rowset_handle_relations(
    mandatory_list: list[BuildConcept], conditions: list[BuildWhereClause], walk: _Walk
) -> None:
    """A statement join on a demanded rowset's handle (`union join ticket =
    rs.t`) is a RELATION edge from the other side's member to the handle leaf,
    as a collapsed key would be for two scans. The rowset stays an island: the
    handle is a leaf, never walked. Only when the statement reads beside the
    rowset: a select of the rowset alone reads its rows alone. A rowset the
    WHERE alone reads is a condition source, paired through its feeder."""
    environment = walk.environment
    graph = walk.graph
    attrs = walk.attrs
    leaves = _lineage_leaves(
        [
            *mandatory_list,
            *(c for clause in conditions for c in clause.concept_arguments),
        ]
    )
    rowsets = {rowset_of(c) for c in _lineage_leaves(mandatory_list)} - {None}
    if not rowsets or all(rowset_of(c) is not None for c in leaves):
        return
    statement = _statement_scoped_relation_members(environment)
    for canonical, members in sorted(environment.scoped_join_key_groups.items()):
        relation = {canonical, *members}
        if not relation & statement:
            continue
        concepts = [
            c for addr in sorted(relation) if (c := environment.concepts.get(addr))
        ]
        handles = [c for c in concepts if rowset_of(c) in rowsets]
        mates = [c for c in concepts if c.derivation == Derivation.ROOT]
        for handle in handles:
            handle_nid = node_id("", handle.address)
            for concept in (handle, *mates):
                nid = node_id("", concept.address)
                added = nid not in graph
                _add_concept(concept, walk)
                if added and nid in attrs:
                    attrs[nid].relation_only = True
            for mate in mates:
                mate_nid = node_id("", mate.address)
                if (
                    handle_nid in graph
                    and mate_nid in graph
                    and not graph.has_edge(mate_nid, handle_nid)
                ):
                    add_edge(graph, walk.edges, mate_nid, handle_nid, EdgeKind.RELATION)


def _walk_collapsed_relation_origins(
    mandatory_list: list[BuildConcept],
    conditions: list[BuildWhereClause],
    walk: _Walk,
) -> None:
    """A statement-scoped join key authored as a computed expression (`union
    join rank orders.oid order by orders.amt desc = customers.rnk`) is
    canonicalized onto the relation's other side by the build-scope merge
    collapse, leaving the member address a bare redirect whose computed
    lineage survives only in `alias_origin_lookup`. The axis is an EQUALITY
    between two different lineages, not two spellings of one lineage, so the
    collapsed side's computation is still load-bearing: without it the
    relation has no computable member on its side and the plan degrades to an
    axis-less cross join. Re-inject every collapsed member's origin as a
    first-class node; the relation itself (scoped_join_key_groups) supplies
    the equivalence downstream. Rowset members are untouched; they are carved
    out of the collapse and their computation lives behind the rowset boundary
    already.

    GLOBAL merge members with a computed origin ride the same rail: `merge
    recursive_parent into root_parent.id` is likewise an equality between two
    different lineages (the collapsed side's RECURSIVE computation IS the
    join), so its origin must be re-injected too or the plan degrades to the
    same cross join. Gated on the relation being DEMANDED (a member is an
    output or condition arg): a query that merely filters on a side's property
    (`where parent.label = 'A' select count(id)`) is served by the
    condition-feeder fallback joining below the consumer, and restructuring
    its graph into relation-partitioned sides breaks that path (over-count).
    A global `merge union` is gated the same way: it lives in every statement,
    not just the ones that read it. Statement relations stay unconditional:
    declared in the query, always in play."""
    environment, graph, edges = walk.environment, walk.graph, walk.edges
    demanded_addresses = {c.address for c in mandatory_list} | {
        c.address for clause in conditions for c in clause.concept_arguments
    }
    relation_members = set(
        _relation_members_declared_by(
            environment, lambda e: e.scope is EdgeScope.STATEMENT
        )
    )
    gated_members = computed_origin_relation_members(
        environment
    ) | _relation_members_declared_by(
        environment, lambda e: e.null_extends and e.scope is EdgeScope.GLOBAL
    )
    for relation in environment.scoped_join_relations():
        if relation & gated_members and relation & demanded_addresses:
            relation_members |= relation
    for member in sorted(relation_members):
        if member in walk.datasource_addresses:
            continue
        canonical = environment.concepts.get(member)
        if canonical is None or canonical.address == member:
            continue
        origin = environment.alias_origin_lookup.get(member)
        if origin is None or origin.lineage is None:
            continue
        _add_concept(origin, walk)
        _add_concept(canonical, walk)
        origin_nid = walk.node_of(origin)
        canonical_nid = walk.node_of(canonical)
        if (
            origin_nid in graph
            and canonical_nid in graph
            and origin_nid != canonical_nid
            and not graph.has_edge(origin_nid, canonical_nid)
        ):
            add_edge(graph, edges, origin_nid, canonical_nid, EdgeKind.RELATION)
