"""Stage 1: walk every mandatory concept (and condition input) back to its
roots and produce a DAG of concept-level lineage + d1->d0 constraint edges.

For each concept added, an upstream-fetcher (dispatched on
`concept.derivation`) decides what additional concepts the input CTE for
this node must contain. The default fetcher returns
`lineage.concept_arguments`, the parents the expression directly consumes.
Specialized fetchers (AGGREGATE, FILTER, WINDOW, SUBSELECT) add
row-identity concepts that aren't visible from the lineage walk alone:
property keys, grain components, partition keys. Everything the fetcher
returns gets an `EdgeKind.LINEAGE` edge: an aggregate's grain keys aren't
optional metadata, they're what keeps row identity intact through the SUM.

The walk adds each concept in `concept_graph_walk`, its grains come from
`concept_graph_grains`, condition sources are backfilled by
`concept_graph_backfill` and a hub's alternatives resolved by
`concept_graph_alternatives`; `concept_graph_base` holds the walk state
and the node names every step shares."""

from collections import defaultdict
from collections.abc import Iterable, Sequence

from trilogy.core import graph as nx
from trilogy.core.domain_graph import EdgeScope
from trilogy.core.enums import (
    AggregateGroupingMode,
    Derivation,
    Purpose,
)
from trilogy.core.models.build import (
    BuildConcept,
    BuildConceptArgs,
    BuildDatasource,
    BuildOperandArgs,
    BuildParenthetical,
    BuildSubselectComparison,
    BuildWhereClause,
    rowset_of,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    filter_finer_row_args,
)
from trilogy.core.processing.condition_utility import (
    decompose_condition,
    padding_disjuncts,
)
from trilogy.core.processing.functional_dependency import (
    origin_relation_stored,
    strict_fd_determines,
)
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
    member_binding_datasources,
    probe_member_address,
)

from .concept_graph_alternatives import (
    _lineage_ancestors,
    resolve_alternatives,
)
from .concept_graph_backfill import (
    _AtomUses,
    _backfill_condition_edges,
    _constraint_crosses_rowset,
)
from .concept_graph_base import (
    _effective_label,
    _own_concept,
    _relation_members_declared_by,
    _resolved,
    _statement_scoped_relation_members,
    _Walk,
    node_id,
    through_renames,
)
from .concept_graph_walk import _add_concept
from .constants import (
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    add_edge,
    edge_kind,
    lineage_subgraph,
)
from .labels import (
    condition_label,
    condition_stage_of_label,
    is_condition_label,
    stage_condition_label,
)
from .models import ConceptAttrs
from .projection import (
    decided_at_output_grain,
    lineage_crosses_row_shape_barrier,
    lineage_existence_parts,
    literal_producible,
    origin_inputs_sourceable,
)
from .staged_where import cross_row_stage_args


def pinned_probe_addresses(
    environment: BuildEnvironment, datasources: Sequence[BuildDatasource]
) -> frozenset[str]:
    """Presence probes over datasource-bound (ROOT) key-group members.

    Such a probe pins side identity: it must be computed on a scan that
    physically carries the member's authored column, never derived generically
    (the complement side binds the same canonical and is non-NULL exactly where
    the probe must read NULL). Classifying them as root-like sends them into
    the ROOT scan bucket, so `plan_source` sees them in the datasource request
    and the bridge's `_datasource_renders_probe` gate pins each to its member's
    own scan. Rowset-member probes
    (no binding datasource) keep the BASIC path: their value is computed inside
    the member's rowset body."""
    out: set[str] = set()
    if not environment.scoped_join_key_groups:
        return frozenset()
    for concept in environment.concepts.values():
        if not is_presence_probe(concept.address):
            continue
        member = probe_member_address(concept.address, environment)
        if member is not None and member_binding_datasources(member, datasources):
            out.add(concept.address)
    return frozenset(out)


def scan_filter_derivations(
    conditions: list[BuildWhereClause],
    scan_filtered_roots: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Row-wise derived WHERE args (`country` off `city`) splitting a
    scan-filtered root's groups. The WHERE applies on that root's own scan
    (`ConceptAttrs.scan_filtered`), so the scan computes them from its
    columns, as a WHERE over those columns directly would read them."""
    return frozenset(
        arg.address
        for address in scan_filtered_roots
        if (root := environment.concepts.get(address)) is not None
        for clause in conditions
        for arg in filter_finer_row_args(clause, root.grain, environment.concepts)
        if arg.derivation == Derivation.BASIC
        and not any(s.derivation in ROW_SHAPE_BARRIER_DERIVATIONS for s in arg.sources)
    )


def _arm_scopes_sourcing(
    concept: BuildConcept,
    environment: BuildEnvironment,
    attrs: dict[str, ConceptAttrs],
) -> list[str]:
    """Arm scopes under which every raw input of a WHERE argument is already
    sourced by the SELECT walk, when no blank-scope node sources one.

    A column that exists only inside a union arm (`amt` under `union(amt,
    pad)`) filters that arm's rows: the atom must land on the arm's own scan,
    so its condition-phase walk happens under the arm's scope. An input a
    blank-scope node also sources keeps the ordinary blank walk; an input no
    scope sources at all falls back to its key's arm (a property beside the
    arm's key). Empty means: walk under the blank scope as usual."""
    scopes_of: dict[str, set[str]] = defaultdict(set)
    for node_attrs in attrs.values():
        scopes_of[node_attrs.address].add(node_attrs.scope)
    shared: set[str] | None = None
    stack = [concept]
    seen: set[str] = set()
    while stack:
        current = stack.pop()
        if current.address in seen:
            continue
        seen.add(current.address)
        resolved = _resolved(current, environment)
        if resolved.lineage is not None and resolved.derivation not in (
            Derivation.ROOT,
            Derivation.UNION,
            Derivation.ROWSET,
            Derivation.CONSTANT,
        ):
            stack.extend(resolved.lineage.concept_arguments)
            continue
        if resolved.derivation == Derivation.CONSTANT:
            continue
        scopes = set(scopes_of.get(resolved.address, set()))
        # A union or rowset lives at the enclosing scope (its keys are per
        # arm / per body), so only a ROOT falls back to its key's arm.
        if not scopes and resolved.derivation == Derivation.ROOT:
            for key in sorted(resolved.keys or ()):
                scopes |= scopes_of.get(key, set())
        if not scopes or "" in scopes:
            return []
        shared = scopes if shared is None else shared & scopes
    return sorted(shared or ())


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


def _existence_row_pairs(
    atom: object, atom_row_addrs: list[str]
) -> list[tuple[str, str]]:
    """Each set paired with the row arguments its own membership tests. A set
    in an OR is not read by the atom's other row arguments: pairing it with a
    WHERE aggregate a sibling set is computed from orders that aggregate after
    this set, and two such pairings over one aggregate group are a cycle."""
    pairs: list[tuple[str, str]] = []
    paired: set[str] = set()
    for membership in _memberships(atom):
        own = [c.address for c in membership.row_arguments]
        for group in membership.existence_arguments:
            for ec in group:
                if own:
                    paired.add(ec.address)
                pairs += [(ec.address, row) for row in own]
    groups = atom.existence_arguments if isinstance(atom, BuildConceptArgs) else ()
    for group in groups:
        for ec in group:
            if ec.address not in paired:
                pairs += [(ec.address, row) for row in atom_row_addrs]
    return pairs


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


def _staged_condition_labels(
    conditions: list[BuildWhereClause],
    staged_conditions: list[BuildWhereClause] | None,
) -> dict[str, str]:
    """Map cross-row condition-arg addresses to stage-qualified condition
    labels, when this search's conditions span 2+ cross-row-hosting stages.

    The first cross-row-hosting stage present keeps the plain condition label
    (its graph is identical to the unstaged one) and each later
    cross-row-hosting stage plans under its own label. Presence is judged
    against THIS search's conditions, not the statement's stage list: a
    sub-search re-sourcing one stage's gate carries only the earlier stages'
    atoms, and its single population needs no split.

    The map is keyed by ADDRESS, so it relies on one computation never gating
    two stages; `_validate_staged_where` (parsing/v2/select_finalize.py) owns
    that invariant. Without it the later stage's label would silently answer
    for the earlier stage's gate too."""
    if not staged_conditions or len(staged_conditions) < 2:
        return {}
    present = {arg.address for clause in conditions for arg in clause.row_arguments}
    stage_args: list[tuple[int, list[BuildConcept]]] = []
    for index, clause in enumerate(staged_conditions):
        args = [a for a in cross_row_stage_args(clause) if a.address in present]
        if args:
            stage_args.append((index, args))
    if len(stage_args) < 2:
        return {}
    labels: dict[str, str] = {}
    for index, args in stage_args[1:]:
        for arg in args:
            labels[arg.address] = stage_condition_label("", index)
    return labels


_ROW_SCALAR_DERIVATIONS = (Derivation.ROOT, Derivation.BASIC, Derivation.CONSTANT)


def _is_row_scalar(
    graph: nx.DiGraph, edges: EdgeMap, attrs: dict[str, ConceptAttrs], nid: str
) -> bool:
    return all(
        attrs[n].derivation in _ROW_SCALAR_DERIVATIONS
        for n in {nid, *_lineage_ancestors(graph, edges, nid)}
    )


def _whole_grain_determines(
    environment: BuildEnvironment, grain: frozenset[str], address: str
) -> bool:
    """`grain` determines `address` and no proper subset of it does: the value
    belongs to the grain's own row (a fact property, a dimension behind a
    foreign key the fact binds), not to one of its keys' dimension tables.

    `covers`, not `determines`: hosting reads the value off the grain's rows,
    so those rows must hold its whole domain as well as fix it uniquely."""
    graph = environment.domain_graph
    return graph.covers(grain, address) and not any(
        graph.determines(grain - {key}, address) for key in grain
    )


def _host_outputs_on_row_preserving_aggregates(
    mandatory_list: list[BuildConcept], walk: _Walk
) -> None:
    """Widen the grouping grain of an aggregate that reduces nothing with the
    select outputs only its whole grain determines.

    An aggregate's `by` is FD-minimal (`Factory._fd_minimal_lineage`), so
    `state` beside `sum(net_paid)` at the fact grain `(item, ticket)` is an
    output, not a grouping key. When the grain also determines the aggregate's
    input grain, its input rows are already one per group: carrying the column
    through the GROUP BY is free, while sourcing it apart re-reads the one
    table keyed by that grain, which is the fact being aggregated. An aggregate
    that truly reduces keeps the split, and joins the dimension after its rows
    collapse; so does a column one grain key alone determines (`brand` by
    `item`), which joins from that key's own table.

    A covered KEY hosts like any value (`order_id` beside `sum(qty)` at
    `item_id`). It makes the grouping grain two-keyed, which is only safe
    because a two-`~` span keeps its extension families apart on its own."""
    environment = walk.environment
    graph = walk.graph
    edges = walk.edges
    attrs = walk.attrs
    hosts = [
        nid
        for nid, node in attrs.items()
        if node.label == ""
        and node.derivation == Derivation.AGGREGATE
        and node.grouping_mode == AggregateGroupingMode.STANDARD
        and node.grain_components
        and node.aggregate_input_grain
        and all(
            environment.domain_graph.determines(node.grain_components, addr)
            for addr in node.aggregate_input_grain - node.grain_components
        )
    ]
    if not hosts:
        return
    candidates = [
        (nid, concept)
        for concept in mandatory_list
        if (nid := walk.node_of(concept)) in attrs
        and _is_row_scalar(graph, edges, attrs, nid)
    ]
    for host in hosts:
        grain = attrs[host].grain_components
        # a value a source stores at its own grain (`max(h) by form` off a
        # summary) scans as a ROOT, but joins only to rows that hold its keys:
        # a host over rows, or over another stored value at that same grain
        over_rows = not any(
            attrs[n].address in walk.materialized_roots
            for n in _lineage_ancestors(graph, edges, host)
        )
        riders = [
            nid
            for nid, concept in candidates
            if attrs[nid].address not in grain
            and (
                over_rows
                or concept.derivation != Derivation.AGGREGATE
                or concept.grain.components == grain
            )
            and _whole_grain_determines(environment, grain, attrs[nid].address)
        ]
        attrs[host].grain_components = grain | {attrs[nid].address for nid in riders}
        for nid in riders:
            if not graph.has_edge(nid, host):
                add_edge(graph, edges, nid, host, EdgeKind.LINEAGE)


def _stamp_determining_key_roots(
    attrs: dict[str, ConceptAttrs], environment: BuildEnvironment
) -> None:
    """Record, on each ROOT the query reads without naming its keys, the KEY
    roots of the same scope that jointly determine it.

    Root bucketing co-sources a property with its declared key, which is one FD
    step. `state` beside `(item, ticket)` hangs off the fact through
    `customer -> address`, none of which the query names, so without the chain
    it reads as unrelated to the fact and is scanned alone, keyless."""
    roots_by_label: dict[str, list[ConceptAttrs]] = defaultdict(list)
    for node_attrs in attrs.values():
        if node_attrs.derivation == Derivation.ROOT:
            roots_by_label[node_attrs.label].append(node_attrs)
    for roots in roots_by_label.values():
        present = {root.address for root in roots}
        keys = sorted(root.address for root in roots if root.purpose == Purpose.KEY)
        for root in roots:
            if root.keys & present:
                continue
            kept = [key for key in keys if key != root.address]
            if not kept or not strict_fd_determines(
                environment, set(kept), root.address
            ):
                continue
            for key in list(kept):
                rest = [k for k in kept if k != key]
                if rest and strict_fd_determines(environment, set(rest), root.address):
                    kept = rest
            root.determining_key_roots = frozenset(kept)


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


def _constrain_aggregates_by_root_conditions(
    walk: _Walk, row_arg_addresses: set[str]
) -> None:
    """A WHERE on a ROOT column filters the rows an outer aggregate reads unless
    the aggregate's grain decides it. An aggregate over roots shares its input
    scan with the WHERE's roots (root partitioning co-sources them); one that
    reads no root (a rowset paired on a declared join) has nothing else making
    the WHERE's scan a row parent, and the WHERE could only filter its output.
    One over literals alone (`sum(1)`) reads no rows for the WHERE to filter."""
    environment = walk.environment
    graph = walk.graph
    edges = walk.edges
    attrs = walk.attrs
    lineage = lineage_subgraph(graph, edges)
    for address in sorted(row_arg_addresses):
        concept = environment.concepts.get(address)
        if concept is None or concept.derivation != Derivation.ROOT:
            continue
        src = node_id(_effective_label(concept, "", walk.root_like), address)
        if src not in graph:
            continue
        for dst, node in attrs.items():
            if (
                node.label != ""
                or node.derivation != Derivation.AGGREGATE
                or node.depth_label != DepthLabel.D0
                or dst == src
                or graph.has_edge(src, dst)
                or src in nx.ancestors(graph, dst)
                or any(
                    attrs[a].derivation == Derivation.ROOT
                    for a in nx.ancestors(lineage, dst)
                )
            ):
                continue
            aggregate = environment.concepts.get(node.address)
            if (
                aggregate is None
                or literal_producible(aggregate)
                or decided_at_output_grain(address, [aggregate], environment)
            ):
                continue
            add_edge(graph, edges, src, dst, EdgeKind.LINEAGE)
    _constrain_aggregates_by_merged_expansions(graph, edges, attrs, row_arg_addresses)


def _constrain_aggregates_by_merged_expansions(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    row_arg_addresses: set[str],
) -> None:
    """A WHERE on a key an `unnest` is merged into reads the element on the
    rows the unnest expands: the merge is the only relation between that key
    and those rows. An aggregate over them reads the expansion as a row
    parent, so the WHERE filters its input rows rather than its output.

    An aggregate that already reads the key per row (grouped by it) has its
    rows related to the key through that same unnest: a second expansion
    beside it would be joined back onto those rows only to read the key
    again."""
    for src, node in list(attrs.items()):
        if src not in graph or node.derivation != Derivation.UNNEST or node.label != "":
            continue
        merged = [
            dst
            for dst in graph.successors(src)
            if edge_kind(edges, src, dst) == EdgeKind.RELATION
            and attrs[dst].address in row_arg_addresses
        ]
        if not merged:
            continue
        for dst, consumer in attrs.items():
            if (
                dst in graph
                and consumer.label == ""
                and consumer.derivation == Derivation.AGGREGATE
                and consumer.depth_label == DepthLabel.D0
                and not graph.has_edge(src, dst)
                and not any(graph.has_edge(key, dst) for key in merged)
            ):
                add_edge(graph, edges, src, dst, EdgeKind.LINEAGE)


def build_concept_graph(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str] = frozenset(),
    staged_conditions: list[BuildWhereClause] | None = None,
    *,
    datasources: Sequence[BuildDatasource],
    scan_filtered_roots: frozenset[str] = frozenset(),
    coarse_rolled_roots: frozenset[str] = frozenset(),
) -> tuple[nx.DiGraph, dict[str, ConceptAttrs], EdgeMap]:
    """Build the concept-level DAG. Constraint edges (d1->d0) record the
    invariant that filter inputs must be available above any row-shape barrier
    that consumes their filtered output.

    ``datasources`` are the scope's bindings this graph is built over: the
    reference graph's for a plan, the bindings as authored for the pin-heal
    that decides them.

    A ROWSET concept is walked as a leaf (no lineage edges) by `_add_concept`:
    its inner select is a self-contained sub-query planned recursively by
    `gen_rowset`, so the inner lineage never enters this graph and the outer
    query's BASIC groups stay independent of any rowset's internal BASICs
    (which `partition_basics_by_signature` would otherwise bucket together,
    forming a group-level cycle through the rowset)."""
    walk = _graph_walk(
        mandatory_list,
        environment,
        conditions,
        materialized_roots,
        datasources,
        scan_filtered_roots,
    )
    graph, edges, attrs = walk.graph, walk.edges, walk.attrs
    # Outer SELECT: blank-phase label "".
    for concept in mandatory_list:
        _add_concept(concept, walk)
    _host_outputs_on_row_preserving_aggregates(mandatory_list, walk)
    staged_labels = _staged_condition_labels(conditions, staged_conditions)
    _walk_conditions(conditions, staged_labels, walk)
    # Unreferenced rowset-handle key-group mates of demanded members (see
    # `_unsourced_relation_mates`): without a node here the mate's rowset never
    # enters the plan and the relation axis collapses to one side's domain.
    for mate in _unsourced_relation_mates(mandatory_list, conditions, environment):
        _add_concept(mate, walk)
    if environment.scoped_join_key_groups:
        _walk_collapsed_relation_origins(mandatory_list, conditions, walk)
        _add_rowset_handle_relations(mandatory_list, conditions, walk)
    # A ROWSET concept stays a leaf in the outer graph (see `_add_concept`):
    # its inner select is a self-contained sub-query that `gen_rowset` plans
    # recursively through v4's own `search_concepts`, so the inner lineage
    # never enters the outer concept/group graph (an inner walk here would
    # miss the inner HAVING and multiselect arms).
    _walk_existence_sources(walk)

    # Collapse pseudonym hubs to a single arm now: after every `_add_concept`
    # call (so all hubs exist) but before the constraint/existence EDGE passes
    # below, which must see the winning origin node exactly as substitution would
    # have left it. Sinks anchor hub-sink remapping and protect demanded nodes
    # from the losing-arm prune.
    sink_ids = _sink_ids(mandatory_list, conditions, staged_labels, walk)
    resolve_alternatives(
        graph, edges, attrs, environment, walk.datasource_addresses, sink_ids
    )
    _stamp_determining_key_roots(attrs, environment)

    uses = _atom_uses(conditions)
    _mark_existence_only(mandatory_list, uses, sink_ids, walk)
    for n in graph.nodes:
        if attrs[n].address in scan_filtered_roots:
            attrs[n].scan_filtered = True
        if attrs[n].address in coarse_rolled_roots:
            attrs[n].coarse_rolled = True
    nodes_by_scope_phase = _add_constraint_edges(uses.row_args, walk)
    _constrain_aggregates_by_root_conditions(walk, uses.row_args)
    _add_existence_edges(uses.existence_pairs, staged_labels, walk)
    _backfill_condition_edges(
        mandatory_list, nodes_by_scope_phase.get(("", True), []), uses, walk
    )
    _stamp_datasource_bindings(walk)
    return graph, attrs, edges


def _graph_walk(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str],
    datasources: Sequence[BuildDatasource],
    scan_filtered_roots: frozenset[str],
) -> _Walk:
    return _Walk(
        environment=environment,
        graph=nx.DiGraph(),
        edges={},
        attrs={},
        datasources=datasources,
        materialized_roots=materialized_roots,
        datasource_addresses=frozenset(
            c.address for ds in datasources for c in ds.output_concepts
        ),
        pinned_probes=pinned_probe_addresses(environment, datasources),
        scan_computed=scan_filter_derivations(
            conditions, scan_filtered_roots, environment
        ),
        demanded=frozenset(c.address for c in mandatory_list),
        where_reads=frozenset(
            c.address for clause in conditions for c in clause.row_arguments
        ),
        null_holding_reads=frozenset(
            c.address
            for clause in conditions
            for atom in decompose_condition(clause.conditional)
            if not padding_disjuncts(atom)
            for c in atom.row_arguments
        ),
    )


def _walk_conditions(
    conditions: list[BuildWhereClause], staged_labels: dict[str, str], walk: _Walk
) -> None:
    """Outer WHERE: condition-phase label "@condition". The same concept that
    also appears in the SELECT gets a separate node here, so depth labels are
    never retro-promoted. A later `then where` stage's cross-row computation
    walks under a stage-qualified condition label instead: its input
    population differs per stage, so its lineage subtree (and its root_d1
    feeder, downstream) must not be shared across stages."""
    for clause in conditions:
        for concept in clause.concept_arguments:
            resolved = _resolved(concept, walk.environment)
            base_label = staged_labels.get(resolved.address, condition_label(""))
            # An argument sourced only inside union arms is a filter on those
            # arms' rows: walk it under each arm's scope so its atom hosts on
            # the arm's own scan (see `_arm_scopes_sourcing`).
            stage = condition_stage_of_label(base_label)
            walk_labels = [
                (
                    stage_condition_label(scope, stage)
                    if stage is not None
                    else condition_label(scope)
                )
                for scope in _arm_scopes_sourcing(
                    resolved, walk.environment, walk.attrs
                )
            ] or [base_label]
            for walk_label in walk_labels:
                _add_concept(resolved, walk, walk_label)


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


def _walk_existence_sources(walk: _Walk) -> None:
    """Filter-nested existence: a semijoin inside a derived FILTER concept
    (`final_zips <- substring(zips ? zips in substring(p_cust_zip,1,5), 1,
    2)`) needs its existence source built as a side-channel subselect, not
    merged into the filter's row stream. `_upstream_filter` already dropped
    the existence-only args from the filter's lineage; here each source is
    walked under the filter node's label and wired with an `existence` edge to
    the filter so it lands in its own group and renders as `... IN (SELECT src
    FROM <cte>)`. The source is walked as written, but a stored set (`big`
    bound beside unbound inputs) still reads as a root."""
    environment, graph, edges, attrs = (
        walk.environment,
        walk.graph,
        walk.edges,
        walk.attrs,
    )
    existence_walk = _Walk(
        environment, graph, edges, attrs, walk.datasources, walk.materialized_roots
    )
    for nid in list(graph.nodes):
        fconcept = environment.concepts.get(attrs[nid].address)
        if fconcept is None:
            continue
        existence, row_read = lineage_existence_parts(fconcept)
        flabel = attrs[nid].label
        for addr in existence:
            source = environment.concepts.get(addr)
            if source is None:
                continue
            # A set the row also reads (`dx ? x in dx`) is planned twice: the
            # row's value, and the set under the condition phase.
            slabel = (
                condition_label(flabel)
                if addr in row_read and not is_condition_label(flabel)
                else flabel
            )
            _add_concept(source, existence_walk, slabel)
            src_nid = existence_walk.node_of(source, slabel)
            if src_nid in graph and src_nid != nid and not graph.has_edge(src_nid, nid):
                add_edge(
                    graph, edges, src_nid, nid, EdgeKind.EXISTENCE, in_lineage=True
                )


def _sink_ids(
    mandatory_list: list[BuildConcept],
    conditions: list[BuildWhereClause],
    staged_labels: dict[str, str],
    walk: _Walk,
) -> set[str]:
    sink_ids: set[str] = set()
    for c in mandatory_list:
        sid = walk.node_of(c)
        if sid in walk.graph:
            sink_ids.add(sid)
    for clause in conditions:
        for cc in clause.concept_arguments:
            resolved = _resolved(cc, walk.environment)
            sid = walk.node_of(
                resolved, staged_labels.get(resolved.address, condition_label(""))
            )
            if sid in walk.graph:
                sink_ids.add(sid)
    return sink_ids


def _atom_uses(conditions: list[BuildWhereClause]) -> _AtomUses:
    uses = _AtomUses(set(), set(), [], set(), defaultdict(frozenset), defaultdict(set))
    for clause in conditions:
        for atom in decompose_condition(clause.conditional):
            atom_row_addrs = [c.address for c in atom.row_arguments]
            uses.row_args.update(atom_row_addrs)
            if not any(atom.existence_arguments):
                atom_grain = frozenset(
                    k
                    for c in atom.row_arguments
                    if c.is_aggregate and c.grain is not None
                    for k in c.grain.components
                )
                for address in atom_row_addrs:
                    uses.gate_grains[address] |= atom_grain
                    uses.gate_peers[address] |= set(atom_row_addrs) - {address}
            if any(atom.existence_arguments):
                uses.beside_sets.update(atom_row_addrs)
            for arg_group in atom.existence_arguments or ():
                uses.existence_args.update(ec.address for ec in arg_group)
            uses.existence_pairs += _existence_row_pairs(atom, atom_row_addrs)
    return uses


def _mark_existence_only(
    mandatory_list: list[BuildConcept],
    uses: _AtomUses,
    sink_ids: set[str],
    walk: _Walk,
) -> None:
    """Tag nodes that appear only as existence args (not as row args
    anywhere) so partition_roots can place them in their own scan buckets;
    they're side-channel subselect sources, not part of the main row stream
    (`b.order_number` from `a.order_number not in b.order_number`). An output,
    or a lineage input of another concept (`dx in x` with `dx <- x ? ...`), is
    read by the row stream too, so it is not existence-only.

    Lineage-level existence sources: the filter-nested pass wired an
    EXISTENCE edge from a derived membership's RHS (`auto f <- a in b`: b) to
    its consumer, but b appears in no statement-WHERE atom, so the address
    sweep can't see it. The graph itself carries the classification: an
    address consumed ONLY through EXISTENCE edges and demanded by no sink
    feeds side-channel subselects exclusively."""
    graph, edges, attrs = walk.graph, walk.edges, walk.attrs
    row_stream_reads = {c.address for c in mandatory_list} | {
        attrs[n].address
        for n in graph.nodes
        if any(
            edge_kind(edges, n, succ) != EdgeKind.EXISTENCE
            for succ in graph.successors(n)
        )
    }
    existence_only_addresses = uses.existence_args - uses.row_args - row_stream_reads
    for n in graph.nodes:
        if attrs[n].address in existence_only_addresses:
            attrs[n].existence_only = True
    feeds_existence: set[str] = set()
    row_demanded: set[str] = set(uses.row_args)
    for n in graph.nodes:
        addr = attrs[n].address
        if n in sink_ids:
            row_demanded.add(addr)
        for succ in graph.successors(n):
            if edge_kind(edges, n, succ) == EdgeKind.EXISTENCE:
                feeds_existence.add(addr)
            else:
                row_demanded.add(addr)
    for n in graph.nodes:
        if attrs[n].address in feeds_existence - row_demanded:
            attrs[n].existence_only = True


def _add_constraint_edges(
    row_args: set[str], walk: _Walk
) -> dict[tuple[str, bool], list[str]]:
    """Group nodes by scope-and-phase. Condition-phase nodes are d1 by
    construction; the only d0 candidates live in the matching blank-phase
    scope. Constraint edges flow strictly from condition-phase ROW-ARG nodes
    to blank-phase row-shape barriers in the same scope; these are the only
    d1s that will JOIN into the d0's row stream. A condition concept that only
    ever appears as an existence-arg gets an explicit `existence` edge instead,
    so the dataflow distinction is carried in the graph rather than recovered
    later via heuristics. `then where` stage qualifiers collapse into the one
    condition phase here on purpose: the constraint is "filter inputs sit
    above the barrier", which every stage's gate owes the barrier alike."""
    graph, edges, attrs = walk.graph, walk.edges, walk.attrs
    nodes_by_scope_phase: dict[tuple[str, bool], list[str]] = {}
    for n in graph.nodes:
        key = (attrs[n].scope, attrs[n].is_condition)
        nodes_by_scope_phase.setdefault(key, []).append(n)
    scopes_present = dict.fromkeys(scope for scope, _ in nodes_by_scope_phase)
    for scope in scopes_present:
        condition_nodes = nodes_by_scope_phase.get((scope, True), [])
        d0_blank_nodes = [
            n
            for n in nodes_by_scope_phase.get((scope, False), [])
            if attrs[n].depth_label == DepthLabel.D0
        ]
        for src in condition_nodes:
            if attrs[src].address not in row_args:
                continue
            for dst in d0_blank_nodes:
                if _constraint_crosses_rowset(attrs, src, dst):
                    continue
                # A lineage edge already present src→dst is left as-is; the
                # constraint ordering it would carry is implied by the lineage.
                if not graph.has_edge(src, dst):
                    add_edge(graph, edges, src, dst, EdgeKind.CONSTRAINT)
    return nodes_by_scope_phase


def _add_existence_edges(
    existence_pairs: list[tuple[str, str]],
    staged_labels: dict[str, str],
    walk: _Walk,
) -> None:
    """For each `... IN <subselect>` atom, the existence source must be built
    and topologically ordered before the host consumer, but its rows never
    JOIN into the host's row stream; the renderer reads them via a subselect
    against the source CTE. A distinct edge kind lets downstream passes
    (group-edge propagation, JOIN-key projection, strategy parent selection)
    treat existence siblings as side-channel, not JOIN partners."""
    graph = walk.graph
    for existence_addr, row_addr in existence_pairs:
        existence_nid = node_id(condition_label(""), existence_addr)
        # The row arg may be in either the blank or @condition phase
        # depending on whether it's also a SELECT output, or in a
        # stage-qualified condition phase when it's a later stage's cross-row
        # computation. Connect to whichever exists; the atom's host bucket
        # consumes from there.
        row_candidates = ["", condition_label("")]
        if row_addr in staged_labels:
            row_candidates.append(staged_labels[row_addr])
        for candidate_label in row_candidates:
            row_nid = node_id(candidate_label, row_addr)
            if (
                existence_nid in graph
                and row_nid in graph
                and existence_nid != row_nid
                and not graph.has_edge(existence_nid, row_nid)
            ):
                add_edge(graph, walk.edges, existence_nid, row_nid, EdgeKind.EXISTENCE)


def _stamp_datasource_bindings(walk: _Walk) -> None:
    """Stamp ROOT-leaf nodes with the datasources binding them, so
    `partition_roots` can relate two roots that share a physical row stream
    even when the demanded lineage graph never connects them (a fact FK
    column beside a fact property, each consumed only by its own rename)."""
    binding_map: dict[str, set[str]] = defaultdict(set)
    columns: dict[str, frozenset[str]] = {}
    for ds in walk.datasources:
        columns[ds.identifier] = frozenset(o.address for o in ds.output_concepts)
        for out in ds.output_concepts:
            binding_map[out.address].add(ds.identifier)
    for n in walk.graph.nodes:
        node_attrs = walk.attrs[n]
        bound_concept = walk.environment.concepts.get(node_attrs.address)
        if bound_concept is not None and bound_concept.lineage is not None:
            continue
        bindings = set(binding_map.get(node_attrs.address, set()))
        for pseudonym in node_attrs.pseudonyms:
            bindings |= binding_map.get(pseudonym, set())
        if bindings:
            node_attrs.datasource_bindings = frozenset(bindings)
            node_attrs.datasource_columns = frozenset().union(
                *(columns[b] for b in bindings)
            )
