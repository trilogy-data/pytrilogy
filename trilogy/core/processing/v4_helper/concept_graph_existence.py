"""The concept graph's existence edges: existence-only marks, sources,
constraint edges and atom uses."""

from collections import defaultdict

from trilogy.core.models.build import BuildWhereClause
from trilogy.core.models.build_args import BuildConceptArgs
from trilogy.core.models.build_concept import BuildConcept
from trilogy.core.processing.condition_atoms import decompose_condition

from .concept_graph_backfill import _AtomUses, _constraint_crosses_rowset
from .concept_graph_base import _resolved, _Walk, node_id
from .concept_graph_relations import _memberships
from .concept_graph_walk import _add_concept
from .constants import DepthLabel, EdgeKind
from .edges import add_edge, edge_kind
from .labels import condition_label, is_condition_label
from .projection import lineage_existence_parts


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
