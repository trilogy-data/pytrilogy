"""The concept graph's aggregate passes: outputs hosted on row-preserving
aggregates, and aggregates constrained by root conditions."""

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import AggregateGroupingMode, Derivation, Granularity
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.discovery_utility import tests_stored_scalars

from .concept_graph_alternatives import _lineage_ancestors
from .concept_graph_base import _effective_label, _Walk, node_id
from .concept_graph_walk import _add_concept
from .constants import DepthLabel, EdgeKind
from .edges import EdgeMap, add_edge, edge_kind, lineage_subgraph
from .models import ConceptAttrs
from .projection import decided_at_output_grain, literal_producible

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


def _read_one_row(aggregate: str, walk: _Walk) -> None:
    """A total of literals (`count(1)`) names no input: it reads the one row
    they are, which the WHERE keeps or not."""
    row = walk.environment.concepts[ALL_ROWS_ADDRESS]
    _add_concept(row, walk)
    marker = node_id(_effective_label(row, "", walk.root_like), ALL_ROWS_ADDRESS)
    add_edge(walk.graph, walk.edges, marker, aggregate, EdgeKind.LINEAGE)
    walk.attrs[aggregate].aggregate_input_grain = frozenset({ALL_ROWS_ADDRESS})


def _constrain_aggregates_by_root_conditions(
    walk: _Walk, row_arg_addresses: set[str]
) -> None:
    """A WHERE on a ROOT column filters the rows an outer aggregate reads unless
    the aggregate's grain decides it. An aggregate over roots shares its input
    scan with the WHERE's roots (root partitioning co-sources them); one that
    reads no root (a rowset paired on a declared join) has nothing else making
    the WHERE's scan a row parent, and the WHERE could only filter its output.
    A total of one-row values (`count(1)`, `sum(fun)`) joins the rows the WHERE
    kept, which are its one row or none."""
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
        for dst, node in list(attrs.items()):
            if (
                node.label != ""
                or node.derivation != Derivation.AGGREGATE
                or node.depth_label != DepthLabel.D0
                or dst == src
                or graph.has_edge(src, dst)
            ):
                continue
            inputs = [attrs[a] for a in nx.ancestors(lineage, dst)]
            one_row = node.grain_components <= {ALL_ROWS_ADDRESS} and all(
                a.granularity == Granularity.SINGLE_ROW for a in inputs
            )
            # a gate's own total (`max(x) by *`) hands on no `x`
            if src in nx.ancestors(lineage if one_row else graph, dst):
                continue
            if one_row:
                add_edge(graph, edges, src, dst, EdgeKind.CONSTRAINT)
                if not inputs:
                    _read_one_row(dst, walk)
                continue
            if any(a.derivation == Derivation.ROOT for a in inputs):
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


def _feed_scalars_beside_rows(
    mandatory_list: list[BuildConcept],
    walk: _Walk,
    conditions: list[BuildWhereClause],
) -> None:
    """A stored scalar a WHERE tests beside a row (`fun > height`) picks the
    rows an aggregate reads, and its one-row root is scanned apart from them.
    Beside a keyed gate it picks the shown rows too, with the gate."""
    graph, edges, attrs = walk.graph, walk.edges, walk.attrs
    aggregates = [
        n
        for n, node in attrs.items()
        if node.label == ""
        and node.derivation == Derivation.AGGREGATE
        and node.depth_label == DepthLabel.D0
    ]
    totals = [n for n in aggregates if attrs[n].grain_components <= {ALL_ROWS_ADDRESS}]
    shown = [
        n
        for c in mandatory_list
        if c.granularity != Granularity.SINGLE_ROW
        and (n := node_id("", c.address)) in graph
    ]
    for clause in conditions:
        for atom in decompose_condition(clause.conditional):
            rows = [
                c for c in atom.row_arguments if c.granularity != Granularity.SINGLE_ROW
            ]
            gated = any(c.derivation == Derivation.AGGREGATE for c in rows)
            for arg in atom.row_arguments:
                src = node_id(_effective_label(arg, "", walk.root_like), arg.address)
                if (
                    src not in graph
                    or arg.granularity != Granularity.SINGLE_ROW
                    or attrs[src].derivation != Derivation.ROOT
                ):
                    continue
                if rows:
                    gates = aggregates
                else:
                    gates = (
                        totals
                        if tests_stored_scalars(atom, walk.materialized_roots)
                        else []
                    )
                for dst in gates or (shown if gated else []):
                    if not graph.has_edge(src, dst):
                        add_edge(graph, edges, src, dst, EdgeKind.CONSTRAINT)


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
