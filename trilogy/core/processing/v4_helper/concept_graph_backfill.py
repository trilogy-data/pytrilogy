"""Condition edges backfilled once the walk is done: each condition input's
sources wired to the nodes that read it."""

from collections.abc import Collection, Mapping
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
    Granularity,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildFilterItem

from .concept_graph_base import (
    _Walk,
    node_id,
)
from .constants import (
    AGGREGATING_DERIVATIONS,
    IN_SET_PLAN,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    add_edge,
    edge_kind,
    lineage_predecessors,
)
from .functional_dependency import (
    concept_attr_fd_closure,
)
from .models import ConceptAttrs


def _feeds_only_sets(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    node: str,
    shown: Collection[str],
    seen: set[str],
    conditioned: Mapping[str, str] | None = None,
) -> bool:
    """`node` is no output (`shown`) and reaches the statement's rows only as
    part of a set's condition:
    `count(id) by species` in `species ? species in (species ? count(id) by
    species >= 3)`. A WHERE value such a barrier consumed has filtered the
    set's rows, not the statement's (`Filters.gate_on_a_set_filters_no_row`).
    Nor, planning a set alone, has one only its filter's condition reads
    (`conditioned`: each shown filter's content)."""
    if node in shown:
        return False
    if attrs[node].existence_only or node in seen:
        return True
    seen.add(node)
    successors = list(graph.successors(node))
    conditioned = conditioned or {}
    return bool(successors) and all(
        edge_kind(edges, node, succ) == EdgeKind.EXISTENCE
        or conditioned.get(succ, attrs[node].address) != attrs[node].address
        or _feeds_only_sets(graph, edges, attrs, succ, shown, seen, conditioned)
        for succ in successors
    )


def _reaches_only_sets(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    src: str,
    shown: Collection[str],
    conditioned: Mapping[str, str] | None = None,
) -> bool:
    """A WHERE value no barrier of the statement's rows consumed: each reader
    is a set's, or (`conditioned`) a shown filter's condition's. A `by *`
    total an atom reads beside a membership is one too
    (`Filters.total_beside_a_set_gates_the_rows`)."""
    return all(
        attrs[succ].existence_only
        or _feeds_only_sets(graph, edges, attrs, succ, shown, set(), conditioned)
        for succ in graph.successors(src)
    )


def _windows_off_gate_keys(
    graph: nx.DiGraph, edges: EdgeMap, attrs: dict[str, ConceptAttrs], src: str
) -> bool:
    """A window the WHERE constrains numbers groups its grain names: where
    that grain does not determine the gate's keys, nothing pairs the gate
    with them, so it gates the rows the window reads
    (`Filters.window_off_gate_keys_reads_gated_rows`)."""
    keys = attrs[src].grain_components - {ALL_ROWS_ADDRESS}
    return bool(keys) and any(
        attrs[succ].derivation == Derivation.WINDOW
        and edge_kind(edges, src, succ) == EdgeKind.CONSTRAINT
        and not keys
        <= concept_attr_fd_closure(
            attrs, attrs[succ].grain_components, include_empty_grain=False
        )
        for succ in graph.successors(src)
    )


def _reads_an_aggregate(
    graph: nx.DiGraph, edges: EdgeMap, attrs: dict[str, ConceptAttrs], node: str
) -> bool:
    """`node` reads a grouped value: its rows are that group's, which the gate
    reaches as a barrier of its own. A filter is a value of each row, whatever
    its condition reads."""
    seen: set[str] = set()
    stack = lineage_predecessors(graph, edges, node)
    while stack:
        cur = stack.pop()
        if cur in seen or cur not in attrs:
            continue
        seen.add(cur)
        if attrs[cur].derivation in AGGREGATING_DERIVATIONS:
            return True
        if attrs[cur].derivation != Derivation.FILTER:
            stack.extend(lineage_predecessors(graph, edges, cur))
    return False


def _barrier_at_gate_grain(
    graph: nx.DiGraph,
    attrs: dict[str, ConceptAttrs],
    src: str,
    gate_grains: Mapping[str, frozenset[str]],
) -> bool:
    """An aggregate reading a WHERE value at the gate's grain meets the rows it
    pairs with on every key of the gate, so it filters them. The gate's grain
    is every aggregate its atom reads: `sum(x) by city - max(x) by city,
    species > 3` is decided per species, which a `by city` reader never meets
    (`Filters.gate_grain_is_its_atoms`). A total, or an atom beside a set,
    keeps its own grain: widening those broke 4617, 48509 and six more."""
    grain = attrs[src].grain_components - {ALL_ROWS_ADDRESS}
    if grain:
        grain |= gate_grains.get(attrs[src].address, frozenset())
    return any(
        attrs[succ].derivation == Derivation.AGGREGATE
        and grain <= attrs[succ].grain_components
        for succ in graph.successors(src)
    )


def _groups_rows(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    node: str,
    environment: BuildEnvironment,
) -> bool:
    """An output that is, filters or reads a grouped value (351815, 218754)."""
    if attrs[node].derivation in AGGREGATING_DERIVATIONS:
        return True
    lineage = environment.concepts[attrs[node].address].lineage
    if isinstance(lineage, BuildFilterItem):
        return (
            isinstance(lineage.content, BuildConcept)
            and lineage.content.derivation in AGGREGATING_DERIVATIONS
        )
    return _reads_an_aggregate(graph, edges, attrs, node)


def _shown_filter_contents(
    shown: Collection[str],
    attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
) -> dict[str, str]:
    """Planning a set alone, each shown filter's content: a value its
    condition reads filtered the condition's rows, not the filter's
    (`Filters.gate_on_a_condition_filters_no_row`)."""
    if not IN_SET_PLAN.get():
        return {}
    return {
        n: lineage.content.address
        for n in shown
        if n in attrs
        and isinstance(
            lineage := environment.concepts[attrs[n].address].lineage,
            BuildFilterItem,
        )
        and isinstance(lineage.content, BuildConcept)
    }


def _constraint_crosses_rowset(
    attrs: dict[str, ConceptAttrs], src: str, dst: str
) -> bool:
    """Whether a src->dst CONSTRAINT edge would land on a rowset boundary the
    condition does not belong to.

    A rowset's body is planned apart, so a condition of the reading statement
    filters nothing inside it: an edge onto the boundary only makes the
    condition's scans look upstream of the rowset's rows. A condition derived
    from the rowset (a WINDOW `eldest` over its handles, filtered `eldest =
    1`) would even cycle, rowset to window by lineage and window back to
    rowset by constraint. A condition computed inside ANOTHER rowset's
    boundary (a member presence probe) must not pollute this one's output
    contract either. Only the rowset's own WHERE-phase handles constrain its
    boundary."""
    return (
        attrs[dst].derivation == Derivation.ROWSET
        and attrs[src].boundary != attrs[dst].boundary
    )


def _joins_no_key(condition: ConceptAttrs, scalar: ConceptAttrs) -> bool:
    return not (
        condition.grain_pin_anchors
        or scalar.address in condition.grain_components
        or condition.grain_components <= scalar.grain_components
    )


def _condition_row_inputs(
    graph: nx.DiGraph, edges: EdgeMap, attrs: dict[str, ConceptAttrs], nid: str
) -> list[str]:
    """The row-level inputs of a filter: its content and the row columns its
    condition reads, whose rows the gate filters."""
    return [
        p
        for p in graph.predecessors(nid)
        if edge_kind(edges, p, nid) == EdgeKind.LINEAGE
        and attrs[p].derivation not in (Derivation.AGGREGATE, Derivation.WINDOW)
    ] or [nid]


def _scalar_row_sources(
    graph: nx.DiGraph, edges: EdgeMap, attrs: dict[str, ConceptAttrs], nid: str
) -> list[str]:
    """The nodes a BASIC scalar's rows are read from: through BASIC lineage
    parents down to the first non-BASIC one."""
    if attrs[nid].derivation != Derivation.BASIC:
        return [nid]
    parents = [
        p
        for p in graph.predecessors(nid)
        if edge_kind(edges, p, nid) == EdgeKind.LINEAGE
    ]
    return [
        s for p in parents for s in _scalar_row_sources(graph, edges, attrs, p)
    ] or [nid]


@dataclass
class _AtomUses:
    """How the WHERE's atoms use their concept arguments. A row argument is
    joined into the consumer's row stream; an existence argument is consumed
    via a side-channel subselect (IN/EXISTS) and is never a JOIN partner, so
    the constraint and existence edge passes flow strictly along the right
    channel for each address."""

    row_args: set[str]
    existence_args: set[str]
    # (existence address, row address)
    existence_pairs: list[tuple[str, str]]
    gate_grains: dict[str, frozenset[str]]
    gate_peers: dict[str, set[str]]


def _backfill_condition_edges(
    mandatory_list: list[BuildConcept],
    outer_condition_nodes: list[str],
    uses: _AtomUses,
    walk: _Walk,
) -> None:
    """Backfill: if a condition-phase node has no successor (no d0 barrier
    consumed it), wire a constraint from it to the matching blank-phase
    mandatory outputs so the condition has somewhere to land (a purely scalar
    SELECT over row-grain rows has no d0 to absorb the WHERE)."""
    graph, edges, attrs = walk.graph, walk.edges, walk.attrs
    mandatory_blank_ids = dict.fromkeys(node_id("", c.address) for c in mandatory_list)
    conditioned = _shown_filter_contents(mandatory_blank_ids, attrs, walk.environment)
    backfill, through_condition = _backfill_sources(
        outer_condition_nodes, mandatory_blank_ids, conditioned, uses, walk
    )
    for src, dst in _rows_beside_aggregates(
        outer_condition_nodes, mandatory_blank_ids, uses, walk
    ):
        add_edge(graph, edges, src, dst, EdgeKind.CONSTRAINT)
    unkeyed = _unkeyed_constants(mandatory_blank_ids, backfill, walk)
    for src in backfill:
        # a scalar output whose grain lacks a condition's key has nothing to
        # join it on, so the condition filters the scans its inputs come from
        targets = dict.fromkeys(
            row_source
            for dst in mandatory_blank_ids
            if dst in graph.nodes
            for row_source in (
                _condition_row_inputs(graph, edges, attrs, dst)
                if src in through_condition and dst in conditioned
                else (
                    _scalar_row_sources(graph, edges, attrs, dst)
                    if _joins_no_key(attrs[src], attrs[dst])
                    else [dst]
                )
            )
        )
        rowed = [d for d in targets if d not in unkeyed]
        for dst in rowed or targets:
            if graph.has_edge(src, dst):
                continue
            if _constraint_crosses_rowset(attrs, src, dst):
                continue
            add_edge(graph, edges, src, dst, EdgeKind.CONSTRAINT)


def _read_attrs(
    graph: nx.DiGraph, edges: EdgeMap, attrs: dict[str, ConceptAttrs], nid: str
) -> list[ConceptAttrs]:
    return [attrs[s] for s in _scalar_row_sources(graph, edges, attrs, nid)]


def _reads_across_rows(read: list[ConceptAttrs]) -> bool:
    return any(r.derivation in (Derivation.AGGREGATE, Derivation.WINDOW) for r in read)


def _row_column(read: ConceptAttrs) -> bool:
    return (
        read.derivation == Derivation.ROOT
        and read.granularity != Granularity.SINGLE_ROW
    )


def _rows_beside_aggregates(
    outer_condition_nodes: list[str],
    mandatory_blank_ids: dict[str, None],
    uses: _AtomUses,
    walk: _Walk,
) -> list[tuple[str, str]]:
    """Each aggregate, window or scalar of one the WHERE tests, to each shown
    scalar reading a row's column and an aggregate (`amount - min(amount) by
    user_id`): the aggregate carries the condition to the groups it keeps, not
    to the scalar's rows."""
    graph, edges, attrs = walk.graph, walk.edges, walk.attrs
    tested = [
        n
        for n in outer_condition_nodes
        if attrs[n].address in uses.row_args
        and _reads_across_rows(_read_attrs(graph, edges, attrs, n))
    ]
    shown = [
        n
        for n in mandatory_blank_ids
        if n in graph
        and attrs[n].derivation == Derivation.BASIC
        and _reads_across_rows(read := _read_attrs(graph, edges, attrs, n))
        and (attrs[n].grain_pin_anchors or any(map(_row_column, read)))
    ]
    return [
        (src, dst) for src in tested for dst in shown if not graph.has_edge(src, dst)
    ]


def _backfill_sources(
    outer_condition_nodes: list[str],
    mandatory_blank_ids: dict[str, None],
    conditioned: Mapping[str, str],
    uses: _AtomUses,
    walk: _Walk,
) -> tuple[list[str], set[str]]:
    """The condition nodes to backfill, and those of them that reach a shown
    filter only through its condition.

    Limits:
      - skip ROOT-derivation condition nodes (in-scan attributes the
        mandatory walk already produces);
      - require the node's address to appear as a row argument (existence
        args don't need row-stream consumers);
      - skip nodes that already have an outgoing edge into the row stream
        (one feeding only a membership subselect's set still needs a host)."""
    graph, edges, attrs = walk.graph, walk.edges, walk.attrs
    eligible = [
        src
        for src in outer_condition_nodes
        if attrs[src].derivation != Derivation.ROOT
        and attrs[src].address in uses.row_args
    ]
    backfill = [
        src
        for src in eligible
        if _reaches_only_sets(graph, edges, attrs, src, mandatory_blank_ids)
    ]
    # reaching a shown filter only through its condition's aggregate, the
    # condition gates the filter's own rows
    through_condition = {
        src
        for src in eligible
        if src not in backfill
        and not _barrier_at_gate_grain(graph, attrs, src, uses.gate_grains)
        and _reaches_only_sets(
            graph,
            edges,
            attrs,
            src,
            mandatory_blank_ids,
            conditioned,
        )
    }
    # an atom gates the filter's rows with all its values: a total beside one
    # its condition reads goes with it (`Filters.gate_takes_its_total`)
    held = {attrs[src].address for src in through_condition}
    through_condition |= {
        src
        for src in eligible
        if src not in backfill
        and not attrs[src].grain_components - {ALL_ROWS_ADDRESS}
        and uses.gate_peers[attrs[src].address] & held
        and _reaches_only_sets(
            graph,
            edges,
            attrs,
            src,
            mandatory_blank_ids,
            conditioned,
        )
    }
    backfill += sorted(through_condition)
    # a window over the select's own groups, or beside a value read off them,
    # numbers those, not rows
    off_gate_keys = [
        src
        for src in eligible
        if src not in backfill and _windows_off_gate_keys(graph, edges, attrs, src)
    ]
    if off_gate_keys and not any(
        n in attrs and _groups_rows(graph, edges, attrs, n, walk.environment)
        for n in mandatory_blank_ids
    ):
        backfill += sorted(off_gate_keys)
    return backfill, through_condition


def _unkeyed_constants(
    mandatory_blank_ids: dict[str, None], backfill: list[str], walk: _Walk
) -> set[str]:
    """A constant is the same value on every row: the rowed outputs carry a
    condition its grain has no key for, which it would join on no key (`4` at
    `big, city` beside `min(height) by species`). Constrained by some of the
    condition's inputs and not others, it reads a partial gate, so it takes
    all of them or none."""
    attrs = walk.attrs
    return {
        dst
        for dst in mandatory_blank_ids
        if dst in walk.graph.nodes
        and attrs[dst].derivation == Derivation.CONSTANT
        and any(
            not attrs[src].grain_components - {ALL_ROWS_ADDRESS}
            <= concept_attr_fd_closure(
                attrs, attrs[dst].grain_components, include_empty_grain=False
            )
            for src in backfill
        )
    }
