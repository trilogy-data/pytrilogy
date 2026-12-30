"""Small reads over the plan and the built nodes that every stage shares:
concept lookup by address, node walks, aggregate input keeps, the FINAL
contract and gate keys, and the span scope a plan is built under."""

from collections.abc import (
    Callable,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import contextmanager
from dataclasses import dataclass, field
from dataclasses import replace as dc_replace

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
    FunctionType,
)
from trilogy.core.exceptions import UnbuiltGroupException
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
)
from trilogy.core.processing.aggregate_rollup import (
    sourced_function_arguments,
)
from trilogy.core.processing.nodes import (
    MergeNode,
    SelectNode,
    StrategyNode,
)

from .constants import (
    FINAL_NODE_ID,
    NESTED_DEPTHS,
    ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS,
    EdgeKind,
)
from .edges import (
    EdgeAttrs,
    EdgeMap,
    only_a_set,
    remove_edge,
)
from .extent_ownership import takes_a_value_on_padding
from .group_graph_base import row_parents
from .models import (
    FinalAssemblyContract,
    GroupAttrs,
)
from .projection import (
    iter_row_lineage,
    lineage_crosses_row_shape_barrier,
    statement_filter_population,
    widen_projection,
)


@contextmanager
def under_span_scope(environment: BuildEnvironment, scope: SpanScope) -> Iterator[None]:
    """Plan under `scope`, restoring the environment's own afterwards."""
    outer = environment.span_scope
    environment.span_scope = scope
    try:
        yield
    finally:
        environment.span_scope = outer


def _concept_at(environment: BuildEnvironment, address: str) -> BuildConcept | None:
    """Resolve a (possibly pseudonym) group-member address to its concept.

    A derivable pseudonym address (e.g. the struct field `unnest_array.a`)
    resolves through `environment.concepts` to its *canonical* concept (`local.a`,
    lineage None), not the attr-access origin that actually computes it. Resolve
    such synonyms through `alias_origin_lookup` so the strategy builder builds
    the field's projection instead of a dead-end key.
    Only the exact-address match from `concepts` is trusted; otherwise the
    origin (whose `.address` equals the requested pseudonym) wins."""
    concept = environment.concepts.get(address)
    if concept is not None and concept.address == address:
        return concept
    origin = environment.alias_origin_lookup.get(address)
    if origin is not None:
        return origin
    return concept


def _concepts_at(
    environment: BuildEnvironment, addresses: Iterable[str]
) -> list[BuildConcept]:
    """The concept of each address that resolves (`_concept_at`), in order."""
    return [
        concept
        for address in addresses
        if (concept := _concept_at(environment, address)) is not None
    ]


def _grain_components(concept: BuildConcept) -> frozenset[str]:
    return frozenset(concept.grain.components) if concept.grain else frozenset()


def _renamed_addresses(concept: BuildConcept) -> set[str] | None:
    """What a rename (an ALIAS) renames; None for anything else, a constant's
    alias included, which holds its value."""
    lineage = concept.lineage
    if isinstance(lineage, BuildFunction) and lineage.operator == FunctionType.ALIAS:
        return {a.address for a in lineage.concept_arguments} or None
    return None


def _row_argument_addresses(atoms: Iterable[BoolExpr]) -> set[str]:
    return {arg.address for atom in atoms for arg in atom.row_arguments}


def _output_addresses(nodes: Iterable[StrategyNode]) -> set[str]:
    return {output.address for node in nodes for output in node.output_concepts}


def _projection_over(
    node: StrategyNode, concepts: list[BuildConcept], environment: BuildEnvironment
) -> SelectNode:
    """A projection of `node`'s rows, widened with `concepts`."""
    projected = SelectNode(
        output_concepts=list(node.output_concepts),
        input_concepts=list(node.output_concepts),
        environment=environment,
        parents=[node],
        partial_concepts=list(node.partial_concepts),
    )
    widen_projection(projected, concepts)
    return projected


def _own_members(attrs: dict[str, GroupAttrs], gid: str) -> set[str]:
    """What the group computes and the keys it holds. Not what it emits: a
    ROOT's re-source at FINAL asks which merge keys are its own, and a hidden
    pass-through is not one."""
    return set(attrs[gid].members)


def _atoms_at(attrs: dict[str, GroupAttrs], gid: str) -> list[BoolExpr]:
    """Atoms injected AT `gid` only. These become the WHERE for this node."""
    return list(attrs[gid].condition_atoms)


def _replace_parents(node: StrategyNode, parents: list[StrategyNode]) -> None:
    if isinstance(node, MergeNode):
        node.replace_parents(parents)
    else:
        node.parents = parents


def _parents(node: StrategyNode) -> list[StrategyNode]:
    return node.parents


def _iter_strategy_nodes(
    root: StrategyNode,
    parents_of: Callable[[StrategyNode], list[StrategyNode]] = _parents,
) -> Iterator[StrategyNode]:
    """`root` and every node above it through `parents_of`, each visited once.
    Lazy, so an `any()` over it stops at the first match instead of walking
    the whole tree."""
    seen: set[int] = set()
    stack = [root]
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        yield node
        stack.extend(parents_of(node))


def _strategy_nodes(root: StrategyNode) -> list[StrategyNode]:
    return list(_iter_strategy_nodes(root))


def _leaf_datasources(node: StrategyNode) -> dict[str, BuildDatasource]:
    """The concrete datasources scanned in this subtree: its physical join
    footprint. Used to decide whether a per-consumer ROOT re-slice genuinely
    prunes a join or merely re-derives the same conditioned scan."""
    return {
        n.datasource.identifier: n.datasource
        for n in _strategy_nodes(node)
        if isinstance(n, SelectNode) and n.datasource is not None
    }


def _select_addresses(a: GroupAttrs) -> tuple[str, ...]:
    """A group the demand pass left without outputs projects every member."""
    return a.output_concepts or a.members


@dataclass(frozen=True)
class _Plan:
    """A group graph with its edges and attrs."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]


def _readers(group_graph: nx.DiGraph, gid: str) -> list[str]:
    return [s for s in group_graph.successors(gid) if s != FINAL_NODE_ID]


def _read_parents_in_place(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> None:
    """Each reader reads `gid`'s parents where it read `gid`, and computes
    `gid`'s members itself, with whatever was folded into `gid`."""
    parents = row_parents(group_graph, group_edges, gid)
    for reader in _readers(group_graph, gid):
        # in-edges are re-added in order, so the parents take `gid`'s place
        feeds = {
            pgid: group_edges[(pgid, reader)]
            for pgid in group_graph.predecessors(reader)
        }
        for pgid in feeds:
            remove_edge(group_graph, group_edges, pgid, reader)
        for pgid in feeds:
            for source in parents if pgid == gid else [pgid]:
                if not group_graph.has_edge(source, reader):
                    group_graph.add_edge(source, reader)
                    group_edges[(source, reader)] = _rewired_feed(
                        feeds, parents, gid, source
                    )
        a = attrs[reader]
        a.inlined_members = (
            *a.inlined_members,
            *attrs[gid].inlined_members,
            *attrs[gid].primary_members,
        )
        a.input_contracts = tuple(
            c for c in a.input_contracts if c.parent_group_id != gid
        )
    for edge in [e for e in group_edges if gid in e]:
        del group_edges[edge]
    group_graph.remove_node(gid)
    del attrs[gid]


def _rewired_feed(
    feeds: dict[str, EdgeAttrs], parents: list[str], gid: str, source: str
) -> EdgeAttrs:
    """The reader's edge from `source` once `gid` is folded into it: a row
    parent of `gid` feeds the reader rows now, whatever side channel it fed
    the reader before (the reader computes `gid`'s members off its rows)."""
    own = feeds.get(source)
    if own is None or (source in parents and own.kind == EdgeKind.EXISTENCE):
        return dc_replace(feeds[gid])
    return own


def _one_entity_beside_paired_facts(
    members: Sequence[str], environment: BuildEnvironment
) -> bool:
    """A row derivation of one entity's attributes (`year + 1`, keyed on the
    date) under a plan whose rows pair two facts: computed on that entity's
    slice, never on the row stream joining the facts through it."""
    keyspace = environment.span_scope.keyspace
    if not keyspace.rows_pair_facts:
        return False
    keys = {keyspace.keys_of(m) for m in members}
    return len(keys) == 1 and len(next(iter(keys))) == 1


def _row_lineage_closure(concept: BuildConcept) -> list[BuildConcept]:
    return list(iter_row_lineage(concept))


def _aggregate_row_preserving_inputs(
    concept: BuildConcept, partials: Mapping[str, BuildConcept]
) -> list[BuildConcept]:
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return []
    return [
        arg
        for arg in sourced_function_arguments(concept, partials)
        if isinstance(arg, BuildConcept)
        and arg.derivation in ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS
        and not lineage_crosses_row_shape_barrier(arg)
    ]


def _takes_a_value_beside(
    concept: BuildConcept, region_spans: frozenset[str], environment: BuildEnvironment
) -> bool:
    """`concept` takes a value on a padded row of a region joined on
    `region_spans`: null-opaque at any depth of its lineage (`1 +
    coalesce(amount, 0)`) over something absent there."""
    keyspace = environment.span_scope.keyspace
    return any(
        takes_a_value_on_padding(concept.address, region, keyspace, environment)
        for region in keyspace.live_regions_within(region_spans)
    )


def _aggregate_scalar_inputs(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    region_spans: frozenset[str],
    named: frozenset[str],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The BASIC row inputs an aggregate projects onto its merged input rows."""
    scalar_inputs: list[BuildConcept] = []
    for concept in outputs:
        if concept.address not in primary_addrs:
            continue
        scalar_inputs.extend(
            aggregate_input
            for aggregate_input in _aggregate_row_preserving_inputs(
                concept, environment.partial_sources
            )
            if aggregate_input.derivation == Derivation.BASIC
            # beside a region domain only an argument that takes a value on
            # a padded row (CASE, COALESCE) has to be computed before the
            # padding; arithmetic is NULL there either way and inlines
            and not (
                region_spans
                and aggregate_input.address not in named
                and not _takes_a_value_beside(
                    aggregate_input, region_spans, environment
                )
            )
        )
    return scalar_inputs


def _aggregate_input_keep(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    scalar_inputs: list[BuildConcept],
) -> set[str]:
    """What an aggregate's projected input rows keep beside its scalar inputs.

    Every direct argument this group reads, not just the BASIC ones projected:
    narrowing to the projected subset drops a sibling aggregate's own argument
    (`count_distinct(warehouse)` beside `bool_or(is_returned)`) and leaves it
    unsourced. Only ONE lineage level, so the raw column behind a projected
    BASIC (`_ret` under `is_returned`) still stays hidden. Grain components
    come from the projected inputs alone: an aggregate's `by` args are also
    direct arguments, and their key grain is not part of the row stream this
    group aggregates over. A FILTER argument renders inline as a CASE over its
    content and WHERE row inputs, so those count as direct. So does a BASIC
    argument left to render inline (`sum(amount * 2)` beside a projected
    `count(status)`): its row inputs are what it reads."""
    keep = {concept.address for concept in outputs}
    projected_addrs = {concept.address for concept in scalar_inputs}
    for concept in outputs:
        if concept.address not in primary_addrs or concept.lineage is None:
            continue
        for arg in concept.lineage.concept_arguments:
            keep.add(arg.address)
            if (
                arg.derivation == Derivation.BASIC
                and arg.address not in projected_addrs
            ):
                keep.update(c.address for c in _row_lineage_closure(arg))
            if isinstance(arg.lineage, BuildFilterItem):
                keep.update(a.address for a in arg.lineage.where.row_arguments)
                keep.update(a.address for a in arg.lineage.content_concept_arguments)
    for concept in scalar_inputs:
        if concept.grain is not None:
            keep.update(concept.grain.components)
    return keep


def _shown_by_statement(
    mandatory_list: list[BuildConcept], environment: BuildEnvironment
) -> bool:
    """The plan's outputs are the statement's own, not a sub-plan's (a set's
    feeder, a HAVING's semijoin): only there does a predicate reading a set
    narrow the rows."""
    shown = environment.statement_output_addresses
    return shown is not None and all(
        {c.address, *c.pseudonyms} & shown for c in mandatory_list
    )


def _filter_intrinsic_pushdown_safe(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    outputs: list[BuildConcept],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """May this filter group's predicate narrow its ROWS? Only when the plan
    shows nothing but filter values over that one predicate, this group
    produces a shown one, and no consumer reads an unfiltered ancestor of it
    for something this group does not carry. Otherwise it stays a per-row
    CASE."""
    if (
        statement_filter_population(
            mandatory_list,
            environment.statement_hidden_addresses,
            _shown_by_statement(mandatory_list, environment),
        )
        is None
    ):
        return False
    mandatory = {c.address for c in mandatory_list}
    if not any(o.address in mandatory for o in outputs):
        return False
    ancestors = nx.ancestors(group_graph, gid)
    if not ancestors:
        return True
    emitted = {o.address for o in outputs}
    for succ in _readers(group_graph, gid):
        unfiltered = ancestors & set(group_graph.predecessors(succ))
        if not unfiltered:
            continue
        supplied = frozenset().union(*(_own_members(attrs, a) for a in unfiltered))
        if not _consumer_reads(attrs[succ], environment) & supplied <= emitted:
            return False
    return True


def _consumer_reads(consumer: GroupAttrs, environment: BuildEnvironment) -> set[str]:
    """The addresses a group reads off its parents: what it derives reads its
    arguments; its grain and what rides through it are read as themselves."""
    read = set(consumer.grain_components) | (
        set(_select_addresses(consumer)) - set(consumer.primary_members)
    )
    for member in consumer.primary_members:
        concept = _concept_at(environment, member)
        if concept is not None and concept.lineage is not None:
            read |= {a.address for a in concept.lineage.concept_arguments}
    return read


def _bridge_candidates(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    planned: Sequence[str],
    consumer: str = FINAL_NODE_ID,
) -> list[str]:
    """The `planned` groups, in build order, decided before `consumer` (every
    group, for the FINAL: one feeding no output may sort after it) that are
    still in the plan, most derived first. A group folded into its readers left
    the plan at its turn. A condition-phase group's rows never passed the
    WHERE, so it bridges an outer consumer only when nothing else does. A set
    bridges nothing: its rows are the ones its own condition kept."""
    decided = (
        planned if consumer == FINAL_NODE_ID else planned[: planned.index(consumer)]
    )
    groups = {
        gid
        for gid in decided
        if gid in group_graph
        and gid != FINAL_NODE_ID
        and (consumer != FINAL_NODE_ID or group_graph.has_edge(gid, FINAL_NODE_ID))
        and not only_a_set(group_graph, group_edges, gid)
    }
    outer = attrs[consumer].depth_label not in NESTED_DEPTHS
    return sorted(
        groups,
        key=lambda gid: (
            not (outer and attrs[gid].depth_label in NESTED_DEPTHS),
            sum(1 for a in nx.ancestors(group_graph, gid) if a in groups),
            gid,
        ),
        reverse=True,
    )


def _final_gate_keys(
    attrs: dict[str, GroupAttrs], environment: BuildEnvironment
) -> frozenset[str]:
    """The grain keys of the FINAL WHERE's aggregates: a side elected for one
    is folded into a sibling only if that sibling holds it too, else the gate
    pairs short of its grain (`SelectGrain.gate_paired_short_of_its_grain`)."""
    return _gate_grain_keys(
        _concepts_at(
            environment, _row_argument_addresses(attrs[FINAL_NODE_ID].condition_atoms)
        )
    )


def _gate_grain_keys(concepts: list[BuildConcept]) -> frozenset[str]:
    return frozenset(
        key
        for concept in concepts
        if concept.derivation in (Derivation.AGGREGATE, Derivation.WINDOW)
        and concept.grain
        for key in concept.grain.components
    )


def _merged_spellings(group: GroupAttrs, environment: BuildEnvironment) -> set[str]:
    """The keys an unnest's elements are merged into: the expansion emits each
    element under that spelling too, so a WHERE reading the key reads it here
    rather than joining the key's own table beside the expansion."""
    if group.derivation != Derivation.UNNEST:
        return set()
    return {
        concept.address
        for address in group.output_concepts
        if (concept := environment.concepts.get(address)) is not None
    } - set(group.output_concepts)


def _required_final_contract(attrs: dict[str, GroupAttrs]) -> FinalAssemblyContract:
    contract = attrs[FINAL_NODE_ID].final_contract
    if contract is None:
        raise ValueError("FINAL contract missing; Stage 2 must declare final_contract")
    return contract


@dataclass
class _FinalCover:
    """The FINAL election, decided before the build loop over the planned
    `groups`: the concepts each contributor provides, and the columns owed on
    a contributor beyond its build: hosted over it (`projections`) or passed
    through it from an ancestor contributor (`passthroughs`)."""

    groups: list[str]
    per_group: dict[str, list[BuildConcept]]
    projections: dict[str, list[BuildConcept]]
    passthroughs: dict[str, list[BuildConcept]]
    rendered: dict[str, frozenset[str]] = field(default_factory=dict)

    def owed(self, gid: str) -> frozenset[str]:
        """What the election hosts on contributor `gid`."""
        return frozenset(
            c.address
            for c in self.per_group.get(gid, [])
            + self.projections.get(gid, [])
            + self.passthroughs.get(gid, [])
        )

    def holds(self, gid: str) -> frozenset[str]:
        """The columns contributor `gid` reaches the FINAL with: what it
        renders, and what the election owes on it."""
        owed = self.projections.get(gid, []) + self.passthroughs.get(gid, [])
        return self.rendered.get(gid, frozenset()) | {c.address for c in owed}


@dataclass(frozen=True)
class _FoldPlan:
    """The inline fold, decided before anything is built: the groups every
    reader computes inline, and the groups each aggregate reads in place of
    the inputs it alone computes inline."""

    inlined: set[str]
    aggregate_inputs: dict[str, list[str]]
    # what each group renders over the folded plan
    rendered: dict[str, frozenset[str]]

    def render(self, gids: Iterable[str]) -> set[str]:
        return set().union(*(self.rendered[gid] for gid in gids))


def _raise_if_unbuilt_group_owed(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    unbuilt: dict[str, list[BuildConcept]],
) -> None:
    """A group that built nothing may drop out only when it owes nothing: no
    WHERE atom, no reader but the FINAL, and every output another built group
    emits (a rowset boundary over a plain key a ROOT scan already carries).
    Skipping any other would silently lose its filter or its rows."""
    delivered = {
        address
        for node in built.values()
        for output in node.output_concepts
        for address in (output.address, *output.pseudonyms)
    }
    for gid, outputs in unbuilt.items():
        atoms = _atoms_at(attrs, gid)
        readers = sorted(_readers(group_graph, gid))
        missing = sorted({o.address for o in outputs} - delivered)
        if atoms or readers or missing:
            raise UnbuiltGroupException(
                f"Group {gid} ({attrs[gid].derivation}) could not be built, and "
                f"nothing else delivers what it owes: WHERE atoms "
                f"{[str(atom) for atom in atoms]}, readers {readers}, "
                f"outputs {missing}."
            )
