from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from trilogy.constants import DEFAULT_NAMESPACE, VIRTUAL_CONCEPT_PREFIX, logger
from trilogy.core import graph as gx
from trilogy.core.constants import SUBQUERY_NAMESPACE_PREFIX, rowset_alias_prefix
from trilogy.core.enums import (
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.exceptions import (
    DisconnectedConceptsException,
    UnresolvableQueryException,
)
from trilogy.core.graph_models import concept_to_node
from trilogy.core.models.build import (
    BuildAggregateWrapper,
    BuildConcept,
    BuildConceptArgs,
    BuildConditional,
    BuildDatasource,
    BuildFilterItem,
    BuildFunction,
    BuildGrain,
    BuildParenthetical,
    BuildRowsetItem,
    BuildRowsetLineage,
    BuildSubselectComparison,
    BuildWhereClause,
    get_concept_arguments,
    get_concept_row_arguments,
    rowsets_read_by,
)
from trilogy.core.models.build_environment import BuildEnvironment, EnvCache
from trilogy.core.models.datasource import Address
from trilogy.core.models.execute import QueryDatasource, UnnestJoin
from trilogy.core.processing.condition_utility import conditions_mutually_exclusive
from trilogy.core.processing.constants import ROOT_DERIVATIONS
from trilogy.core.processing.grain_utility import (
    _grain_coverage_addresses,
    concept_source_address,
    determined_past_nulls,
    padded_filters,
)
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    GroupRequiredResponse,
    equivalent_addresses,
)
from trilogy.core.union_find import find
from trilogy.utility import unique

if TYPE_CHECKING:
    from trilogy.core.graph_models import ReferenceGraph


def depth_to_prefix(depth: int) -> str:
    return "\t" * depth


NO_PUSHDOWN_DERIVATIONS: list[Derivation] = ROOT_DERIVATIONS + [
    Derivation.BASIC,
    Derivation.ROWSET,
    Derivation.UNNEST,
]


LOGGER_PREFIX = "[DISCOVERY LOOP]"

ROWSET_ISLAND_HUB_PREFIX = "rowset_island~"


def _feeds_only_existence(
    source: QueryDatasource | BuildDatasource, qds: QueryDatasource
) -> bool:
    """Whether `source` is a set the condition reads in a subselect (the check
    on its outputs is a proxy for that), or one a filtered column's own
    condition reads (`x ? k in (set)`): it supplies no column."""
    condition = qds.condition
    if condition is not None and any(
        c.address in block
        for c in source.output_concepts
        for block in condition.existence_arguments
    ):
        return True
    existence = qds.existence_source_map
    return any(source in sources for sources in existence.values()) and not any(
        source in sources
        for address, sources in qds.source_map.items()
        if address not in existence
    )


def calculate_effective_parent_grain(
    node: QueryDatasource | BuildDatasource,
) -> BuildGrain:
    # the union of all parent grains, minus joins that do not change grain
    if isinstance(node, QueryDatasource):
        if node.group_required:
            return node.grain
        grain = BuildGrain()
        qds = node
        if not qds.joins:
            base = qds.base_datasource
            if base is not None:
                return base.grain
            if not qds.datasources:
                # sourceless literal aggregate (count(1)/by *) = single global-scalar row
                return BuildGrain()
            # a set read only by a membership subselect is not the row stream
            rows = [x for x in qds.datasources if not _feeds_only_existence(x, qds)]
            return (rows or qds.datasources)[0].grain
        seen = set()
        for join in qds.joins:
            if isinstance(join, UnnestJoin):
                grain += BuildGrain(components={x.address for x in join.concepts})
                continue
            pairs = join.pairs or []
            for key in pairs:
                left = key.node
                logger.debug(f"adding left grain {left.grain} for join key {key.left}")
                grain += left.grain
                seen.add(left.name)
            keys = [key.right for key in pairs]
            join_grain = BuildGrain.from_concepts(keys)
            # a FULL/RIGHT keeps the right side's unmatched rows, so its grain
            # is part of the stream's even when the join is keyed on it
            if (
                join_grain == join.right.grain
                and join.join_type not in PADS_LEFT_JOIN_TYPES
            ):
                logger.debug(f"irrelevant right join {join}, does not change grain")
            else:
                logger.debug(
                    f"join changes grain, adding {join.right.grain} to {grain}"
                )
                grain += join.right.grain
            seen.add(join.right.name)
        for x in qds.datasources:
            # an unjoined source still contributes grain unless it is used only
            # in a subselect; the existence check is a proxy for that
            if x.name not in seen and not _feeds_only_existence(x, qds):
                logger.debug(f"adding unjoined grain {x.grain} for datasource {x.name}")
                grain += x.grain
        return grain
    else:
        return node.grain or BuildGrain()


@dataclass(frozen=True)
class _GroupCheck:
    """The grains one group-requirement check compares."""

    downstream_concepts: list[BuildConcept]
    parents: Sequence[QueryDatasource | BuildDatasource]
    environment: BuildEnvironment
    target_grain: BuildGrain
    comp_grain: BuildGrain
    padding: str

    @classmethod
    def of(
        cls,
        downstream_concepts: list[BuildConcept],
        parents: Sequence[QueryDatasource | BuildDatasource],
        environment: BuildEnvironment,
        depth: int,
    ) -> "_GroupCheck":
        comp_grain = BuildGrain()
        for source in parents:
            comp_grain += calculate_effective_parent_grain(source)
        return cls(
            downstream_concepts,
            parents,
            environment,
            BuildGrain.from_concepts(downstream_concepts, environment=environment),
            comp_grain,
            "\t" * depth,
        )

    def log(self, message: str) -> None:
        logger.info(f"{self.padding}{LOGGER_PREFIX} {message}")

    def unneeded(self, target: BuildGrain | None = None) -> GroupRequiredResponse:
        return GroupRequiredResponse(
            self.target_grain if target is None else target, self.comp_grain, False
        )


def _decided_by_grain(check: _GroupCheck) -> GroupRequiredResponse | None:
    target_grain, comp_grain = check.target_grain, check.comp_grain
    if comp_grain.abstract and not target_grain.abstract:
        check.log(
            "Group requirement check: upstream grain is abstract, cannot determine grouping requirement, assuming group required"
        )
        return GroupRequiredResponse(target_grain, comp_grain, True)
    if comp_grain.issubset(target_grain):
        check.log(
            f"Group requirement check:  {comp_grain}, target: {target_grain}, grain is subset of target, no group node required"
        )
        return check.unneeded()
    return None


def _target_coverage(check: _GroupCheck, padded: frozenset[str]) -> set[str]:
    # Expand target via concept-coverage so a MULTISELECT align identity
    # covers its source keys and a comp_grain carrying them does not look like
    # extra grain. An aggregate's by-keys are not covered: nothing anchors a
    # value of them to them, so an upstream at the by-grain is finer and a
    # regroup is required, whatever else the target holds
    # (`SelectGrain.by_keys_split_tuple`).
    target_coverage = _grain_coverage_addresses(
        check.target_grain,
        check.environment,
        include_aggregate_by_keys=False,
        padded=padded,
    )
    # A projected column is constant within its own output row, so it covers
    # itself and determines what it determines, whatever the target grain's
    # key-hierarchy fold dropped it for: `user.id` beside `id` after `users
    # LEFT items FULL products` folds under `id`, which the FULL pads.
    target_coverage.update(
        equivalent
        for concept in check.downstream_concepts
        for equivalent in concept.equivalent_addresses
    )
    return target_coverage


def _decided_by_coverage(
    check: _GroupCheck, padded: frozenset[str]
) -> GroupRequiredResponse | None:
    comp_grain = check.comp_grain
    target_coverage = _target_coverage(check, padded)
    if comp_grain.components.issubset(target_coverage):
        check.log(
            f"Group requirement check:  {comp_grain} covered by target coverage {target_coverage}, no group node required"
        )
        return check.unneeded()
    # FD closure: an upstream grain component the target functionally
    # determines is constant within each output row, so the rows are already
    # unique at the target grain, however many key hops away (cluster_id keyed
    # on tree_id AND the grid cells tree_id determines). Declared keys, grains
    # and datasource bindings only, never the domain graph: an authored scoped-join
    # equality (`subset join fut.period + 53 = agg.period`) merges its ends
    # into one ≡-class there, but it holds only on matched rows, and treating
    # it as an FD elides the re-aggregation and flips the join preserving.
    # A key the parent holds NULL on some row determines nothing there: after
    # `lines FULL JOIN returns`, `return_id` names the line on the returned
    # rows alone, and the unreturned lines under one NULL are not one row
    # (`select return_id, reason, pname` gave the product's two lines twice).
    nullable = equivalent_addresses(
        c for parent in check.parents for c in parent.nullable_concepts
    )
    if determined_past_nulls(
        check.environment, target_coverage, nullable, comp_grain.components
    ):
        check.log(
            f"Group requirement check: {comp_grain} functionally determined by target {check.target_grain}, no group node required"
        )
        return check.unneeded()
    return None


def _decided_by_unique_properties(
    check: _GroupCheck,
) -> GroupRequiredResponse | None:
    target_grain, comp_grain, environment = (
        check.target_grain,
        check.comp_grain,
        check.environment,
    )
    difference = [
        environment.concepts[c] for c in (comp_grain - target_grain).components
    ]
    check.log(
        f"Group requirement check: upstream grain: {comp_grain}, desired grain: {target_grain} from, difference {[x.address for x in difference]}"
    )
    for x in difference:
        check.log(f"Difference concept {x.address} purpose {x.purpose} keys {x.keys}")
    if not difference or not all(x.purpose == Purpose.KEY for x in difference):
        return None
    check.log("checking if downstream is unique properties of key")
    replaced_grain_raw: list[set[str]] = [
        (x.keys or set() if x.purpose == Purpose.UNIQUE_PROPERTY else {x.address})
        for x in check.downstream_concepts
        if x.address in target_grain.components
    ]
    replaced_grain = [item for sublist in replaced_grain_raw for item in sublist]
    unique_grain_comp = BuildGrain.from_concepts(
        replaced_grain, environment=environment
    )
    if comp_grain.issubset(unique_grain_comp):
        check.log("Group requirement check: skipped due to unique property validation")
        return check.unneeded()
    return None


def _decided_by_source_grain(
    check: _GroupCheck, padded: frozenset[str]
) -> GroupRequiredResponse | None:
    check.log("Checking for grain equivalence for filters and rowsets")
    environment = check.environment
    ngrain = []
    for con in check.target_grain.components:
        full = environment.concepts[con]
        ngrain.append(con if con in padded else concept_source_address(full))
    target_grain2 = BuildGrain.from_concepts(ngrain, environment=environment)
    if check.comp_grain.issubset(target_grain2):
        check.log(
            f"Group requirement check: {check.comp_grain}, {target_grain2}, pre rowset grain is subset of target, no group node required"
        )
        return check.unneeded(target_grain2)
    return None


def check_if_group_required(
    downstream_concepts: list[BuildConcept],
    parents: Sequence[QueryDatasource | BuildDatasource],
    environment: BuildEnvironment,
    depth: int = 0,
) -> GroupRequiredResponse:
    check = _GroupCheck.of(downstream_concepts, parents, environment, depth)
    decided = _decided_by_grain(check)
    if decided is not None:
        return decided
    padded = padded_filters(check.target_grain, parents, environment)
    decided = (
        _decided_by_coverage(check, padded)
        or _decided_by_unique_properties(check)
        or _decided_by_source_grain(check, padded)
    )
    if decided is not None:
        return decided
    check.log("Group requirement check: group required")
    return GroupRequiredResponse(
        target=check.target_grain, upstream=check.comp_grain, required=True
    )


def get_upstream_concepts(base: BuildConcept, nested: bool = False) -> set[str]:
    return _upstream_concepts(base, nested, {})


def _upstream_concepts(
    base: BuildConcept, nested: bool, cache: dict[int, set[str]]
) -> set[str]:
    # Lineage DAGs are diamond-shaped, so unmemoized recursion is exponential.
    # BuildConcepts are immutable during resolution, so the (nested=True) result
    # is memoized by identity for the lifetime of the top-level call.
    if nested:
        memoized = cache.get(id(base))
        if memoized is not None:
            return memoized
    upstream: set[str] = set()
    if nested:
        upstream.add(base.address)
    if base.lineage:
        for x in base.lineage.concept_arguments:
            upstream |= _upstream_concepts(x, True, cache)
    if nested:
        cache[id(base)] = upstream
    return upstream


def _crossjoinable(concept: BuildConcept) -> bool:
    """Single-row / constant / literal-derived concepts cross-join into any
    component, so they never cause a disconnection (mirrors
    calculate_graph_relevance; the literal-derived extension covers multi-row
    generated values like ``unnest([1,2])`` and derivations over them)."""
    return (
        concept.granularity == Granularity.SINGLE_ROW
        or concept.derivation == Derivation.CONSTANT
        or _literal_derived(concept)
    )


def _literal_derived(concept: BuildConcept, _seen: set[str] | None = None) -> bool:
    """Generated purely from literals, transitively: ``unnest([1,2])``, ``sum(1)``,
    a window over either. No datasource anywhere in the derivation means the value
    can be produced beside any component without a join (these plan as cross
    joins), so it must not count toward disconnection."""
    if concept.derivation == Derivation.CONSTANT:
        return True
    if concept.derivation == Derivation.ROOT or concept.lineage is None:
        return False
    seen = _seen if _seen is not None else set()
    if concept.address in seen:
        return True
    seen.add(concept.address)
    return all(
        _literal_derived(arg, seen)
        for arg in concept.concept_arguments
        if isinstance(arg, BuildConcept)
    )


def _first_component(concept: BuildConcept, comp_of: dict[str, int]) -> int | None:
    return next((comp_of[n] for n in _anchor_nodes(concept) if n in comp_of), None)


READ_THROUGH_DERIVATIONS = (
    Derivation.BASIC,
    Derivation.AGGREGATE,
    Derivation.WINDOW,
    Derivation.FILTER,
    Derivation.GROUP_TO,
)


def _existence_addresses(concept: BuildConcept) -> set[str]:
    """The set side of a membership (`k in <set>`): planned by its own feeder,
    it filters the left side and is never a row read."""
    lineage = concept.lineage
    if not isinstance(lineage, BuildConceptArgs):
        return set()
    return {c.address for group in lineage.existence_arguments for c in group}


def _graph_sources(concept: BuildConcept) -> list[BuildConcept]:
    """The inputs a derivation is read from, as `add_concept` wires them, less
    a membership's set side: a FILTER's condition args are not join inputs
    unless its content is grainless."""
    if isinstance(concept.lineage, BuildFilterItem):
        sources: Sequence[BuildConcept] = concept.lineage.content_concept_arguments
        if not any(
            s.derivation != Derivation.CONSTANT
            and s.granularity != Granularity.SINGLE_ROW
            for s in sources
        ):
            sources = list(concept.lineage.where.row_arguments)
    else:
        sources = concept.concept_arguments
    sets = _existence_addresses(concept)
    return [s for s in sources if isinstance(s, BuildConcept) and s.address not in sets]


def _reads_through(concept: BuildConcept, bound: set[str]) -> bool:
    """A derivation computed from its inputs and read from no datasource: its
    rows are wherever its inputs' are. A bound one is read from its binding."""
    return (
        concept.derivation in READ_THROUGH_DERIVATIONS
        and concept.lineage is not None
        and concept.address not in bound
    )


def _reading_anchors(
    concept: BuildConcept, grain_only: dict[str, set[str]], bound: set[str]
) -> list[BuildConcept]:
    """The concepts a derivation's rows are read from: what its lineage reaches
    below the derivations computed from their inputs (ROOT and bound concepts,
    rowset outputs, unnests...). A derivation is producible only where every
    one of them is, so its connectivity is theirs, never its own node's: a
    node whose inputs span components is a bridge nobody declared.
    Crossjoinable inputs and an aggregate's grain-only `by` keys are skipped,
    as their edges are."""
    if not _reads_through(concept, bound):
        return [concept]
    anchors: list[BuildConcept] = []
    seen: set[str] = {concept.address}
    stack = [concept]
    while stack:
        current = stack.pop()
        skipped = grain_only.get(current.address, set())
        for arg in _graph_sources(current):
            if arg.address in seen or arg.address in skipped or _crossjoinable(arg):
                continue
            seen.add(arg.address)
            if _reads_through(arg, bound):
                stack.append(arg)
            else:
                anchors.append(arg)
    return anchors or [concept]


def _anchor_nodes(concept: BuildConcept) -> list[str]:
    """Reference-graph nodes that tie a concept into the model graph: its own
    node, its default-grain node, and its direct source args' default-grain
    nodes (derived concepts may not carry their own node, but their sources do).
    """
    nodes = [
        concept_to_node(concept),
        concept_to_node(concept.with_default_grain()),
    ]
    for arg in concept.concept_arguments:
        if isinstance(arg, BuildConcept):
            nodes.append(concept_to_node(arg.with_default_grain()))
    return nodes


_GRAIN_ONLY_CACHE: EnvCache[dict[str, set[str]]] = EnvCache()


def _aggregate_grain_only_parents(
    environment: BuildEnvironment,
) -> dict[str, set[str]]:
    """Map each aggregate concept address -> the addresses of its grain-only
    ``by`` keys: grain components that are NOT functional inputs of the measure.

    An aggregate can be regrouped to any grain, so an edge from it to its ``by``
    key is not a join relationship and must not bridge otherwise-unconnected
    components. ``add_concept`` adds a graph edge for every ``concept_argument``,
    and an aggregate's ``concept_arguments`` include its ``by`` keys, so
    ``sum(a.measure) by b.key`` would otherwise connect the separate ``a`` and
    ``b`` subgraphs. Mirrors the "aggregate up to an arbitrary grain can be
    joined in later" rule in ``calculate_graph_relevance``.
    """
    # Callers only read the map.
    cached = _GRAIN_ONLY_CACHE.lookup(environment)
    if cached is not None:
        return cached
    return _GRAIN_ONLY_CACHE.store(
        environment, _compute_grain_only_parents(environment)
    )


def _compute_grain_only_parents(
    environment: BuildEnvironment,
) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    for c in environment.concepts.values():
        if not isinstance(c, BuildConcept):
            continue
        if c.derivation != Derivation.AGGREGATE or not c.grain.components:
            continue
        if isinstance(c.lineage, BuildAggregateWrapper):
            measure = c.lineage.function.concept_arguments
        elif c.lineage is not None:
            measure = c.lineage.concept_arguments
        else:
            measure = []
        measure_addrs = {a.address for a in measure if isinstance(a, BuildConcept)}
        if not measure_addrs:
            # Literal measure (sum(1), count(1)): the grain keys ARE the row
            # demand, so those edges are real join relationships.
            continue
        grain_only = set(c.grain.components) - measure_addrs
        if grain_only:
            out[c.address] = grain_only
    return out


def island_rowsets_for_connectivity(
    g: "ReferenceGraph", cg, grain_only: dict[str, set[str]] | None = None
) -> None:
    """Apply the islanding invariant to the undirected connectivity copy ``cg``.

    A rowset is a materialized result: from outside, only its declared outputs
    are reachable, never the base concepts behind its select. The raw graph
    links those internals, so a shared base looks like a phantom bridge to
    another rowset (masking a genuine scoped-join disconnection).

    Severs every edge crossing a rowset boundary, then re-welds (a) each
    rowset's own outputs through its OWN hub, (b) external downstream
    consumers of a declared output, and (c) outputs related across rowsets by
    a scoped-join pseudonym."""
    members_by_rowset: dict[str, list[str]] = {}
    nodes_by_address: dict[str, list[str]] = {}
    rowset_nodes: set[str] = set()
    for node, concept in g.concepts.items():
        if concept.derivation != Derivation.ROWSET:
            continue
        rowset_nodes.add(node)
        nodes_by_address.setdefault(concept.address, []).append(node)
        if isinstance(concept.lineage, BuildRowsetItem):
            members_by_rowset.setdefault(concept.lineage.rowset.name, []).append(node)

    if not rowset_nodes:
        return

    island = rowset_nodes | {
        n for n in cg.nodes if isinstance(n, str) and n.startswith("rowset~")
    }
    cg.remove_edges_from(
        [(u, v) for u, v in cg.edges if (u in island) != (v in island)]
    )

    for name, members in members_by_rowset.items():
        hub = f"{ROWSET_ISLAND_HUB_PREFIX}{name}"
        cg.add_node(hub)
        cg.add_edges_from((hub, m) for m in members if m in cg)
        _weld_rowset_consumers(g, cg, hub, members, island, grain_only or {})

    for node in rowset_nodes:
        concept = g.concepts[node]
        for pseudonym in concept.pseudonyms:
            if pseudonym == concept.address:
                continue
            for other in nodes_by_address.get(pseudonym, []):
                if node in cg and other in cg:
                    cg.add_edge(node, other)


def _weld_rowset_consumers(
    g: "ReferenceGraph",
    cg,
    hub: str,
    members: list[str],
    island: set[str],
    grain_only: dict[str, set[str]],
) -> None:
    """Re-weld through the hub what a rowset's outputs reach downstream: the
    pseudonyms a declared join gave them, and the derivations read off this
    rowset alone (`rs.n * 2`, and derivations over those). A derivation that
    also reads another rowset or a base concept is a join nobody declared, so
    its input edges are severed on every side and it bridges nothing; the gate
    judges it by its inputs (`_reading_anchors`). Only upstream navigation into
    the rowset's base concepts stays severed. A consumer that merely groups
    `by` an output (grain-only parent) is skipped: that edge would bridge
    unrelated models through an aggregate's grouping key, the same bridge
    `_aggregate_grain_only_parents` drops."""
    owned = set(members)
    frontier = list(members)
    while frontier:
        reached: list[str] = []
        for member in frontier:
            member_address = g.concepts[member].address
            for consumer in g.successors(member):
                if consumer in island or consumer not in cg or consumer in owned:
                    continue
                consumer_concept = g.concepts.get(consumer)
                if consumer_concept is None or (member, consumer) in g.pseudonyms:
                    cg.add_edge(hub, consumer)
                    continue
                if member_address in grain_only.get(consumer_concept.address, set()):
                    continue
                inputs = _graph_inputs(g, consumer, grain_only)
                if all(node in owned for node in inputs):
                    cg.add_edge(hub, consumer)
                    owned.add(consumer)
                    reached.append(consumer)
                else:
                    cg.remove_edges_from(
                        [
                            (consumer, node)
                            for node in inputs
                            if cg.has_edge(consumer, node)
                        ]
                    )
        frontier = reached


def _graph_inputs(
    g: "ReferenceGraph", node: str, grain_only: dict[str, set[str]]
) -> list[str]:
    """The concept nodes a derivation node is read from: its predecessors less
    its pseudonyms (a relation, not a read), crossjoinable inputs, its
    grain-only `by` keys and a membership's set side."""
    concept = g.concepts[node]
    skipped = grain_only.get(concept.address, set()) | _existence_addresses(concept)
    return [
        source
        for source in g.predecessors(node)
        if source in g.concepts
        and (source, node) not in g.pseudonyms
        and not _crossjoinable(g.concepts[source])
        and g.concepts[source].address not in skipped
    ]


def _bound_addresses(g: "ReferenceGraph") -> set[str]:
    """Addresses of the concept nodes adjacent to a datasource node, read off
    the datasource nodes rather than every concept's neighbourhood."""
    concepts = g.concepts
    out: set[str] = set()
    for ds in g.datasources:
        for node in (*g.successors(ds), *g.predecessors(ds)):
            concept = concepts.get(node)
            if concept is not None:
                out.add(concept.address)
    return out


def _detach_bridging_derivations(
    g: "ReferenceGraph", cg, grain_only: dict[str, set[str]], bound: set[str]
) -> None:
    """A derivation no datasource binds is producible only where every input
    is, so its node relates nothing: `av + bv` over two unrelated models joined
    them through its own node. Its input edges are dropped, then restored only
    once its inputs sit in one component (a benign chain re-attaches layer by
    layer; a bridge stays loose, and the gate reads it by its anchors)."""
    detached: dict[str, list[str]] = {}
    for node, concept in g.concepts.items():
        if node not in cg or not _reads_through(concept, bound):
            continue
        # a membership's set side relates nothing: severed for good
        sets = _existence_addresses(concept)
        cg.remove_edges_from(
            [
                (node, source)
                for source in g.predecessors(node)
                if source in g.concepts
                and g.concepts[source].address in sets
                and cg.has_edge(node, source)
            ]
        )
        inputs = [i for i in _graph_inputs(g, node, grain_only) if cg.has_edge(node, i)]
        if inputs:
            cg.remove_edges_from([(node, i) for i in inputs])
            detached[node] = inputs
    if not detached:
        return
    component: dict[str, int] = {}
    for i, members in enumerate(gx.connected_components(cg)):
        for member in members:
            component[member] = i
    parent = {i: i for i in set(component.values())}
    restored = True
    while detached and restored:
        restored = False
        for node, inputs in list(detached.items()):
            roots = {find(parent, component[i]) for i in inputs if i in component}
            if len(roots) != 1:
                continue
            parent[find(parent, component[node])] = roots.pop()
            cg.add_edges_from([(node, i) for i in inputs])
            del detached[node]
            restored = True


def _component_map(
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    excluded_addresses: frozenset[str] = frozenset(),
    grain_only: dict[str, set[str]] | None = None,
    bound: set[str] | None = None,
) -> "tuple[dict[str, int], ReferenceGraph]":
    """Build the connectivity map node -> weakly-connected-component id, dropping
    aggregate grain-only edges and islanding rowsets first. Shared by
    ``disconnected_components`` and the connected-equivalent suggestion path so both
    judge reachability identically. Returns the map and the graph it was built on.

    ``excluded_addresses`` are treated as absent for reachability only. A nested
    select must not reach connectivity through the outputs of the construct it
    is the body of (`yr -> rs.yr -> rowset~rs -> rs.oname -> oname` makes two
    unrelated models look joined). Dropped from the undirected COPY only:
    surviving concepts still name these addresses as pseudonyms, so narrowing
    the environment is not an option."""
    if grain_only is None:
        grain_only = _aggregate_grain_only_parents(environment)

    # undirected copy, so edges can be dropped without mutating the shared graph
    cg = g.to_undirected()
    if grain_only:
        for node, concept in g.concepts.items():
            keys = grain_only.get(concept.address)
            if not keys or node not in cg:
                continue
            for neighbor in list(gx.neighbors(cg, node)):
                neighbor_concept = g.concepts.get(neighbor)
                if neighbor_concept is not None and neighbor_concept.address in keys:
                    cg.remove_edge(node, neighbor)

    island_rowsets_for_connectivity(g, cg, grain_only)
    _detach_bridging_derivations(
        g, cg, grain_only, bound if bound is not None else _bound_addresses(g)
    )

    if excluded_addresses:
        for node, concept in g.concepts.items():
            if concept.address in excluded_addresses and node in cg:
                cg.remove_node(node)

    comp_of: dict[str, int] = {}
    for i, component in enumerate(gx.connected_components(cg)):
        for node in component:
            comp_of[node] = i
    return comp_of, g


def connectivity_map(
    environment: BuildEnvironment, g: "ReferenceGraph"
) -> dict[str, int]:
    """`_component_map` over `g` with nothing excluded, for callers running
    several gates over one graph."""
    return _component_map(environment, g)[0]


def disconnected_components(
    environment: BuildEnvironment,
    concepts: list[BuildConcept],
    g: "ReferenceGraph",
    excluded_addresses: frozenset[str] = frozenset(),
    grain_only: dict[str, set[str]] | None = None,
    bound: set[str] | None = None,
    comp_of: dict[str, int] | None = None,
) -> list[list[BuildConcept]]:
    """Partition concepts by true join reachability: two concepts share a group
    iff their reference-graph nodes are in the same weakly-connected component.
    More than one group means a genuinely unconnected set, a missing join or
    merge rather than a grain conflict.

    Pass the resolution's graph as ``g`` to reuse it; otherwise one is built
    from ``environment``. Crossjoinable (single-row/constant) concepts are
    skipped. Aggregate grain-only ``by`` edges are dropped first (see
    ``_aggregate_grain_only_parents``).

    Rowsets are islanded (``island_rowsets_for_connectivity``): a base concept
    reachable only by navigating into a rowset's derivation is not a join
    path; a rowset pairs with one only through a declared relation.

    A derivation sits with the concepts it reads (``_reading_anchors``); one
    whose reads span components also lists those reads, the pairing no
    declared relation connects.

    See ``_component_map`` for ``excluded_addresses``.
    """
    if grain_only is None:
        grain_only = _aggregate_grain_only_parents(environment)
    if bound is None:
        bound = _bound_addresses(g)
    if comp_of is None:
        comp_of, g = _component_map(
            environment, g, excluded_addresses, grain_only, bound
        )

    # concept -> the component id it resolves into; a concept whose nodes are
    # absent from the graph gets a synthetic per-address component so it surfaces
    # rather than silently vanishing.
    buckets: dict[object, list[BuildConcept]] = {}
    placed: set[str] = set()
    for concept in concepts:
        if _crossjoinable(concept) or concept.address in placed:
            continue
        anchors = _reading_anchors(concept, grain_only, bound)
        cids: list[int | str] = []
        for anchor in anchors:
            cid: int | None = _first_component(anchor, comp_of)
            cids.append(f"orphan::{anchor.address}" if cid is None else cid)
        buckets.setdefault(cids[0], []).append(concept)
        placed.add(concept.address)
        if len(set(cids)) == 1:
            continue
        for anchor, bucket in zip(anchors, cids):
            if anchor.address not in placed:
                buckets.setdefault(bucket, []).append(anchor)
                placed.add(anchor.address)

    groups = [sorted(grp, key=lambda c: c.address) for grp in buckets.values()]
    return sorted(groups, key=lambda grp: min(c.address for c in grp))


def _scalar_rooted(concept: BuildConcept, _seen: set[str] | None = None) -> bool:
    """Every leaf is a literal or a grain-() root (`property <*>.x`): one row
    whatever a WHERE selects. ``sum(amount)`` is single-row but reads amount's
    rows, so it is not."""
    if concept.derivation == Derivation.ROOT or concept.lineage is None:
        return concept.granularity == Granularity.SINGLE_ROW
    seen = _seen if _seen is not None else set()
    if concept.address in seen:
        return True
    seen.add(concept.address)
    return all(
        _scalar_rooted(arg, seen)
        for arg in concept.concept_arguments
        if isinstance(arg, BuildConcept)
    )


def _output_is_rootless(outputs: list[BuildConcept]) -> bool:
    """Every output has no datasource dependency: a constant, a single-row scalar,
    or a value generated purely from literals (lineage but no concept arguments,
    e.g. ``unnest([1,2,3,4])``). Such an output cannot correlate with any
    datasource, so a disconnected WHERE on a real model can only be an EXISTS gate."""
    if not outputs:
        return False
    return all(
        c.granularity == Granularity.SINGLE_ROW
        or c.derivation == Derivation.CONSTANT
        or (
            c.lineage is not None
            and c.derivation != Derivation.ROOT
            and not c.concept_arguments
        )
        for c in outputs
    )


def _rowset_handles_read_by_scalars(
    outputs: list[BuildConcept],
) -> list[BuildConcept]:
    """Multi-row rowset handles a single-row output aggregates over.

    ``disconnected_components`` skips a scalar as freely crossjoinable, which
    holds with no WHERE. With one, `sum(rs.amt) where cat = 'a'` has a row
    population to define, and it is the handle's rows: the WHERE must reach
    THEM. Walk the scalar's lineage down to the first multi-row concept; a
    handle found there is what the output anchors on. A single-row handle (a
    scalar rowset) is a keyless join and stays skipped."""
    found: dict[str, BuildConcept] = {}
    for output in outputs:
        if not _crossjoinable(output) or output.derivation == Derivation.ROWSET:
            continue
        stack = list(output.concept_arguments)
        seen: set[str] = set()
        while stack:
            arg = stack.pop()
            if arg.address in seen:
                continue
            seen.add(arg.address)
            if arg.derivation == Derivation.ROWSET:
                if not _crossjoinable(arg):
                    found.setdefault(arg.address, arg)
                continue
            if _crossjoinable(arg):
                stack.extend(arg.concept_arguments)
    return list(found.values())


def _rowset_grain_keys(
    outputs: list[BuildConcept], grain_only: dict[str, set[str]]
) -> list[BuildConcept]:
    """Rowset handles an output aggregate is grouped `by` without reading them
    (`sum(x) by rs.key`). A grain-only key is no join edge, but grouping by a
    rowset's rows pairs them with the measure's, and that pairing needs a
    declared join."""
    found: dict[str, BuildConcept] = {}
    stack = list(outputs)
    seen: set[str] = set()
    while stack:
        concept = stack.pop()
        if concept.address in seen or concept.derivation == Derivation.ROWSET:
            continue
        seen.add(concept.address)
        keys = grain_only.get(concept.address, set())
        for arg in concept.concept_arguments:
            if arg.address in keys and arg.derivation == Derivation.ROWSET:
                found.setdefault(arg.address, arg)
            elif arg.derivation in READ_THROUGH_DERIVATIONS:
                stack.append(arg)
    return list(found.values())


def _ranked_pairs(
    pairs: list[tuple[BuildConcept, BuildConcept]],
    determining: frozenset[str] | set[str] = frozenset(),
) -> list[tuple[BuildConcept, BuildConcept]]:
    """Keys before other outputs, and among keys the ones in ``determining``
    (the other side's addresses and the keys they hang off) first: a key that
    determines `state` is the join, not a sibling key of its fact."""
    keyed = [p for p in pairs if p[1].purpose == Purpose.KEY]
    direct = [p for p in keyed if p[1].address in determining]
    return sorted(direct or keyed or pairs, key=lambda p: p[1].address)


def body_minted(concept: BuildConcept, rowset_name: str) -> bool:
    return concept.name.startswith(rowset_alias_prefix(rowset_name))


def _spell_subset_join(left: BuildConcept, right: BuildConcept) -> str:
    # a renamed body column (`oid as k`) is spelled at its source, not the
    # mangled alias the body minted for it
    return (
        f"`subset join {_strip_default_namespace(_alias_source(left).address)} = "
        f"{_strip_default_namespace(_alias_source(right).address)}`"
    )


def rowset_relation_hints(
    subgraphs: list[list[BuildConcept]],
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    excluded_addresses: frozenset[str] = frozenset(),
) -> list[str]:
    """The declared relations that would connect a rowset read in one subgraph
    to another subgraph: `subset join <handle> = <content>` for each output
    of the rowset whose body content lands in the other subgraph's component,
    or `subset join <their handle> = <our handle>` where a rowset read there
    wraps the same body concept. The islanding the split was judged under
    severs exactly these, so a hit is the join the author left implicit. Keys
    are listed before other outputs."""
    comp_of, _ = _component_map(environment, g, excluded_addresses)
    outputs_by_rowset = _joinable_rowset_outputs(environment)
    hints: list[str] = []
    sibling_hints: list[str] = []
    read_by_group = [rowsets_read_by(group) for group in subgraphs]
    for index, group in enumerate(subgraphs):
        if not read_by_group[index]:
            continue
        for other_index, other in enumerate(subgraphs):
            if other is group:
                continue
            others = {
                comp
                for comp in (_first_component(c, comp_of) for c in other)
                if comp is not None
            }
            determining = {c.address for c in other} | {
                key for c in other for key in (c.keys or ())
            }
            for name in sorted(read_by_group[index]):
                outputs = outputs_by_rowset.get(name, [])
                to_base = [
                    (output, content)
                    for output, content in outputs
                    if _first_component(content, comp_of) in others
                ]
                for output, content in _ranked_pairs(to_base, determining):
                    if (hint := _spell_subset_join(output, content)) not in hints:
                        hints.append(hint)
                if other_index < index:
                    continue
                for sibling in sorted(read_by_group[other_index] - {name}):
                    for hint in _sibling_hints(
                        outputs, outputs_by_rowset.get(sibling, [])
                    ):
                        if hint not in sibling_hints:
                            sibling_hints.append(hint)
    return hints + sibling_hints


def _joinable_rowset_outputs(
    environment: BuildEnvironment,
) -> dict[str, list[tuple[BuildConcept, BuildConcept]]]:
    """Rowset name -> (handle, body content) for each output a join can name:
    a body-minted derivation (`avg(price) as avg_price`) has no name outside
    the body."""
    out: dict[str, list[tuple[BuildConcept, BuildConcept]]] = {}
    for concept in environment.concepts.values():
        lineage = concept.lineage
        if (
            isinstance(lineage, BuildRowsetItem)
            and isinstance(lineage.content, BuildConcept)
            and not _crossjoinable(lineage.content)
            and not body_minted(_alias_source(lineage.content), lineage.rowset.name)
        ):
            out.setdefault(lineage.rowset.name, []).append((concept, lineage.content))
    return out


def _sibling_hints(
    ours: list[tuple[BuildConcept, BuildConcept]],
    theirs: list[tuple[BuildConcept, BuildConcept]],
) -> list[str]:
    """`subset join` spellings pairing a sibling rowset's handles with ours
    where both wrap the same body concept."""
    by_content = {content.address: output for output, content in theirs}
    shared = [
        (by_content[content.address], output)
        for output, content in ours
        if content.address in by_content
    ]
    return [_spell_subset_join(their, our) for their, our in _ranked_pairs(shared)]


def _is_global_aggregate_gate(
    group: list[BuildConcept], output_addresses: set[str]
) -> bool:
    """True when a disconnected subgraph is a pure WHERE aggregate gate rather
    than a missing join: every member is an aggregate row-arg (not an output).
    The planner bridges such a gate via its grain and cross-joins the constant
    outputs. A disconnected raw-column arg implies a row-level correlation
    that genuinely needs a join, so it is NOT a gate and must still raise."""
    return all(
        c.address not in output_addresses and c.derivation == Derivation.AGGREGATE
        for c in group
    )


def _collect_subselect_comparisons(node: object) -> list[BuildSubselectComparison]:
    if isinstance(node, BuildSubselectComparison):
        return [node]
    if isinstance(node, BuildConditional):
        return _collect_subselect_comparisons(
            node.left
        ) + _collect_subselect_comparisons(node.right)
    if isinstance(node, BuildParenthetical):
        return _collect_subselect_comparisons(node.content)
    return []


def membership_span_note(
    conditions: "BuildWhereClause | None",
    subgraphs: list[list[BuildConcept]],
    environment: BuildEnvironment,
    g: "ReferenceGraph",
) -> str | None:
    """Name membership/existence predicates in the WHERE whose left side sits in
    one reported subgraph while the right side derives from another. A
    membership semi-join only filters its left side and never relates the two
    sides for outputs or grouping; its right-side concepts plan as a separate
    island and would otherwise be absent from the reported components."""
    if conditions is None or len(subgraphs) < 2:
        return None
    comparisons = _collect_subselect_comparisons(conditions.conditional)
    if not comparisons:
        return None
    comp_of, _ = _component_map(environment, g)

    # mirror disconnected_components: a subgraph member's component is its FIRST
    # mapped anchor (an aggregate's later anchors reach into its `by` keys'
    # components and would over-claim)
    subgraph_of_component: dict[int, int] = {}
    for idx, group in enumerate(subgraphs):
        for concept in group:
            comp = _first_component(concept, comp_of)
            if comp is not None:
                subgraph_of_component.setdefault(comp, idx)

    def subgraph_ids(concepts: list[BuildConcept]) -> set[int]:
        # operands consider ALL anchors: an islanded rowset concept's own node
        # sits in its island, but its source args tie back to a real model
        ids = set()
        for concept in concepts:
            for node in _anchor_nodes(concept):
                cid = comp_of.get(node)
                if cid is not None and cid in subgraph_of_component:
                    ids.add(subgraph_of_component[cid])
        return ids

    notes = []
    for comparison in comparisons:
        left = get_concept_row_arguments(comparison.left)
        right = get_concept_arguments(comparison.right)
        spans = subgraph_ids(left) | subgraph_ids(right)
        if len(spans) < 2:
            continue
        render_left = ", ".join(_strip_default_namespace(c.address) for c in left)
        render_right = ", ".join(_strip_default_namespace(c.address) for c in right)
        notes.append(f"`({render_left}) {comparison.operator.value} ({render_right})`")
    if not notes:
        return None
    rendered = "; ".join(notes)
    return (
        f"Note: the membership predicate(s) {rendered} span these subgraphs, but "
        "membership only filters rows on its left side, it does not join the two "
        "sides, so it cannot relate them for outputs or grouping. To combine "
        "values from both sides, author a query-scoped join or a merge on shared "
        "keys."
    )


def _rowset_join_advice(
    hints: list[str],
    scope: "BuildRowsetLineage | None",
    conditions: "BuildWhereClause | None",
    subgraphs: list[list[BuildConcept]],
) -> str:
    """Where the declared join goes: on this select when it is the statement,
    inside the body when the select is a rowset's or a membership subquery's.
    An inline `(select ...)` is one row by construct, so a base concept its
    WHERE reads is a correlation, which no join inside it expresses."""
    joins = ", ".join(hints)
    if scope is not None and scope.scalar and conditions is not None:
        read = {c.address for c in conditions.row_arguments}
        correlated = sorted(
            _strip_default_namespace(c.address)
            for group in subgraphs
            if not rowsets_read_by(group)
            for c in group
            if c.address in read
        )
        if correlated:
            named = ", ".join(f"`{a}`" for a in correlated)
            return (
                f"\nAn inline `(select ...)` is a single row and cannot read {named} "
                "from the enclosing query (a correlated subquery is not supported). "
                "Read the rowset's outputs in the enclosing select instead and "
                f"relate them there with a declared join (e.g. {joins})."
            )
    if scope is None:
        where = "declare it on this select"
    elif scope.name.startswith(SUBQUERY_NAMESPACE_PREFIX):
        where = "declare it inside the subquery, right after its select list"
    else:
        where = (
            f"declare it inside the body of `{scope.name}`, right after its select list"
        )
    return (
        "\nA rowset's outputs relate to other concepts only through a declared "
        f"join; to pair them on the rowset's key, {where} (e.g. {joins}), or "
        "project the concept inside the rowset and reference it through the handle."
    )


def raise_if_disconnected_for(
    outputs: list[BuildConcept],
    conditions: "BuildWhereClause | None",
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    line_number: int | None = None,
    excluded_addresses: frozenset[str] = frozenset(),
    scope: "BuildRowsetLineage | None" = None,
    comp_of: dict[str, int] | None = None,
) -> None:
    """Connectivity gate for a select's required concepts (outputs plus WHERE
    row args): raise the typed subgraph error when they span unconnected
    reference-graph components. Crossjoinable concepts are skipped by
    ``disconnected_components``. A disconnected subgraph consisting solely of
    aggregate WHERE row-args is a global filter gate, not a missing join, and
    is dropped before counting (``_is_global_aggregate_gate``). Shared by the
    top-level select and nested rowset inner selects so the diagnostic is
    identical; ``scope`` is the rowset whose body this select is, if any."""
    concepts = list(outputs)
    output_addresses = {c.address for c in concepts}
    outputs_rootless = _output_is_rootless(outputs)
    if conditions:
        concepts += [
            c for c in conditions.row_arguments if c.address not in output_addresses
        ]
        # a WHERE gives a scalar's rows a population to define: a scalar over
        # a rowset handle anchors on the handle, and is not an EXISTS gate
        if any(not _crossjoinable(c) for c in concepts):
            handles = _rowset_handles_read_by_scalars(outputs)
            if handles:
                outputs_rootless = False
                output_addresses |= {c.address for c in handles}
                concepts = unique(concepts + handles, "address")
    grain_only = _aggregate_grain_only_parents(environment)
    bound = _bound_addresses(g)
    grain_keys = _rowset_grain_keys(outputs, grain_only)
    output_addresses |= {c.address for c in grain_keys}
    concepts = unique(concepts + grain_keys, "address")
    subgraphs = disconnected_components(
        environment,
        concepts,
        g,
        excluded_addresses=excluded_addresses,
        grain_only=grain_only,
        bound=bound,
        comp_of=comp_of,
    )
    # what an output reads is the output's own demand, never a WHERE gate
    required = output_addresses | {
        anchor.address
        for output in outputs
        for anchor in _reading_anchors(output, grain_only, bound)
    }
    subgraphs = [
        grp
        for grp in subgraphs
        if not _is_global_aggregate_gate(grp, required)
        and not (outputs_rootless and all(c.address not in required for c in grp))
    ]
    if len(subgraphs) > 1:
        message = format_disconnected_subgraphs_error(
            subgraphs, environment, g, line_number, excluded_addresses
        )
        note = membership_span_note(conditions, subgraphs, environment, g)
        if note:
            message = f"{message}\n{note}"
        hints = rowset_relation_hints(subgraphs, environment, g, excluded_addresses)
        if hints:
            message += _rowset_join_advice(hints, scope, conditions, subgraphs)
        raise DisconnectedConceptsException(
            message,
            subgraphs=[[c.address for c in group] for group in subgraphs],
        )


def _physical_tables_by_concept(
    datasources: Sequence[BuildDatasource],
) -> dict[str, frozenset[str]]:
    """Concept address -> the physical locations of the datasources binding it.
    Two imports of one model under different aliases bind the same table."""
    out: dict[str, set[str]] = {}
    for ds in datasources:
        location = (
            ds.address.location if isinstance(ds.address, Address) else ds.address
        )
        for column in ds.columns:
            out.setdefault(column.concept.address, set()).add(location)
    return {k: frozenset(v) for k, v in out.items()}


def connected_equivalent_suggestions(
    environment: BuildEnvironment,
    subgraphs: list[list[BuildConcept]],
    g: "ReferenceGraph",
    excluded_addresses: frozenset[str] = frozenset(),
) -> list[tuple[str, str]]:
    """Detect the separate-import mistake: a model imported a second time as a
    disconnected copy, so concepts like ``date.year`` split off from a measure that
    already reaches them via a chainable import (``all_sales.date.year``).

    Steer toward the largest subgraph (the connected target). For each concept in a
    smaller, stranded subgraph, look for an environment concept whose address is the
    stranded path under one extra namespace prefix AND that lands in the target's
    connected component; shortest such prefix wins. Returns
    ``(stranded_address, connected_address)`` pairs, or ``[]`` when no twin exists
    (the caller then falls back to the generic join/merge hint). Reachability is
    judged with ``_component_map`` under the same ``excluded_addresses`` as
    the split, so it matches ``disconnected_components``."""
    comp_of, g = _component_map(environment, g, excluded_addresses)

    tables = _physical_tables_by_concept(g.scope.datasources)

    def twin_of(concept: BuildConcept, target_comps: set[int]) -> str | None:
        # A select alias (`claim.claim_number as company_claim_number`) is
        # its own concept; the twin is searched for the concept it names.
        source = _alias_source(concept)
        stranded = source.address
        if VIRTUAL_CONCEPT_PREFIX in stranded:
            return None
        suffix = "." + stranded.removeprefix(f"{DEFAULT_NAMESPACE}.")
        stranded_tables = tables.get(stranded, frozenset())
        depth = stranded.count(".")
        best: str | None = None
        for candidate in environment.concepts.values():
            addr = candidate.address
            if addr == stranded or addr in excluded_addresses:
                continue
            if VIRTUAL_CONCEPT_PREFIX in addr:
                continue
            # a rowset handle names a materialized result, not an import path
            if candidate.derivation == Derivation.ROWSET:
                continue
            # The twin is the same path one namespace deeper (same alias
            # both times), or - when the aliases differ (`import policy as
            # p` vs the fact's nested `Policy`) - the same column of the
            # same physical table, still reached through another import
            # (deeper). A second top-level import of the same fact
            # (`import store_sales as store_returns`) is a deliberate
            # self-pair, not a copy to chain through.
            if not addr.endswith(suffix) and not (
                candidate.name == source.name
                and addr.count(".") > depth
                and stranded_tables & tables.get(addr, frozenset())
            ):
                continue
            if _first_component(candidate, comp_of) not in target_comps:
                continue
            if best is None or len(addr) < len(best):
                best = addr
        return best

    # Largest subgraph first, but a tie (two singletons) says nothing about
    # which side is the connected one: try each until a twin turns up.
    for target in sorted(subgraphs, key=len, reverse=True):
        target_comps = {
            comp
            for comp in (_first_component(c, comp_of) for c in target)
            if comp is not None
        }
        if not target_comps:
            continue
        suggestions: list[tuple[str, str]] = []
        for group in subgraphs:
            if group is target:
                continue
            for concept in group:
                best = twin_of(concept, target_comps)
                if best is not None:
                    suggestions.append((_describe_stranded(concept), best))
        if suggestions:
            return suggestions
    return []


def _alias_source(concept: BuildConcept) -> BuildConcept:
    """The concept a select alias names, or the concept itself."""
    seen = {concept.address}
    while (
        isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.ALIAS
        and len(concept.lineage.concept_arguments) == 1
        and concept.lineage.concept_arguments[0].address not in seen
    ):
        concept = concept.lineage.concept_arguments[0]
        seen.add(concept.address)
    return concept


def _describe_stranded(concept: BuildConcept) -> str:
    source = _alias_source(concept)
    shown = f"`{_strip_default_namespace(source.address)}`"
    if source is concept:
        return shown
    return f"{shown} (as `{_strip_default_namespace(concept.address)}`)"


def _strip_default_namespace(addr: str) -> str:
    # default namespace is implicit; keep other namespaces qualified
    default_prefix = f"{DEFAULT_NAMESPACE}."
    return addr.removeprefix(default_prefix)


def format_disconnected_subgraphs_error(
    subgraphs: list[list[BuildConcept]],
    environment: BuildEnvironment | None = None,
    g: "ReferenceGraph | None" = None,
    line_number: int | None = None,
    excluded_addresses: frozenset[str] = frozenset(),
) -> str:
    def label(concept: BuildConcept) -> str:
        # name the model path behind a select alias, which is what the
        # reader has to re-route
        source = _alias_source(concept)
        shown = _strip_default_namespace(concept.address)
        if source is concept:
            return shown
        return f"{shown} (= {_strip_default_namespace(source.address)})"

    def render(group: list[BuildConcept]) -> str:
        labels = sorted(label(c) for c in group)
        # drop internal _virt_* scaffolding, but keep raw if that empties a group
        cleaned = [a for a in labels if VIRTUAL_CONCEPT_PREFIX not in a]
        return "{" + ", ".join(cleaned or labels) + "}"

    rendered = "; ".join(render(group) for group in subgraphs)
    location = f" (statement at line {line_number})" if line_number else ""
    head = (
        "Discovery error: cannot merge all concepts into one connected query"
        f"{location}. The requested concepts split into {len(subgraphs)} "
        f"disconnected subgraphs: {rendered}."
    )

    suggestions = (
        connected_equivalent_suggestions(environment, subgraphs, g, excluded_addresses)
        if environment is not None and g is not None
        else []
    )
    if suggestions:
        lines = "\n".join(
            f"  - {disc} is disconnected, did you mean `{conn}`? "
            "(connected to the other concepts)"
            for disc, conn in suggestions
        )
        example = suggestions[0][1]
        return (
            f"{head}\n{lines}\nThese look like separately-imported copies of models "
            "already reachable through a connected import; chain through that path "
            f"(e.g. `{example}`) instead of importing a second, disconnected copy."
        )
    return f"{head} Are you missing a join or merge statement to relate them?"


def _filter_hidden_concepts(
    output_concepts: list[BuildConcept],
) -> list[BuildConcept]:
    """The concepts a FILTER output hides inside its lineage: the value it
    filters and its ``? <cond>`` row-arguments. The top-level disconnect check
    only sees outputs + WHERE row-args, so a filter whose condition can't be
    related to the value it filters never splits; it dead-ends on the opaque
    virtual address. Surfacing these lets the reachability check see it."""
    extra: list[BuildConcept] = []
    for c in output_concepts:
        if not isinstance(c.lineage, BuildFilterItem):
            continue
        extra.extend(c.lineage.content_concept_arguments)
        extra.extend(c.lineage.where.row_arguments)
    return extra


def filter_disconnect_context(output_concepts: list[BuildConcept]) -> str:
    """Context appended to the disconnected-subgraphs message when the split
    runs through a filter on a rowset output: names the concrete ways to relate
    the filtered value and the condition concept (pull the condition into the
    rowset, compare via a membership set, or join the rowset back to the
    source). Empty string when no such filter is involved."""
    for c in output_concepts:
        if not isinstance(c.lineage, BuildFilterItem):
            continue
        content = c.lineage.content
        if not isinstance(content, BuildConcept) or not isinstance(
            content.lineage, BuildRowsetItem
        ):
            continue
        rs = content.lineage.rowset
        missing = unique(
            [
                a
                for a in c.lineage.where.row_arguments
                if a.address not in set(rs.derived_concepts)
            ],
            "address",
        )
        if missing:
            names = ", ".join(f"`{a.address}`" for a in missing)
            return (
                f" Here {names} is referenced only inside a filter on rowset output "
                f"`{content.address}` (rowset `{rs.name}`), and isn't related to it "
                f"without a join. Relate them by adding {names} to rowset `{rs.name}`"
                "'s select, by an existence comparison against a base-concept set "
                f"(e.g. `{content.address} in (<base concept> ? <condition>)`), or by "
                "joining the rowset back to the source."
            )
    return ""


def _reachable_components(
    concept: BuildConcept,
    environment: BuildEnvironment,
    comp_of: dict[str, int],
) -> set[int]:
    """Component ids the concept's own row sources land in, walking its whole
    lineage. A single-row aggregate has no component of its own; its sources do."""
    found: set[int] = set()
    for address in {concept.address} | get_upstream_concepts(concept):
        resolved = environment.concepts.get(address)
        if resolved is None or _crossjoinable(resolved):
            continue
        for node in _anchor_nodes(resolved):
            if node in comp_of:
                found.add(comp_of[node])
    return found


def raise_if_where_outside_partitions(
    outputs: list[BuildConcept],
    conditions: "BuildWhereClause | None",
    environment: BuildEnvironment,
) -> None:
    """Post-failure refiner: every source of some output's root is a partial
    whose `complete where` the WHERE excludes, so no source holds those rows."""
    if conditions is None:
        return
    datasources = list(environment.datasources.values())
    for output in outputs:
        for address in sorted({output.address} | get_upstream_concepts(output)):
            binding = [
                ds
                for ds in datasources
                if any(c.address == address for c in ds.output_concepts)
            ]
            if binding and all(
                ds.non_partial_for is not None
                and any(c.address == address for c in ds.partial_concepts)
                and conditions_mutually_exclusive(
                    conditions.conditional, ds.non_partial_for.conditional
                )
                for ds in binding
            ):
                scopes = "; ".join(
                    f"{ds.name} (complete where {ds.non_partial_for.conditional})"
                    for ds in binding
                    if ds.non_partial_for is not None
                )
                raise UnresolvableQueryException(
                    f"Query is unresolvable: the WHERE ({conditions.conditional})"
                    f" falls outside every source of"
                    f" {_strip_default_namespace(address)}: {scopes}."
                )


def raise_if_where_population_split(
    outputs: list[BuildConcept],
    conditions: "BuildWhereClause | None",
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    comp_of: dict[str, int],
    line_number: int | None = None,
) -> None:
    """Post-failure refiner: a top-level WHERE defines ONE row population, so every
    output must read from a source the filter can reach.

    ``raise_if_disconnected_for`` skips single-row outputs as freely crossjoinable.
    That is right with no WHERE (two scalar aggregates over unrelated models are a
    well-defined cross join) and wrong with one, because an output whose source no
    join relates to the filter would ride through silently unfiltered. Anchor those
    skipped outputs by their upstream row sources instead and name the split.
    Checked before discovery, which would otherwise plan the stranded output as an
    unfiltered cross join under an EXISTS gate. Scalars over grain-() roots read
    one row whatever the WHERE selects, so the EXISTS gate is all they need."""
    if conditions is None:
        return
    filter_args = [c for c in conditions.row_arguments if not _crossjoinable(c)]
    if not filter_args:
        return
    filter_components: set[int] = set()
    for arg in filter_args:
        filter_components |= _reachable_components(arg, environment, comp_of)
    if not filter_components:
        return
    stranded = [
        c
        for c in outputs
        if not _scalar_rooted(c)
        and (components := _reachable_components(c, environment, comp_of))
        and not components & filter_components
    ]
    if not stranded:
        return
    filter_addrs = sorted(_strip_default_namespace(c.address) for c in filter_args)
    stranded_addrs = sorted(_strip_default_namespace(c.address) for c in stranded)
    location = f" (statement at line {line_number})" if line_number else ""
    raise DisconnectedConceptsException(
        f"WHERE input(s) {filter_addrs} cannot restrict output(s) "
        f"{stranded_addrs}{location}: no join or merge relates the filter's source "
        "to the source of those outputs, so the WHERE has no single row population "
        "to define -- the outputs would cross-join in unfiltered. Add a join/merge "
        "relating them, or scope the filter to the source it belongs to with an "
        "inline filtered aggregate (e.g. `sum(x ? <condition>)`).",
        subgraphs=[
            [c.address for c in stranded],
            [c.address for c in filter_args],
        ],
    )


def raise_if_filter_disconnected(
    output_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    extra_required: list[BuildConcept] | None = None,
    comp_of: dict[str, int] | None = None,
) -> None:
    """Re-run the reachability check with FILTER outputs' hidden condition
    concepts surfaced (see ``_filter_hidden_concepts``). When that splits the
    set, raise the standard named-subgraph error plus a rowset-filter-specific
    hint. No-op otherwise, so the caller falls through to the generic error."""
    # Drop the FILTER outputs themselves: their connectivity is fully captured by
    # the surfaced content + condition concepts, and the virtual filter concept
    # has no condition edges in the graph (see add_concept), so keeping it would
    # surface a bare `_virt_*` orphan subgraph when its content is islanded.
    real_outputs = [
        c for c in output_concepts if not isinstance(c.lineage, BuildFilterItem)
    ]
    required = unique(
        real_outputs
        + list(extra_required or [])
        + _filter_hidden_concepts(output_concepts),
        "address",
    )
    groups = disconnected_components(environment, required, g, comp_of=comp_of)
    if len(groups) > 1:
        raise DisconnectedConceptsException(
            format_disconnected_subgraphs_error(groups, environment, g)
            + filter_disconnect_context(output_concepts),
            subgraphs=[[c.address for c in group] for group in groups],
        )


def at_own_grain(concept: BuildConcept) -> BuildConcept:
    """A filter claims the grain of the select it was built in; planned
    standalone under the WHERE it is a set of its content's values, and at the
    select's grain the search pairs it with rows a summary does not hold."""
    if not isinstance(concept.lineage, BuildFilterItem):
        return concept
    content = concept.lineage.content
    if not isinstance(content, BuildConcept):
        return concept
    return concept.with_grain(BuildGrain(components={content.address}))
