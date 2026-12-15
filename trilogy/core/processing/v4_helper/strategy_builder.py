"""Stage 3/4 materialization for v4 discovery.

Stage 3 walks the group graph in topological order, hands each group's
already-built parents to its v4 generator, and stashes the resulting node.
ROOT groups delegate concrete datasource selection to `source_planning`.

Stage 4 assembles the FINAL sink by merging the minimum materialized
contributors that cover the mandatory outputs, then applies final-only
filters and output-grain deduping.

Parents are explicit, derived from the group graph's lineage edges;
generator dispatch lives in `v4_node_generators.dispatch.build_node`."""

import logging
from collections import Counter, defaultdict
from collections.abc import (
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import contextmanager
from dataclasses import dataclass, field
from dataclasses import replace as dc_replace
from datetime import date, datetime
from functools import partial
from typing import Any, cast

from trilogy.constants import MagicConstants, logger
from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    FunctionType,
    Granularity,
    JoinType,
    Ordering,
    Purpose,
    WindowType,
)
from trilogy.core.exceptions import UnbuiltGroupException, UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildCaseWhen,
    BuildComparison,
    BuildConcept,
    BuildConceptArgs,
    BuildDatasource,
    BuildExpr,
    BuildFilterItem,
    BuildFunction,
    BuildGrain,
    BuildNumberingWindowItem,
    BuildOrderItem,
    BuildWhereClause,
    LooseBuildConceptList,
    generate_concept_name,
    get_concept_arguments,
    handle_content,
    rowset_of,
)
from trilogy.core.models.build_environment import BuildEnvironment, SpanScope
from trilogy.core.models.core import arg_to_datatype, holds_unique_elements
from trilogy.core.models.execute import Join
from trilogy.core.models.keyspace import Keyspace, Region
from trilogy.core.processing import plan_trace
from trilogy.core.processing.aggregate_rollup import (
    _is_rollable_aggregate,
    finer_than_grain,
    pending_rollups,
    reads_partial_coarser,
    sourced_arguments,
    sourced_function_arguments,
)
from trilogy.core.processing.condition_utility import (
    args_holding_on_absent,
    condition_implies,
    decompose_condition,
    gather_non_null_proofs,
    membership_set_addresses,
    non_null_proofs,
    where_of,
)
from trilogy.core.processing.discovery_utility import (
    at_own_grain,
    body_minted,
    check_if_group_required,
    raise_if_disconnected_for,
)
from trilogy.core.processing.functional_dependency import (
    build_fd_closure,
    build_fd_determines,
    build_fd_determines_all,
    strict_fd_closure,
    strict_fd_determines,
    strict_fd_determines_all,
)
from trilogy.core.processing.grain_utility import grain_claim_unheld
from trilogy.core.processing.join_key_groups import (
    axis_scalar_reads,
)
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
)
from trilogy.core.processing.nodes import (
    FilterNode,
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
    UnionNode,
    UnnestNode,
    WindowNode,
)
from trilogy.core.processing.nodes.base_node import (
    NodeJoin,
    get_all_parent_partial,
    readable_outputs,
    region_reads,
)
from trilogy.core.processing.nodes.group_node import set_feeder
from trilogy.core.processing.nodes.select_node_v2 import row_chain
from trilogy.core.processing.scan_partials import scan_partial_addresses
from trilogy.utility import UniqueList, assume_unique, unique

from .concept_graph import (
    _function_of,
    _relation_mates,
    _statement_scoped_relation_members,
    renamed_coalescing_relation,
    through_renames,
)
from .condition_injection import (
    ConditionSources,
    condition_row_args,
    has_existence_args,
    inject_condition_at_node,
)
from .condition_placement import (
    accumulated_atoms_above,
    feeder_conditions_implied,
    planning_a_set,
)
from .constants import (
    AGGREGATING_DERIVATIONS,
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    NESTED_DEPTHS,
    REPEAT_BLIND_AGGREGATES,
    ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS,
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeAttrs,
    EdgeMap,
    dependency_subgraph,
    edge_kind,
    existence_predecessors,
    feeds_existence,
    lineage_predecessors,
    only_a_set,
    remove_edge,
)
from .extent_ownership import takes_a_value_on_padding
from .final_cover import elect_cover, output_covers, record_twin_reuse
from .group_graph import (
    GroupedRowMemo,
    read_row_parents,
    reads_grouped_rows_only,
    row_parents,
    shape_through_bridges,
    trace_group_graph,
)
from .history import V4History
from .join_plan import (
    JoinPlan,
    PairingKind,
    carries,
    carryable,
    elect_bridges,
    plan_final_join,
)
from .models import (
    ExtentOwnership,
    FinalAssemblyContract,
    GroupAttrs,
    InputChannel,
    JoinedRows,
    pairing_keys,
)
from .network_build import null_sensitive
from .network_coalescing import axis_arms_delivered
from .projection import (
    concept_satisfiable,
    filter_row_predicate,
    iter_row_lineage,
    lineage_crosses_row_shape_barrier,
    lineage_existence_parts,
    literal_producible,
    parent_output_addresses,
    renderable_addresses,
    renders_at,
    row_lineage_arguments,
    satisfiable_from,
    satisfiable_outputs,
    statement_filter_population,
    widen_projection,
)
from .region_reads import inline_arguments_taking_a_value, nameable
from .renders import declared_partial, parents_render, renders
from .source_planning import SourceRequest, plan_source, scan_regroups


@dataclass
class ParentBuild:
    group_id: str
    node: StrategyNode


@dataclass(frozen=True)
class RootRequest:
    """The question a ROOT group's node answers: what the build asked for, the
    WHERE it asked under and the scope. A ROOT re-sources from datasources, so
    its parents are no part of it. Two equal requests have one answer, so a
    group, a consumer slice or the FINAL asking it again reads the built node
    instead of planning it again."""

    outputs: frozenset[str]
    conditions: BuildWhereClause | None
    scope: SpanScope
    # the ancestors' atoms a ROOT re-applies to the rows it re-sources
    preexisting: BuildWhereClause | None = None
    # the rows feed only aggregates (`SourceRequest.arm_local`)
    arm_local: bool = False

    def answered_by(self, node: StrategyNode, asked: "RootRequest") -> bool:
        """Whether `node`, built for `asked`, already answers this request:
        it binds every output fully, and no proper subset of its scans would
        (planning afresh would prune a join the wider question dragged in)."""
        partial = {c.address for c in node.partial_concepts}
        if not (
            self.conditions == asked.conditions
            and self.preexisting == asked.preexisting
            and self.scope == asked.scope
            and self.outputs <= {c.address for c in node.output_concepts} - partial
        ):
            return False
        return not _strict_leaf_subset_binds(node, set(self.outputs))


def _holder_read(
    request: RootRequest,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    root_requests: dict[str, RootRequest],
    built: dict[str, StrategyNode],
    environment: BuildEnvironment,
) -> StrategyNode | None:
    """A ROOT asking again what the holder of a span it reads answered, under
    a row WHERE: the holder's rows, filtered off the parent rendering the
    WHERE's arguments. Sourced afresh it would re-scan the holder's tables
    for the holder's own rows."""
    reads = request.scope.reads
    conditions = request.conditions
    if not reads or conditions is None or has_existence_args(conditions.conditional):
        return None
    for other, asked in root_requests.items():
        held = built[other].region_spans & reads
        if not held or asked != dc_replace(
            request,
            conditions=None,
            scope=dc_replace(request.scope, reads=reads - held),
        ):
            continue
        needed = request.outputs | {c.address for c in condition_row_args(conditions)}
        for parent in parents:
            if any(n.origin_group == other for n in row_chain(parent)) and (
                needed <= {c.address for c in parent.usable_outputs}
            ):
                return SelectNode(
                    input_concepts=list(parent.usable_outputs),
                    output_concepts=outputs,
                    environment=environment,
                    parents=[parent],
                    partial_concepts=[
                        c
                        for c in parent.partial_concepts
                        if c.address in request.outputs
                    ],
                    conditions=conditions.conditional,
                )
    return None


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
    """What a rename (an ALIAS) renames; None for anything else."""
    lineage = concept.lineage
    if isinstance(lineage, BuildFunction) and lineage.operator == FunctionType.ALIAS:
        return {a.address for a in lineage.concept_arguments}
    return None


def _row_argument_addresses(atoms: Iterable[BoolExpr]) -> set[str]:
    return {arg.address for atom in atoms for arg in atom.row_arguments}


def _output_addresses(nodes: Iterable[StrategyNode]) -> set[str]:
    return {output.address for node in nodes for output in node.output_concepts}


def _forced_dedup(
    node: StrategyNode,
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
    partial_within: Collection[str] | None = None,
) -> GroupNode:
    """`node`'s rows, once per tuple of `outputs`. With `partial_within`, only
    what lies in it stays marked partial."""
    return GroupNode(
        output_concepts=outputs,
        input_concepts=outputs,
        environment=environment,
        parents=[node],
        partial_concepts=[
            c
            for c in node.partial_concepts
            if partial_within is None or c.address in partial_within
        ],
        preexisting_conditions=node.preexisting_conditions,
        force_group=True,
    )


def _dedup_to_mandatory(
    node: StrategyNode, mandatory_addresses: set[str], environment: BuildEnvironment
) -> GroupNode:
    """`node` collapsed to the requested outputs it holds; to all of its
    outputs when it holds none."""
    targets = [
        o for o in node.output_concepts if o.address in mandatory_addresses
    ] or list(node.output_concepts)
    return _forced_dedup(node, targets, environment)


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


def _root_atoms_satisfiable_from(
    atoms: list[BoolExpr],
    concepts: list[BuildConcept],
) -> list[BoolExpr]:
    available = {concept.address for concept in concepts}
    return [
        atom
        for atom in atoms
        if all(concept_satisfiable(arg, available) for arg in atom.row_arguments)
    ]


def _own_members(attrs: dict[str, GroupAttrs], gid: str) -> set[str]:
    """What the group computes and the keys it holds. Not what it emits: a
    ROOT's re-source at FINAL asks which merge keys are its own, and a hidden
    pass-through is not one."""
    return set(attrs[gid].members)


def _atoms_at(attrs: dict[str, GroupAttrs], gid: str) -> list[BoolExpr]:
    """Atoms injected AT `gid` only. These become the WHERE for this node."""
    return list(attrs[gid].condition_atoms)


def _dedupe_arg_groups(
    groups: list[tuple[BuildConcept, ...]],
) -> list[tuple[BuildConcept, ...]]:
    out: list[tuple[BuildConcept, ...]] = []
    seen: set[tuple[str, ...]] = set()
    for group in groups:
        key = tuple(concept.address for concept in group)
        if key and key not in seen:
            seen.add(key)
            out.append(group)
    return out


def _flatten_arg_groups(
    groups: list[tuple[BuildConcept, ...]],
) -> list[BuildConcept]:
    out: list[BuildConcept] = []
    seen: set[str] = set()
    for group in groups:
        for concept in group:
            if concept.address not in seen:
                seen.add(concept.address)
                out.append(concept)
    return out


def _lineage_existence_arg_groups(
    concepts: Sequence[BuildConcept | None],
) -> list[tuple[BuildConcept, ...]]:
    """Existence arg groups reachable through the lineage of `concepts`.

    Each comparison's RHS stays one tuple: a composite membership renders
    against a single subselect source, so the tuple, not the address, is the
    unit of sourcing. Flattening would let a pair be fed from two independent
    dimension groups (a cross product, not co-occurrence).

    A FILTER with a semijoin where is often inlined into the BASIC concept
    that wraps it rather than built as its own node, so the existence arg can
    live a few lineage hops down. A rowset handle's sets are its body's, a
    statement of their own: the walk stops there."""
    out: list[tuple[BuildConcept, ...]] = []
    visited: set[str] = set()
    stack = list(concepts)
    while stack:
        concept = stack.pop()
        if concept is None or concept.address in visited:
            continue
        visited.add(concept.address)
        if rowset_of(concept) is not None:
            continue
        if isinstance(concept.lineage, BuildFilterItem):
            out.extend(concept.lineage.where.existence_arguments or ())
        # A BASIC concept whose lineage is (or wraps) a membership comparison
        # (`x in <set>`, e.g. a projected `x in set as flag`) carries the set
        # as a direct existence arg that needs a feeder too.
        elif isinstance(concept.lineage, BuildConceptArgs):
            out.extend(concept.lineage.existence_arguments or ())
        if concept.lineage is not None:
            stack.extend(concept.lineage.concept_arguments)
    return _dedupe_arg_groups(out)


def _deep_copy_node(node: StrategyNode) -> StrategyNode:
    """`copy()` shallow-shares `parents`; this recursively copies the whole
    subtree so the result shares no node object with the original tree."""
    clone = node.copy()
    _replace_parents(clone, [_deep_copy_node(p) for p in node.parents])
    return clone


def _replace_parents(node: StrategyNode, parents: list[StrategyNode]) -> None:
    if isinstance(node, MergeNode):
        node.replace_parents(parents)
    else:
        node.parents = parents


class _CleanFeederCache:
    """Builds a standalone source for an existence (`IN <subselect>`) arg group,
    independent of the already-built strategy tree: the one nested planner for
    a set the group graph holds no built provider for.

    The group graph materializes a set's lineage as groups and orders them
    before the host, so the provider is normally built. It is not when the
    only group producing the set is a lineage descendant of its own consumer
    (a self-referential membership whose filter group reads the
    membership-conditioned ROOT: wiring it would form a cycle), or when the
    host is a FINAL-time re-source. The set Y in `X in Y` is by definition the
    unfiltered set, so it is re-sourced from its own lineage (no outer
    conditions) once and shared. Cached per arg group; returns independent
    copies so each consumer owns its parent pointer.

    A multi-component group is searched as one unit, so the feeder is the
    tuple's co-occurrence island (as `search_parent(existence_args)` builds on
    the plain-`where` path) rather than a per-component source.

    A set written in the select (`count(id ? k in <set>)`) is the other case:
    it reads the rows the WHERE kept, as an aggregate there does
    (`SelectGrain.select_set_reads_kept_rows`), so `kept` plans it under the
    statement's WHERE."""

    def __init__(
        self,
        environment: BuildEnvironment,
        g: ReferenceGraph,
        history: V4History,
        conditions: list[BuildWhereClause] | None = None,
    ) -> None:
        self._environment = environment
        self._g = g
        self._history = history
        self._conditions = conditions or []
        self._cache: dict[tuple[tuple[str, ...], bool], StrategyNode | None] = {}
        # a filtered set a group also reads as a value: its set form, the
        # group's node being the value (`Filters.set_is_no_filtered_value`)
        self.sets: dict[str, StrategyNode] = {}

    @property
    def gated(self) -> bool:
        """Whether the WHERE reads an aggregate: an atom no scan carries, so
        a set the group graph built off the scans has not passed it."""
        return any(
            c.is_aggregate for where in self._conditions for c in where.row_arguments
        )

    def get(
        self, group: tuple[BuildConcept, ...], kept: bool = False
    ) -> StrategyNode | None:
        kept = kept and bool(self._conditions)
        key = (tuple(sorted({concept.address for concept in group})), kept)
        if key not in self._cache:
            self._cache[key] = self._build(group, kept)
        node = self._cache[key]
        return node.copy() if node is not None else None

    def _build(
        self, group: tuple[BuildConcept, ...], kept: bool = False
    ) -> StrategyNode | None:
        # Imported lazily: `concept_strategies_v4` imports this module's package.
        from trilogy.core.processing.concept_strategies_v4 import (
            lineage_sourceable,
            search_concepts,
        )

        v4_history = self._history
        addresses = {concept.address for concept in group}
        if len(group) == 1 and not isinstance(group[0].lineage, BuildFilterItem):
            # A single-column set can be widened to its keys: the extra columns
            # only shape the feeder's grain. A tuple must not be widened; an
            # extra column would change which rows the subselect projects. Nor
            # a filter: shown alone its predicate narrows the rows, where
            # beside a key it is a CASE whose NULL would be a member. Nor by a
            # key no plan sources: a stored set whose inputs are unbound.
            addresses |= {
                key
                for key in group[0].keys or set()
                if key in self._environment.concepts
                and lineage_sourceable(
                    self._environment.concepts[key], self._environment, set()
                )
            }
        search = [
            self._environment.concepts[address]
            for address in sorted(addresses)
            if address in self._environment.concepts
        ]
        if not search:
            return None
        if kept:
            search = [at_own_grain(concept) for concept in search]
        with planning_a_set():
            info = search_concepts(
                mandatory_list=search,
                history=V4History(
                    base_environment=v4_history.base_environment,
                    build_caches=v4_history.build_caches,
                ),
                environment=self._environment,
                depth=1,
                g=self._g,
                conditions=self._conditions if kept else [],
            )
        node = info.strategy_node
        if node is not None and kept:
            # planned under the WHERE, it carries the WHERE's columns too:
            # none is a column of the set
            return set_feeder(node, group)
        if node is not None and len(group) > 1:
            # Side-channel-only: slice to the subselect's columns so a shared
            # extra output can't promote the feeder to a row-join candidate
            # (mirrors `resolve_existence_sources`).
            sliced = assume_unique(
                [o for o in node.output_concepts if o.address in addresses]
            )
            if sliced and len(sliced) < len(node.output_concepts):
                node.set_output_concepts(sliced)
        return node


def _covering_built_node(
    addresses: set[str],
    built: dict[str, StrategyNode],
    skip: StrategyNode | None,
    preferred: Sequence[str],
    sets: Mapping[str, StrategyNode] | None = None,
) -> StrategyNode | None:
    """The first built group able to supply EVERY address of an arg group,
    the host's existence-edge predecessors first, read in its set form where
    it has one (`sets`). A composite membership renders as one subselect, so
    a node covering only part of the tuple is not a candidate."""
    ordered = [gid for gid in preferred if gid in built]
    ordered += [gid for gid in built if gid not in preferred]
    for gid in ordered:
        source_node = (sets or {}).get(gid) or built[gid]
        if skip is not None and source_node is skip:
            continue
        if addresses <= {o.address for o in source_node.output_concepts}:
            return source_node
    return None


def _existence_parents_for(
    arg_groups: list[tuple[BuildConcept, ...]],
    built: dict[str, StrategyNode],
    skip: StrategyNode | None = None,
    feeder_cache: "_CleanFeederCache | None" = None,
    preferred: Sequence[str] = (),
    kept: Collection[frozenset[str]] = (),
) -> list[StrategyNode]:
    """`kept` are the sets written in the select: each reads the rows the
    WHERE kept, so under a WHERE no scan carries it is planned beneath it."""
    existence_parents: list[StrategyNode] = []
    for group in arg_groups:
        addresses = {concept.address for concept in group}
        under_where = frozenset(addresses) in kept and feeder_cache is not None
        if under_where and feeder_cache is not None and feeder_cache.gated:
            feeder = feeder_cache.get(group, kept=True)
            if feeder is not None:
                existence_parents.append(feeder)
                continue
        source_node = _covering_built_node(
            addresses,
            built,
            skip,
            preferred,
            feeder_cache.sets if feeder_cache is not None else None,
        )
        if source_node is None:
            # No built provider: a tuple whose components only exist on
            # separate built groups (each dimension enriched independently;
            # wiring them would test a dimension cross product rather than
            # pairs present on the fact), or a set the graph never built for
            # this host. The standalone feeder is the source.
            if feeder_cache is not None:
                feeder = feeder_cache.get(group, kept=under_where)
                if feeder is not None:
                    existence_parents.append(feeder)
            continue
        # `copy()` shallow-shares parents, so a candidate whose subtree
        # contains `skip` would wire `skip -> candidate -> ... -> skip`, a
        # row-stream cycle that recurses forever in `resolve()`. The set in
        # `X in <candidate>` is the unfiltered set, so re-source it standalone
        # (no outer conditions) and share that acyclic feeder. Fall back to a
        # deep copy of the conditioned subtree only when no standalone feeder
        # can be built: still acyclic, just verbose.
        is_cyclic = skip is not None and any(
            n is skip for n in _strategy_nodes(source_node)
        )
        if is_cyclic and feeder_cache is not None:
            feeder = feeder_cache.get(group, kept=under_where)
            if feeder is not None:
                existence_parents.append(feeder)
                continue
        # one slice per membership: each projects only its own set's columns
        feeder = _deep_copy_node(source_node) if is_cyclic else source_node.copy()
        existence_parents.append(set_feeder(feeder, group))
    return existence_parents


def _condition_existence_arg_groups(
    condition: BoolExpr | None,
) -> list[tuple[BuildConcept, ...]]:
    if condition is None:
        return []
    return _dedupe_arg_groups(list(condition.existence_arguments))


def _node_existence_arg_groups(node: StrategyNode) -> list[tuple[BuildConcept, ...]]:
    # A membership the node computes itself (`x in <set> as flag` projected
    # alongside an aggregate) needs the subselect feeder wired HERE: the group
    # sweep attaches it to `built[gid]`, but a consumer took its copy of that
    # node before the attach ran, so only the assembled tree can see which node
    # actually renders the comparison.
    return _dedupe_arg_groups(
        _condition_existence_arg_groups(node.conditions)
        + _lineage_existence_arg_groups(list(node.output_concepts))
    )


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


def _nodes_to_boundaries(root: StrategyNode) -> list[StrategyNode]:
    """`root` and the nodes above it up to a region boundary (a rowset's),
    the boundary included and its body not."""
    seen: set[int] = set()
    out: list[StrategyNode] = []
    stack = [root]
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        out.append(node)
        if not node.region_boundary:
            stack.extend(node.parents)
    return out


def _leaf_datasources(node: StrategyNode) -> dict[str, BuildDatasource]:
    """The concrete datasources scanned in this subtree: its physical join
    footprint. Used to decide whether a per-consumer ROOT re-slice genuinely
    prunes a join or merely re-derives the same conditioned scan."""
    return {
        n.datasource.identifier: n.datasource
        for n in _strategy_nodes(node)
        if isinstance(n, SelectNode) and n.datasource is not None
    }


def _strict_leaf_subset_binds(node: StrategyNode, addresses: set[str]) -> bool:
    """Whether some proper subset of the subtree's scans could bind every
    address by column: a re-slice can only prune a join when one exists."""
    binders: dict[str, set[str]] = {address: set() for address in addresses}
    leaves = _leaf_datasources(node)
    for identifier, datasource in leaves.items():
        for column in datasource.columns:
            for address in column.concept.equivalent_addresses & addresses:
                binders[address].add(identifier)
    if any(not bound for bound in binders.values()):
        return False
    essential = {next(iter(bound)) for bound in binders.values() if len(bound) == 1}
    return essential < set(leaves)


def _filter_predicate_sets(node: StrategyNode) -> set[frozenset[str]]:
    """The sets the conditions of `node`'s own filtered outputs read."""
    if not isinstance(node, FilterNode):
        return set()
    return {
        frozenset(c.address for c in group)
        for output in node.output_concepts
        if isinstance(output.lineage, BuildFilterItem)
        for group in output.lineage.where.existence_arguments or ()
        if group
    }


def _attach_existence_to_node(
    node: StrategyNode,
    arg_groups: list[tuple[BuildConcept, ...]],
    built: dict[str, StrategyNode],
    feeder_cache: "_CleanFeederCache | None" = None,
    preferred: Sequence[str] = (),
    select_phase: bool = False,
) -> None:
    """Wire the SubselectComparison right sides as `existence_concepts` plus
    extra parents, rendered as a subselect lookup, not joined into the row
    stream.

    An arg group a parent already supplies is left alone: a nested plan's tree
    arrives here again under the OUTER plan's `built`, which holds no provider
    for its set. A group listed with no parent behind it is wired again: an
    earlier pass found no provider, and a later one may."""
    if not arg_groups:
        return
    existing_parent_outputs = _output_addresses(node.parents)
    existing_concepts = {concept.address for concept in node.existence_concepts}
    # a row parent supplying the set's address (`dx ? x in dx` reads dx on
    # the row) does not wire it: only a set listed here or on that parent
    listed = existing_concepts | {
        concept.address
        for parent in node.parents
        for concept in parent.existence_concepts
    }
    wired = existing_parent_outputs & listed
    arg_groups = [
        group for group in arg_groups if not {c.address for c in group} <= wired
    ]
    if not arg_groups:
        return
    node.existence_concepts = list(node.existence_concepts) + [
        concept
        for concept in _flatten_arg_groups(arg_groups)
        if concept.address not in existing_concepts
    ]
    # a set a select-phase output's own lineage reads, not one a WHERE atom
    # the node hosts does; a filter's own predicate moved into its node's
    # WHERE is still the output's lineage
    own = _filter_predicate_sets(node)
    hosted = {
        key
        for group in _condition_existence_arg_groups(node.conditions)
        if (key := frozenset(c.address for c in group)) not in own
    }
    kept = (
        {
            key
            for group in _lineage_existence_arg_groups(list(node.output_concepts))
            if (key := frozenset(c.address for c in group)) not in hosted
        }
        if select_phase
        else set()
    )
    node.parents = list(node.parents) + _existence_parents_for(
        arg_groups,
        built,
        skip=node,
        feeder_cache=feeder_cache,
        preferred=preferred,
        kept=kept,
    )
    node.rebuild_cache()


def _wire_existence(
    node: StrategyNode,
    built: dict[str, StrategyNode],
    feeder_cache: "_CleanFeederCache | None",
    preferred: Sequence[str] = (),
    select_phase: bool = False,
) -> None:
    """Wire the subselect feeder of every membership hosted in `node`'s
    subtree. Generators host an `IN <set>` atom but never plan the set: the
    group graph holds its lineage and builds it before the host, so this runs
    as soon as a node exists and before any consumer copies it. Idempotent: a
    node already wired (a shared parent, a nested plan's own tree) is left
    alone. A rowset body is a statement of its own, wired when it was planned:
    the walk stops at its boundary, whose sets are not this statement's."""
    for current in _nodes_to_boundaries(node):
        _attach_existence_to_node(
            current,
            _node_existence_arg_groups(current),
            built,
            feeder_cache,
            preferred,
            select_phase,
        )


def node_nulls_grouping_keys(node: StrategyNode) -> bool:
    """Whether this node emits ROLLUP/CUBE/GROUPING SETS rows: subtotal rows
    whose rolled-up key columns are NULL.

    The node-level companion to `nulls_grouping_keys`, and a two-sided
    contract: such a node passes through the FINAL without a dedup
    (`_group_to_grain_if_required`; a dedup would re-aggregate the subtotals
    away), so nothing may join back to it on a non-unique key, because no
    later dedup will absorb the duplicates. Both halves must ask this one
    question or they drift apart."""
    return any(node.environment.pass_of(o) is not None for o in node.output_concepts)


def _groups_null_grouping_keys(
    attrs: dict[str, GroupAttrs], gids: Iterable[str], environment: BuildEnvironment
) -> bool:
    """`node_nulls_grouping_keys` of these groups' nodes, read off what each
    outputs at stage 2."""
    return any(
        environment.pass_of(concept) is not None
        for gid in gids
        for address in attrs[gid].output_concepts
        if (concept := _concept_at(environment, address)) is not None
    )


def _nonstandard_grouping_key_addresses(
    environment: BuildEnvironment, attrs: dict[str, GroupAttrs], gid: str
) -> set[str]:
    """Grouping-key addresses of this group's non-standard (ROLLUP/CUBE/
    GROUPING SETS) aggregate members, across the `by` spec and every grouping
    set."""
    for addr in attrs[gid].primary_members:
        concept = _concept_at(environment, addr)
        grouping = environment.pass_of(concept) if concept else None
        if grouping is not None:
            return set(grouping.keys)
    return set()


def _provider_feeds_other_grouping(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    provider: str,
    consumer: str,
) -> bool:
    return any(
        successor not in (consumer, FINAL_NODE_ID)
        and attrs[successor].derivation in GROUPING_DERIVATIONS
        for successor in group_graph.successors(provider)
    )


def _select_addresses(a: GroupAttrs) -> tuple[str, ...]:
    """A group the demand pass left without outputs projects every member."""
    return a.output_concepts or a.members


@dataclass(frozen=True)
class _Plan:
    """A group graph with its edges and attrs."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]


@dataclass
class _PlannedReads:
    """The fold read off stage-2 facts: what each group renders, and the
    derivations above it."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    rendered: dict[str, frozenset[str]]
    decided: set[str]
    environment: BuildEnvironment
    g: ReferenceGraph
    history: V4History
    # a ROOT's scan verdict: the search behind it is asked once per plan
    scans: dict[str, bool]
    arms_delivered: bool
    mandatory_list: list[BuildConcept]

    def over(
        self, rendered: dict[str, frozenset[str]], before: list[str]
    ) -> "_PlannedReads":
        """These reads once the plan renders `rendered`, the groups of `before`
        still in it decided. The scan verdicts stay shared."""
        return dc_replace(
            self,
            rendered=rendered,
            decided={gid for gid in before if gid in self.attrs},
        )

    def has(self, gid: str) -> bool:
        return gid in self.rendered

    def outputs(self, gids: list[str]) -> set[str]:
        return set().union(*(self.rendered[gid] for gid in gids))

    def barrier(self, gid: str) -> bool:
        return any(
            self.attrs[g].derivation in _BARRIER_DERIVATIONS
            or (self.attrs[g].derivation == Derivation.ROOT and self._scan_groups(g))
            for g in {gid, *nx.ancestors(self.group_graph, gid)}
            if g in self.attrs
        )

    def _scan_groups(self, gid: str) -> bool:
        """Whether a ROOT's scan dedups its rows (`scan_regroups`)."""
        if gid not in self.scans:
            self.scans[gid] = self._scan(self.attrs[gid], self.arms_delivered)
        return self.scans[gid]

    def _scan(self, group: GroupAttrs, arm_local: bool) -> bool:
        return scan_regroups(
            SourceRequest(
                outputs=_concepts_at(self.environment, _select_addresses(group)),
                environment=self.environment,
                graph=self.g,
                history=self.history,
                conditions=where_of(group.condition_atoms),
                arm_local=arm_local,
            )
        )

    def regroups(self, outputs: list[BuildConcept], gids: list[str]) -> bool:
        if len(gids) != 1:
            return False
        environment = self.environment
        held = self.rendered[gids[0]]
        concepts = _concepts_at(environment, sorted(held))
        grain = set(
            BuildGrain.from_concepts(concepts, environment=environment).components
        )
        by_address = {c.address: c for c in concepts}
        widened = list(outputs) + [
            by_address[k]
            for o in outputs
            if o.lineage is not None and o.grain is not None
            for k in sorted(o.grain.components)
            if k in by_address and k not in {c.address for c in outputs}
        ]
        return grain_claim_unheld(
            unique(widened, "address"), grain, set(held), environment
        )

    def twin_emits(
        self, attrs: dict[str, GroupAttrs], addresses: set[str], skip: str | None
    ) -> bool:
        return any(
            other != skip
            and other in self.rendered
            and attrs[other].depth_label == DepthLabel.D1
            and self._computes(other, addresses & self.rendered[other])
            for other in self.decided
        )

    def _computes(self, gid: str, addresses: set[str]) -> bool:
        """Whether `gid`'s node computes any of `addresses`: a row stream
        computes a member only off what its row parents render."""
        if self.attrs[gid].derivation in (Derivation.ROOT, *_BARRIER_DERIVATIONS):
            return bool(addresses)
        available = self.outputs(
            read_row_parents(self.group_graph, self.group_edges, self.attrs, gid)
        )
        return any(
            (concept := _concept_at(self.environment, a)) is None
            or concept_satisfiable(concept, available)
            for a in addresses
        )


_BARRIER_DERIVATIONS = {*GROUPING_DERIVATIONS, Derivation.ROWSET}


def _projects_parent_rows(
    plan: _Plan, reads: _PlannedReads, gid: str, parents: list[str]
) -> bool:
    """Whether `gid`'s node would project its parents' rows as they stand: no
    WHERE, no regroup, no subselect. Read off the graph and what `reads` says
    of the parents, the way its generator would, so the answer needs no node
    of `gid`'s own."""
    group_graph, group_edges, environment = (
        plan.group_graph,
        plan.group_edges,
        reads.environment,
    )
    a = plan.attrs[gid]
    if a.condition_atoms or existence_predecessors(group_graph, group_edges, gid):
        return False
    available = reads.outputs(parents)
    outputs = satisfiable_from(
        _concepts_at(environment, _select_addresses(a)), available
    )
    if _lineage_existence_arg_groups(outputs):
        return False
    if a.derivation == Derivation.FILTER:
        # a semijoin RHS is built as the set it feeds
        if feeds_existence(group_graph, group_edges, gid):
            return False
        narrows = _filter_intrinsic_pushdown_safe(
            group_graph, plan.attrs, gid, outputs, reads.mandatory_list, environment
        )
        sets = _shown_by_statement(reads.mandatory_list, environment)
        return filter_row_predicate(outputs, available, narrows, sets) is None
    return not reads.regroups(outputs, parents)


def _aggregate_inlines(
    plan: _Plan, reads: _PlannedReads, consumer: str, gid: str
) -> bool:
    """Whether aggregate `consumer` computes its row-preserving input `gid`
    inline, reading `gid`'s parents in its place. Decided from the graph and
    those parents' nodes and never from a node of `gid`'s own, so a group
    every reader inlines is not built (`_inlined_by_every_reader`)."""
    attrs, environment = plan.attrs, reads.environment
    a = attrs[gid]
    members = set(a.primary_members)
    if (
        a.derivation not in ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS
        or a.derivation == Derivation.ROOT
        # Preserve a provider shared by grouping consumers. Re-rooting only
        # this aggregate forces the other grouping branch to retain the
        # projection, then rejoin it. Row-preserving consumers can still
        # inline independently and fold later.
        or _provider_feeds_other_grouping(plan.group_graph, attrs, gid, consumer)
        or _group_filter_has_existence(attrs, environment, gid)
    ):
        return False
    if not members <= _aggregate_row_preserving_input_addresses(
        _concepts_at(environment, attrs[consumer].primary_members),
        environment.partial_sources,
    ):
        return False
    # A derived key of the consumer's ROLLUP/CUBE/GROUPING SETS spec must stay
    # materialized by its own projection: folding it re-renders the key inline
    # from its source columns, and grouping(<key>) then names an expression
    # the GROUP BY clause doesn't.
    if members & _nonstandard_grouping_key_addresses(environment, attrs, consumer):
        return False
    # Don't fold a row-preserving group whose output is also produced by
    # another already-built node (a condition-phase twin materialized as its
    # own CTE). Folding re-roots the aggregate on the grandparent, but the
    # resolver then binds the folded column to that sibling CTE, which isn't
    # in the aggregate's FROM: a dangling reference.
    if reads.twin_emits(attrs, members, skip=gid):
        return False
    parents = [
        pgid
        for pgid in row_parents(plan.group_graph, plan.group_edges, gid)
        if reads.has(pgid)
    ]
    if not parents or any(reads.barrier(pgid) for pgid in parents):
        return False
    return _projects_parent_rows(plan, reads, gid, parents) and _group_renderable_from(
        attrs, environment, gid, reads.outputs(parents)
    )


def _aggregate_input_groups(plan: _Plan, reads: _PlannedReads, gid: str) -> list[str]:
    """The groups aggregate `gid` reads: in place of each input it computes
    inline, that input's own parents; to a fixed point, since those may be
    inlined too."""
    group_graph, group_edges = plan.group_graph, plan.group_edges
    candidates = [
        pgid
        for pgid in read_row_parents(group_graph, group_edges, plan.attrs, gid)
        if reads.has(pgid)
    ]
    while True:
        expanded: list[str] = []
        for pgid in candidates:
            if _aggregate_inlines(plan, reads, gid, pgid):
                expanded.extend(
                    fgid
                    for fgid in row_parents(group_graph, group_edges, pgid)
                    if reads.has(fgid)
                )
            else:
                expanded.append(pgid)
        deduped = list(dict.fromkeys(expanded))
        if deduped == candidates:
            return candidates
        candidates = deduped


def _raise_if_inlined_input_is_unreadable(
    reads: _PlannedReads, gid: str, inputs: list[str]
) -> None:
    """The groups folded into aggregate `gid` are never built, so nothing else
    can supply their members: the groups it reads must render each, and no
    condition-phase twin built before it may compute one."""
    available = reads.outputs([pgid for pgid in inputs if reads.has(pgid)])
    unreadable = [
        address
        for address in reads.attrs[gid].inlined_members
        if reads.twin_emits(reads.attrs, {address}, skip=None)
        or (concept := _concept_at(reads.environment, address)) is None
        or not concept_satisfiable(concept, available)
    ]
    if unreadable:
        raise ValueError(
            f"[v4] {gid} was planned to compute {unreadable} inline, but its "
            "parents cannot render them. This is a planner bug."
        )


def _condition_twins(attrs: dict[str, GroupAttrs], gid: str) -> list[str]:
    """The condition-phase groups the graph shows carrying `gid`'s members."""
    members = set(attrs[gid].primary_members)
    return [
        other
        for other, o in attrs.items()
        if other not in (gid, FINAL_NODE_ID)
        and o.depth_label == DepthLabel.D1
        and members & {*_select_addresses(o), *o.primary_members}
    ]


def _readers(group_graph: nx.DiGraph, gid: str) -> list[str]:
    return [s for s in group_graph.successors(gid) if s != FINAL_NODE_ID]


def _reader_inlines(plan: _Plan, reads: _PlannedReads, reader: str, gid: str) -> bool:
    """Whether `reader` computes `gid` inline: an aggregate that does, or an
    input its own aggregates inline, and `gid` with it."""
    group_graph, group_edges, attrs = plan.group_graph, plan.group_edges, plan.attrs
    if edge_kind(group_edges, gid, reader) == EdgeKind.EXISTENCE:
        return False
    above = (
        [reader]
        if attrs[reader].derivation == Derivation.AGGREGATE
        else _readers(group_graph, reader)
    )
    if not above or not all(
        attrs[aggregate].derivation == Derivation.AGGREGATE
        and _aggregate_inlines(plan, reads, aggregate, gid)
        for aggregate in above
    ):
        return False
    if above == [reader]:
        return True
    # the reader's fold is decided off its parents' nodes, `gid`'s in its place
    if any(
        pgid != gid and not reads.has(pgid)
        for pgid in row_parents(group_graph, group_edges, reader)
    ):
        return False
    return _inlined_by_every_reader(_folded(plan, gid), reads, reader)


def _inlined_by_every_reader(plan: _Plan, reads: _PlannedReads, gid: str) -> bool:
    """Whether no node of `gid`'s own would ever be read: every group reading
    it computes it inline (`_reader_inlines`), and the FINAL takes what it
    exposes from those readers or from its parents."""
    group_graph, group_edges, attrs = plan.group_graph, plan.group_edges, plan.attrs
    a = attrs[gid]
    readers = _readers(group_graph, gid)
    if not readers:
        return False
    # the cheap set tests first: the reader checks below recurse, and copy the
    # group graph to judge a fold
    final_reads = {c.address for c in reads.mandatory_list} | _row_argument_addresses(
        attrs[FINAL_NODE_ID].condition_atoms
    )
    # its rows are its parents' rows, so what it passes through they carry
    carried: set[str] = set().union(
        *(attrs[r].output_concepts for r in readers),
        *(attrs[p].output_concepts for p in row_parents(group_graph, group_edges, gid)),
    )
    if not set(a.output_concepts) & final_reads <= carried:
        return False
    if not all(_reader_inlines(plan, reads, reader, gid) for reader in readers):
        return False
    # a condition-phase twin built between here and a reader would veto the
    # reader's fold, unless it is folded too: a reader folded with `gid`, or a
    # twin its own readers inline
    folded = {r for r in readers if attrs[r].derivation != Derivation.AGGREGATE}
    twins = [t for t in _condition_twins(attrs, gid) if t not in folded]
    if twins and a.depth_label == DepthLabel.D1:
        return False
    return all(_inlined_by_every_reader(plan, reads, twin) for twin in twins)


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


def _folded(plan: _Plan, gid: str) -> _Plan:
    """The plan as it would stand with `gid` folded; the plan's own is left as
    it is. A fold rewrites only its readers' attrs."""
    graph, edges = plan.group_graph.copy(), dict(plan.group_edges)
    folded = dict(plan.attrs)
    for reader in _readers(plan.group_graph, gid):
        folded[reader] = dc_replace(plan.attrs[reader])
    _read_parents_in_place(graph, edges, folded, gid)
    return _Plan(graph, edges, folded)


def _fold_into_readers(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> None:
    """Take `gid` out of the plan: its readers read its parents, and nothing
    else names it."""
    _read_parents_in_place(group_graph, group_edges, attrs, gid)
    logger.info(f"[v4] {gid} is computed inline by its readers; not built")
    trace_group_graph(f"inlined {gid}", group_graph, group_edges, attrs)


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


def _may_cover(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    pgid: str,
    other: str,
    row_feeder: bool = True,
) -> bool:
    """Whether parent `other` may stand in for parent `pgid` of consumer `gid`
    when it provides everything `pgid` would. Either `other` is a lineage
    descendant of `pgid`, or `pgid` is a row feeder whose contribution a
    GROUPING sibling at this grouping consumer's grain already carries: the
    consumer reuses the sibling's grouped rows. The sibling must apply every
    row-reducing condition the feeder's subtree does, since `provides` counts
    columns, not rows. A region's rows are covered by nothing that does not
    hold them."""
    covers_as_grouping_sibling = (
        row_feeder
        and attrs[gid].derivation in GROUPING_DERIVATIONS
        and attrs[pgid].derivation not in GROUPING_DERIVATIONS
        and attrs[other].derivation in GROUPING_DERIVATIONS
        and feeder_conditions_implied(group_graph, attrs, pgid, other)
    )
    if not (covers_as_grouping_sibling or pgid in nx.ancestors(group_graph, other)):
        return False
    return _group_region_reads(group_graph, attrs, pgid) <= _group_region_reads(
        group_graph, attrs, other
    )


def _drops_relation_side(
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    pgid: str,
    node: StrategyNode,
    other_pgid: str,
    other: StrategyNode,
) -> bool:
    """A WHERE gate over a rowset boundary's rows stands in for it only
    holding the boundary's join keys: one keyed by `t.city` pairs with no
    other side of `t.k = r.k`, and in `t`'s place it was crossed with `r` on
    nothing (`Rowsets.gate_keeps_its_relation`). A key's mate in a group that
    does not coalesce (`subset`, `merge`) is the key on every row, so a gate
    keyed by `t.k` holds `r.k` too; a `union` mate is NULL on the other
    side's rows. A key the gate carries beside its grain holds only where
    that grain determines the rowset's rows: `max(r.v0) by r.species` does
    not hold `r.tree_form` over rows keyed by `r.v0` too (135559)."""
    if (
        attrs[pgid].derivation != Derivation.ROWSET
        or not attrs[other_pgid].is_condition
    ):
        return False
    names = environment.rowsets_of(c.address for c in node.output_concepts)
    keys = environment.rowset_relation_keys(names)
    grain = set(attrs[other_pgid].grain_components) | other.resolve().grain.components
    held = grain
    if strict_fd_determines_all(environment, grain, node.resolve().grain.components):
        held = grain | {c.address for c in other.output_concepts}
    return bool(keys) and not _held_keys(environment, keys) & held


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


@dataclass(frozen=True)
class _ParentReads:
    """What a consumer's parents are read for: the group graph, what the
    consumer needs, and the build state a ROOT parent's slice is planned in."""

    group_graph: nx.DiGraph
    attrs: dict[str, GroupAttrs]
    built: dict[str, StrategyNode]
    environment: BuildEnvironment
    graph: ReferenceGraph
    history: V4History
    needed: set[str]
    # needed addresses no candidate outputs under their own name, provided by
    # their merged spelling (`src_label` for `source_label`)
    spelled_only: set[str]
    root_requests: dict[str, RootRequest]
    consumer: GroupAttrs
    slices_roots: bool
    complete_partials: bool
    staged_conditions: list[BuildWhereClause] | None
    feeder_cache: "_CleanFeederCache | None"
    arms_delivered: bool


def _provides(reads: _ParentReads, pgid: str, node: StrategyNode) -> set[str]:
    if isinstance(node, FilterNode) and node.conditions is not None:
        return set(reads.attrs[pgid].primary_members) & reads.needed
    return {
        address
        for o in node.output_concepts
        for address in (o.address, *(set(o.pseudonyms) & reads.spelled_only))
        if address in reads.needed
    }


def _slice_addresses(reads: _ParentReads, parent_outputs: set[str]) -> set[str]:
    slice_addresses = reads.needed & parent_outputs
    # A scoped-relation member this scan carries for its MATE (the rowset
    # handle the merge joins on) is rendered from the mate's own column, so
    # the slice keeps that column even though the consumer never named it.
    for address in sorted(slice_addresses):
        slice_addresses |= _relation_mates(address, reads.environment) & parent_outputs
    return slice_addresses


def _carries_wrong_side(reads: _ParentReads, dropped: set[str]) -> bool:
    """A shared ROOT carrying the WRONG SIDE of a relation this consumer reads from its mate: under `union join a = rs.b`, a consumer of
    `rs.b` needs the rowset's column, and the anchor's `a` is the same axis,
    so the merge pairs on it too and the join gains a key that matches
    nothing. Projection can't shed it (the two members are pseudonyms, so the
    shared CTE exposes the handle's alias whatever the outputs say); only a
    scan without the column will do."""
    environment = reads.environment
    relation_members = _statement_scoped_relation_members(environment)
    return any(
        address in relation_members
        and bool(_relation_mates(address, environment) & reads.needed)
        for address in dropped
    )


def _slice_request(
    reads: _ParentReads,
    pgid: str,
    slice_addresses: set[str],
    asked: RootRequest | None,
    absent: frozenset[str],
    solid: bool,
) -> RootRequest:
    # A conditioned scan outputs its WHERE's arguments beyond what it was
    # asked for, so a slice of just the asked-for columns is the parent's
    # own request: it prunes nothing (`_strict_leaf_subset_binds` counts
    # binders, not join paths).
    conditions = where_of(reads.attrs[pgid].condition_atoms)
    preexisting = asked.preexisting if asked else None
    # a slice is the parent's rows narrowed, so it is sourced under the
    # parent's own scope (under the consumer's, a span a region domain owns
    # is completed again, and the slice grows a join instead of losing
    # one), less what the consumer may not extend: an extent-free reader
    # of a parent that pads would group the padding and pair it back
    # null-safely (`_slice_scope`)
    # an aggregate's input slice may read one coalescing arm's rows
    arm_local = (
        reads.arms_delivered or reads.consumer.derivation == Derivation.AGGREGATE
    )
    return RootRequest(
        frozenset(slice_addresses),
        conditions,
        (
            _slice_scope(asked.scope, absent)
            if solid and asked
            else asked.scope if asked else reads.environment.span_scope
        ),
        preexisting=preexisting,
        arm_local=arm_local,
    )


def _build_slice(
    reads: _ParentReads, request: RootRequest, slice_addresses: set[str]
) -> StrategyNode | None:
    # Imported here: `v4_node_generators` imports this package for its
    # condition helpers, so a module-level import is a cycle.
    from trilogy.core.processing.v4_node_generators import build_node

    environment = reads.environment
    outputs = _concepts_at(environment, sorted(slice_addresses))
    with under_span_scope(environment, request.scope):
        return build_node(
            derivation=Derivation.ROOT,
            outputs=outputs,
            parents=[],
            environment=environment,
            conditions=request.conditions,
            preexisting_conditions=request.preexisting,
            complete_partials=reads.complete_partials,
            history=reads.history,
            g=reads.graph,
            staged_conditions=reads.staged_conditions,
            arm_local=request.arm_local,
        )


def _parent_for_consumer(
    reads: _ParentReads, pgid: str, node: StrategyNode
) -> StrategyNode:
    """The parent as its consumer reads it: a copy, or a ROOT re-sourced to
    the slice the consumer reads when that prunes a join."""
    attrs, environment = reads.attrs, reads.environment
    if attrs[pgid].derivation != Derivation.ROOT or not reads.slices_roots:
        return node.copy()
    # a planned region domain is read as built: a re-sourced slice is a fresh scan
    # holding no region, so the aggregate would compute its row-stream
    # arguments over the padded merge (`count(status)` counted the
    # customer with no order once the slice stopped hitting a stale cache)
    if _group_region_reads(reads.group_graph, attrs, pgid):
        return node.copy()
    parent_outputs = {concept.address for concept in node.output_concepts}
    slice_addresses = _slice_addresses(reads, parent_outputs)
    if not slice_addresses or slice_addresses == parent_outputs:
        return node.copy()
    carries_wrong_side = _carries_wrong_side(reads, parent_outputs - slice_addresses)
    slice_demand = slice_addresses | _row_argument_addresses(
        attrs[pgid].condition_atoms
    )
    asked = reads.root_requests.get(pgid)
    # a reader none of whose values exists on a region the parent pads
    # through a witness's own `~` reads a slice that pads none of it,
    # whatever it prunes
    absent = _absent_witness_spans(reads.consumer, environment.span_scope.keyspace)
    solid = (
        asked is not None
        and bool(absent - asked.scope.declined)
        and _pads_keys(node, reads.consumer)
    )
    # Adopt a narrower rebuild only when it strictly prunes the source set
    # (drops a join the slice no longer spans), or sheds a wrong side
    # (`_carries_wrong_side`). Otherwise re-deriving the same conditioned join
    # just to carry fewer columns is pure CTE duplication: share the
    # already-built ROOT and let column projection narrow it.
    if not (
        carries_wrong_side or solid or _strict_leaf_subset_binds(node, slice_demand)
    ):
        return node.copy()
    request = _slice_request(reads, pgid, slice_addresses, asked, absent, solid)
    if asked == request:
        return node.copy()
    sliced = _build_slice(reads, request, slice_addresses)
    if sliced is None:
        return node.copy()
    # weighed with its membership feeders wired, as `node` was: unwired,
    # the slice drops the feeders' scans from its leaf set and always
    # looks narrower, so every grouping consumer re-scans its own copy
    _wire_existence(sliced, reads.built, reads.feeder_cache)
    if not (
        carries_wrong_side
        or solid
        or set(_leaf_datasources(sliced)) < set(_leaf_datasources(node))
    ):
        return node.copy()
    return sliced


def _covers(
    reads: _ParentReads,
    gid: str,
    covered: tuple[str, StrategyNode],
    cover: tuple[str, StrategyNode],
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
            reads.attrs, reads.environment, pgid, node, other_pgid, other_node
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
        _covers(reads, gid, (pgid, node), other)
        and (
            pgid in nx.ancestors(reads.group_graph, other[0])
            or not _covers(reads, gid, other, (pgid, node))
        )
        for other in candidates
    )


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
        if not _covered_by_descendant(reads, gid, pgid, node, candidates)
    ]


def _raise_on_discarded_parent_atoms(
    gid: str, parent_group_ids: set[str], attrs: dict[str, GroupAttrs]
) -> None:
    """A ROOT re-plans its rows from the datasources and reads no parent's
    node, so a WHERE atom placed on a parent and not on the ROOT itself would
    silently vanish. A parent's intrinsic filters (a recursive terminal, the
    set behind a derived membership) are re-sourced with its concept."""
    own = attrs[gid].condition_atoms
    for pgid in sorted(parent_group_ids):
        missing = [a for a in attrs[pgid].condition_atoms if a not in own]
        if missing:
            raise ValueError(
                f"[v4] ROOT {gid} would discard the WHERE atom(s) {missing} "
                f"placed on its parent {pgid}. This is a planner bug: the "
                "condition was placed on a group the ROOT does not read."
            )


def _fold_constant_parents(
    parents: list[StrategyNode],
    needed: set[str],
    folded: dict[int, set[str]] | None = None,
) -> list[StrategyNode]:
    """Fold a constant-only parent into a non-constant sibling instead of
    cross-joining it ON 1=1. A constant is a literal rendered inline, valid in
    any projection, so its needed constants are appended to a sibling's outputs
    and the constant scan is dropped. Constants not in `needed` (the `by
    all_rows` grand-total marker) are just dropped. `folded` records what each
    sibling took on: a column it holds that no group of its own states."""
    if len(parents) <= 1:
        return parents
    targets = [p for p in parents if not _is_constant_only(p)]
    if not targets:
        return parents
    target = targets[0]
    dropped: set[int] = set()
    for p in parents:
        if not _is_constant_only(p):
            continue
        keep = [c for c in p.output_concepts if c.address in needed]
        if keep:
            widen_projection(target, keep)
            if folded is not None:
                folded.setdefault(id(target), set()).update(c.address for c in keep)
        dropped.add(id(p))
    return [p for p in parents if id(p) not in dropped]


def _is_constant_only(node: StrategyNode) -> bool:
    return bool(node.output_concepts) and all(
        c.derivation == Derivation.CONSTANT for c in node.output_concepts
    )


def _same_relation(left: StrategyNode, right: StrategyNode) -> bool:
    """Both nodes resolve to the same QueryDatasource, i.e. they render as one
    CTE. Resolution is cached on the node and happens anyway downstream."""
    return left.resolve().identifier == right.resolve().identifier


def _derives_from(node: StrategyNode, other: StrategyNode) -> bool:
    """True when `other` is the relation `node` was built on top of."""
    stack = list(node.parents)
    seen: set[int] = set()
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if current is other or _same_relation(current, other):
            return True
        stack.extend(current.parents)
    return False


def _drop_finer_passengers(
    parents: list[StrategyNode],
    needed: set[str],
    input_grain: frozenset[str],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
    environment: BuildEnvironment,
    columns: Sequence[set[str]],
    reads: Sequence[frozenset[str]],
) -> list[StrategyNode]:
    """An unfiltered row scan finer than an aggregate's input grain, beside
    parents supplying everything it would, adds only its multiplicity: a
    re-sum of the summary's `count(tree_id)` by `(city, species)` joined to
    the trees counts each partial once per tree. Never beside a region's rows:
    the scan may be what pairs a member the others lack. A scan the WHERE
    filters is a passenger too when a root beside it applies the same atoms:
    the rows it keeps are the keys the other already kept
    (`Rollup.filtered_passenger_multiplies`). `columns` are what each parent
    emits, as stated (`_emitted_columns`), and `reads` the regions each reads
    (`_planned_region_reads`)."""
    if any(reads):
        return parents
    held = {id(p): cols for p, cols in zip(parents, columns)}
    kept = list(parents)
    for parent in parents:
        gid = _origin_group(parent, origin)
        if (
            gid is None
            or attrs[gid].derivation != Derivation.ROOT
            or not _rows_finer_than(parent, input_grain, environment)
        ):
            continue
        others = [p for p in kept if p is not parent]
        if not _filter_applied_beside(parent, gid, others, attrs, origin):
            continue
        supplied = set().union(*(held[id(p)] for p in others))
        own = {o.address for o in parent.usable_outputs} & needed
        if others and own <= supplied:
            kept = others
    return kept


def _filter_applied_beside(
    parent: StrategyNode,
    gid: str,
    others: list[StrategyNode],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
) -> bool:
    """`parent`'s row filter, if any, is applied by a root among `others`."""
    atoms = attrs[gid].condition_atoms
    if not atoms and parent.conditions is None:
        return True
    if not atoms:
        return False
    for other in others:
        ogid = _origin_group(other, origin)
        if (
            ogid is not None
            and attrs[ogid].derivation == Derivation.ROOT
            and all(atom in attrs[ogid].condition_atoms for atom in atoms)
        ):
            return True
    return False


def _drop_ancestor_parents(
    parents: list[StrategyNode], reads: Mapping[int, frozenset[str]]
) -> list[StrategyNode]:
    """Drop a parent that IS the relation another parent derives from.

    The planner can hand a consumer both a derived node and the very relation
    that node was built on, e.g. a virt-filter projection plus the row scan it
    filters. Merging them joins a node back to its own source, and once the
    consumer binds the shared columns to the source side, that source becomes
    load-bearing: a full extra pass over the row-grain relation to re-read
    columns the derived node already carries.

    Sound because the descendant's rows are all built FROM the ancestor, so
    matching them back on their shared columns is a 1:1 self-lookup that can
    neither filter nor fan out. The `<=` guard makes that exact: the
    descendant must already expose every column the ancestor would contribute,
    so dropping it removes a join and nothing else. Never a region's rows: a
    descendant that paired the ancestor on solid keys holds fewer rows.
    `reads` are the regions each parent reads, off its group
    (`_region_reads_by_side`)."""
    if len(parents) <= 1:
        return parents
    dropped: set[int] = set()
    for ancestor in parents:
        if id(ancestor) in dropped:
            continue
        ancestor_outputs = {c.address for c in ancestor.output_concepts}
        for descendant in parents:
            if descendant is ancestor or id(descendant) in dropped:
                continue
            if not ancestor_outputs <= {c.address for c in descendant.output_concepts}:
                continue
            if not reads[id(ancestor)] <= reads[id(descendant)]:
                continue
            if not _derives_from(descendant, ancestor):
                continue
            dropped.add(id(ancestor))
            break
    return [p for p in parents if id(p) not in dropped]


def _is_row_preserving_filter(node: StrategyNode) -> bool:
    """A virt-filter projection: CASE-WHEN columns over its parents with no
    row-reducing WHERE or semijoin, so it emits exactly its parents' rows."""
    return (
        isinstance(node, FilterNode)
        and node.conditions is None
        and not node.existence_concepts
    )


def _merges_coalesced_sides(node: StrategyNode) -> bool:
    """A merge pairing the sides of a `union`/`full` relation holds every side's
    rows: no single sibling's rows render it (`union join ticket = rs.t` keeps
    the tickets the rowset never saw)."""
    if not isinstance(node, MergeNode) or len(node.parents) < 2:
        return False
    coalescing = node.environment.domain_graph.coalescing_relation_members()
    return any(o.address in coalescing for o in node.output_concepts)


def _relation_atoms(node: StrategyNode) -> list[BoolExpr]:
    """The atoms a scan applies as its datasource's own declared `where`: the
    relation's definition, which every scan of that datasource reads under,
    not a filter the scan imposes on a consumer's rows."""
    if (
        not isinstance(node, SelectNode)
        or node.datasource is None
        or node.datasource.where is None
    ):
        return []
    return list(decompose_condition(node.datasource.where.conditional))


def _rows_passed(
    node: StrategyNode,
    condition: BoolExpr | None,
    relation: list[BoolExpr] | None = None,
) -> bool:
    """Every atom of `condition` is one `node` applies or already holds, or an
    atom of `relation` (a scan's own declared `where`, see `_relation_atoms`)."""
    if condition is None:
        return True
    applied = [
        atom
        for clause in (node.conditions, node.preexisting_conditions)
        if clause is not None
        for atom in decompose_condition(clause)
    ] + (relation or [])
    return all(atom in applied for atom in decompose_condition(condition))


def _renders_no_less_completely(b: StrategyNode, a: StrategyNode) -> bool:
    """`b` may stand in for `a` only where every column `a` holds complete stays
    complete read off `b`'s parents. Read off a member declared a subset of it
    (`subset join buyers.id = id` renders `id` from `buyers.id`) a column is
    only as complete as the subset, and a sibling holding it partial cannot
    stand in for a complete binding."""
    would_be_partial = {
        c.address
        for c in get_all_parent_partial(a.output_concepts, b.parents, b.environment)
    }
    return not any(
        o.address in would_be_partial and o.address not in a.partial_lcl
        for o in a.output_concepts
    )


def _crosses_unsourced_barrier(
    concept: BuildConcept, available: set[str], seen: set[str] | None = None
) -> bool:
    """Deriving `concept` off `available` would recompute an aggregate's
    inner expression per row (the bare CASE, silently dropping the `avg()`),
    or a window over the deriving node's rows instead of its own."""
    if concept.address in available:
        return False
    seen = seen or set()
    if concept.address in seen:
        return False
    seen.add(concept.address)
    if concept.derivation in (Derivation.AGGREGATE, Derivation.WINDOW):
        return True
    return any(
        _crosses_unsourced_barrier(arg, available, seen)
        for arg in row_lineage_arguments(concept)
    )


def _hosts_folds(b: StrategyNode) -> bool:
    return isinstance(b, SelectNode) and not b.force_group and b.limit is None


@dataclass(frozen=True)
class _FoldHost:
    """A plain projection other parents may fold into: what its parents make
    available, the `union join` members and the regions it reads."""

    node: StrategyNode
    available: set[str]
    coalescing: set[str]
    regions: frozenset[str]


def _fold_host(b: StrategyNode, reads: Mapping[int, frozenset[str]]) -> _FoldHost:
    available = parent_output_addresses(b)
    coalescing = b.environment.domain_graph.coalescing_relation_members()
    return _FoldHost(b, available, coalescing, reads[id(b)])


def _is_row_shape_barrier(a: StrategyNode, b: StrategyNode) -> bool:
    """Never dissolve a row-shape barrier into a row sibling. Foldable: a
    SelectNode or non-grouping MergeNode whose WHERE, if any, `b`'s rows
    already passed, or a row-preserving FilterNode (a CASE-WHEN virt-filter
    with no row-reducing WHERE or semijoin)."""
    return (
        a.force_group
        or a.limit is not None
        or not _rows_passed(b, a.conditions, _relation_atoms(a))
        or not (isinstance(a, (SelectNode, MergeNode)) or _is_row_preserving_filter(a))
    )


def _host_renders(host: _FoldHost, a: StrategyNode) -> bool:
    # A `union join` mate answers for the member only on its own side's rows:
    # the other side's keys are what `a` contributes.
    if any(
        o.address in host.coalescing and o.address not in host.available
        for o in a.output_concepts
    ):
        return False
    if any(_crosses_unsourced_barrier(o, host.available) for o in a.output_concepts):
        return False
    if not all(renders_at(host.node, o, host.available) for o in a.output_concepts):
        return False
    return _renders_no_less_completely(host.node, a)


def _folds_into(
    a: StrategyNode,
    host: _FoldHost,
    reads: Mapping[int, frozenset[str]],
    coalesced_merges: set[int],
    dropped: set[int],
) -> bool:
    if a is host.node or id(a) in dropped or not a.output_concepts:
        return False
    if reads[id(a)] != host.regions or _is_row_shape_barrier(a, host.node):
        return False
    if any(
        o.derivation == Derivation.ROWSET for o in host.node.output_concepts
    ) and any(o.derivation != Derivation.ROWSET for o in a.output_concepts):
        return False
    return id(a) not in coalesced_merges and _host_renders(host, a)


def _fold_passthrough_parents(
    parents: list[StrategyNode],
    reads: Mapping[int, frozenset[str]],
    absorbed: dict[int, list[StrategyNode]] | None = None,
) -> list[StrategyNode]:
    """Absorb a parent into a row-preserving sibling that can render it;
    `absorbed` takes each survivor's absorbed parents, by the survivor's id.
    Only parents reading the same regions fold, as `reads` states them off
    their groups (`_region_reads_by_side`).

    When a plain projection B (a non-grouping SelectNode) can render every one
    of another parent A's outputs from B's own source (each output is either
    directly available off B's parents or derivable from columns that are), B
    takes A's columns and A is dropped, instead of cross-joining two views of
    the same scan on `1=1`.

    A real row-shape barrier A is never dissolved: its rows are an aggregate,
    window, or row-reducing semijoin, not a row-wise re-derivable projection. A
    finer-grain sibling can spuriously look able to "render" a global
    aggregate's output by recomputing the aggregate's inner expression (the
    bare CASE, silently dropping the `avg()`). Only a row-preserving
    contributor is foldable: a SelectNode or plain (non-grouping) MergeNode
    such as a multi-table root scan, whose WHERE B's rows already passed, or a
    virt-filter FilterNode (a CASE-WHEN projection with no row-reducing
    WHERE/semijoin).

    Widen B's OUTPUT with A's outputs and B's INPUT with A's inputs (the source
    columns A consumed). `resolve_concept_map` then sources a passthrough from
    the parent (it's an input) and derives the rest inline from those inputs."""

    dropped: set[int] = set()
    coalesced_merges = {id(a) for a in parents if _merges_coalesced_sides(a)}
    for b in parents:
        if id(b) in dropped or not _hosts_folds(b):
            continue
        host = _fold_host(b, reads)
        for a in parents:
            if not _folds_into(a, host, reads, coalesced_merges, dropped):
                continue
            widen_projection(
                b,
                a.output_concepts,
                input_candidates=[*a.input_concepts, *a.output_concepts],
                available_addresses=host.available,
            )
            dropped.add(id(a))
            if absorbed is not None:
                absorbed.setdefault(id(b), []).append(a)
    return [p for p in parents if id(p) not in dropped]


def _elide_single_parent_passthrough(node: StrategyNode) -> StrategyNode:
    """Collapse one level of pure projection into its parent. Called both as a
    group's node is published (consumers copy from `built`, so the shape they
    see is the shape they plan against) and bottom-up over the assembled tree
    by `_elide_passthrough_tree` for the passthroughs post-publication mutation
    creates. Neither call site subsumes the other."""
    if not isinstance(node, SelectNode):
        return node
    if (
        node.datasource is not None
        or len(node.parents) != 1
        or node.conditions is not None
        or node.preexisting_conditions is not None
        or node.ordering is not None
        or node.limit is not None
        or node.existence_concepts
        or node.force_group
    ):
        return node
    parent = node.parents[0]
    # A UNION output is rendered by member-substitution from sibling columns of
    # the parent scan; collapsing the projection into the scan drops those
    # member columns (set_output_concepts keeps only the union outputs) and the
    # union concept then renders as a bare, undefined column.
    if any(c.derivation == Derivation.UNION for c in node.output_concepts):
        return node
    visible = {concept.address for concept in parent.usable_outputs}
    if not node.output_concepts:
        return node
    if any(concept.address not in visible for concept in node.output_concepts):
        return node
    if any(concept.address not in visible for concept in node.input_concepts):
        return node
    collapsed = parent.copy()
    collapsed.set_output_concepts(UniqueList(node.output_concepts), rebuild=False)
    collapsed.hidden_concepts = set(node.hidden_concepts)
    collapsed.partial_concepts = collapsed.derive_partials(list(node.partial_concepts))
    collapsed.nullable_concepts = list(node.nullable_concepts)
    collapsed.rollup_concepts = list(node.rollup_concepts)
    # the region contract is the projection's (a rowset boundary that is a
    # region's domain), not what it projects from
    collapsed.region_spans = node.region_spans
    # so does the group tag: the collapsed node is published as the group's
    if collapsed.origin_group is None:
        collapsed.origin_group = node.origin_group
    collapsed.resolution_cache = None
    return collapsed


def _elide_passthrough_tree(
    node: StrategyNode, seen: dict[int, StrategyNode] | None = None
) -> StrategyNode:
    seen = seen or {}
    node_id = id(node)
    if node_id in seen:
        return seen[node_id]
    original = node.parents
    _replace_parents(
        node, [_elide_passthrough_tree(parent, seen) for parent in original]
    )
    # a resolution stays valid while every parent is the same, still-resolved node
    if any(
        new is not old or new.resolution_cache is None
        for old, new in zip(original, node.parents)
    ):
        node.resolution_cache = None
    collapsed = _elide_single_parent_passthrough(node)
    seen[node_id] = collapsed
    return collapsed


def _row_lineage_closure(concept: BuildConcept) -> list[BuildConcept]:
    return list(iter_row_lineage(concept))


def _output_spelling(
    concept: BuildConcept, outputs: dict[str, BuildConcept]
) -> BuildConcept | None:
    """The output naming `concept`'s column: itself, or a merge twin."""
    if concept.address in outputs:
        return outputs[concept.address]
    return next((o for o in outputs.values() if concept.address in o.pseudonyms), None)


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


def _aggregate_row_preserving_input_addresses(
    outputs: list[BuildConcept], partials: Mapping[str, BuildConcept]
) -> set[str]:
    addresses: set[str] = set()
    for concept in outputs:
        for input_concept in _aggregate_row_preserving_inputs(concept, partials):
            addresses.update(arg.address for arg in _row_lineage_closure(input_concept))
    return addresses


def _group_filter_has_existence(
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    gid: str,
) -> bool:
    for addr in attrs[gid].primary_members:
        concept = _concept_at(environment, addr)
        if not concept or not isinstance(concept.lineage, BuildFilterItem):
            continue
        if any(concept.lineage.where.existence_arguments):
            return True
    return False


def _group_renderable_from(
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    gid: str,
    available: set[str],
) -> bool:
    for addr in attrs[gid].primary_members:
        concept = _concept_at(environment, addr)
        if (
            concept is None
            or lineage_crosses_row_shape_barrier(concept)
            or not concept_satisfiable(concept, available)
        ):
            return False
    return True


def _row_content(arg: BuildConcept) -> BuildConcept:
    lineage = arg.lineage
    if isinstance(lineage, BuildFilterItem) and isinstance(
        lineage.content, BuildConcept
    ):
        return lineage.content
    return arg


def _aggregate_inputs_are_row_preserving(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    partials: Mapping[str, BuildConcept],
) -> bool:
    row_preserving_inputs: list[BuildConcept] = []
    for concept in outputs:
        if concept.address not in primary_addrs:
            continue
        if not isinstance(concept.lineage, BuildAggregateWrapper):
            continue
        for arg in sourced_function_arguments(concept, partials):
            # Only a top-level row-preserving BuildConcept arg lets the aggregate
            # skip input-grain normalization. Collecting the leaves of an inline
            # function arg (`sum(a - coalesce(b, 0))`) would skip normalization
            # even when the parent rows aren't yet at the aggregate's input
            # grain: miscounts, and a renamed ROLLUP key desyncs from its GROUP BY.
            if not isinstance(arg, BuildConcept):
                return False
            if (
                arg.derivation not in ROW_PRESERVING_AGGREGATE_INPUT_DERIVATIONS
                or lineage_crosses_row_shape_barrier(arg)
            ):
                return False
            row_preserving_inputs.append(arg)
    if not row_preserving_inputs:
        return False
    # All-ROOT inputs are raw scan columns: the parent emits rows at the
    # datasource's natural (line) grain, which is usually FINER than the
    # aggregate's input grain (e.g. `count(order_number)` reads item|order line
    # rows). Skipping normalization would aggregate the un-deduped rows and
    # over-count, so force it: the inputs are regrouped to the aggregate's
    # input grain first.
    # A FILTER over a ROOT content is the same case: the filtered copy renders
    # as a per-row CASE, so the rows still arrive at the scan's line grain.
    # Classify the arg by its CONTENT's derivation. A KEY-purpose content is
    # one step further: aggregating a key ranges over the key's distinct
    # domain, but a DERIVED key (BASIC over row columns) is computed per scan
    # row, so its rows also arrive at line grain.
    if all(
        _row_content(arg).derivation == Derivation.ROOT
        or _row_content(arg).purpose == Purpose.KEY
        for arg in row_preserving_inputs
    ):
        return False
    available = _output_addresses(parents)
    return all(concept_satisfiable(arg, available) for arg in row_preserving_inputs)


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


def _named_argument(argument: BuildFunction) -> BuildConcept:
    """A concept standing in for an inline aggregate argument, so the solid
    rows can carry its value through the join that pads them."""
    name = generate_concept_name(argument)
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=argument.output_datatype,
        purpose=Purpose.PROPERTY,
        build_is_aggregate=False,
        derivation=Derivation.BASIC,
        lineage=argument,
        grain=BuildGrain(
            components={
                component
                for read in argument.concept_arguments
                if read.grain is not None
                for component in read.grain.components
            }
        ),
    )


def _name_inline_arguments(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    region_spans: frozenset[str],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], frozenset[str]]:
    """Stand a concept in for each inline aggregate argument that takes a
    value on a padded row of a region joined on `region_spans` (`sum(coalesce(
    amount, 0))` under a ROLLUP the region's rows enter below), and return the
    rewritten outputs with the addresses named. `_project_basic_aggregate_inputs`
    then computes them on the solid rows, as it does a named argument."""
    keyspace = environment.span_scope.keyspace
    regions = keyspace.live_regions_within(region_spans)
    named: dict[int, BuildConcept] = {}
    rewritten: list[BuildConcept] = []
    for concept in outputs:
        if concept.address not in primary_addrs or not isinstance(
            concept.lineage, BuildAggregateWrapper
        ):
            rewritten.append(concept)
            continue
        taking = [
            argument
            for region in regions
            for argument in inline_arguments_taking_a_value(
                concept, region, keyspace, environment
            )
            if nameable(argument)
        ]
        if taking:
            for argument in taking:
                named.setdefault(id(argument), _named_argument(argument))
            function = dc_replace(
                concept.lineage.function,
                arguments=[
                    named.get(id(argument), argument)
                    for argument in concept.lineage.function.arguments
                ],
            )
            concept = dc_replace(
                concept, lineage=dc_replace(concept.lineage, function=function)
            )
        rewritten.append(concept)
    return rewritten, frozenset(c.address for c in named.values())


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


def _projects_aggregate_inputs(
    parents: list[StrategyNode], region_spans: frozenset[str]
) -> bool:
    """A sole merge parent, or beside a region domain a sole plain scan."""
    return len(parents) == 1 and (
        isinstance(parents[0], MergeNode)
        or bool(
            region_spans
            and isinstance(parents[0], (SelectNode, UnionNode))
            and not parents[0].force_group
        )
    )


def _aggregate_parent_available(parent: StrategyNode) -> set[str]:
    available = {output.address for output in parent.output_concepts}
    if isinstance(parent, SelectNode):
        available |= renderable_addresses(parent)
    elif isinstance(parent, UnionNode):
        # each arm computes the input from its own scan (`widen_projection`)
        available |= set.intersection(
            *(renderable_addresses(arm) for arm in parent.parents)
        )
    return available


def _named_basics_between(
    to_widen: list[BuildConcept], named: frozenset[str], available: set[str]
) -> list[BuildConcept]:
    """A BASIC between a named argument and the parent's columns
    (`amount_or_zero` under `amount_or_zero + 1`) is no node of the plan
    either: it renders in the same projection."""
    return unique(
        [
            lineage
            for concept in to_widen
            if concept.address in named
            for lineage in _row_lineage_closure(concept)
            if lineage.derivation == Derivation.BASIC
            and lineage.address not in available
            and lineage.address != concept.address
        ],
        "address",
    )


def _widen_aggregate_inputs(
    parent: StrategyNode,
    to_widen: list[BuildConcept],
    available: set[str],
    parent_outputs: set[str],
) -> None:
    # what the parent computes itself is read off its own projection, never
    # handed to it as an input
    computed = parent_outputs - {c.address for c in parent.input_concepts}
    widen_projection(
        parent,
        to_widen,
        input_candidates=(
            lineage for concept in to_widen for lineage in _row_lineage_closure(concept)
        ),
        available_addresses=available - computed,
    )


def _project_basic_aggregate_inputs(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    planned: set[str],
    environment: BuildEnvironment,
    region_spans: frozenset[str],
    named: frozenset[str] = frozenset(),
) -> list[StrategyNode]:
    """Project scalar aggregate inputs without exposing the merge's join inputs.
    Whether the parent can compute them is read off what the aggregate's
    planned inputs render (`planned`), not off the built parent.

    `region_spans`: the parent is the solid row stream beside a region domain
    (so a plain scan is projected too, and the spans it joins the domain on
    are kept). Its BASIC arguments are computed on the solid rows and the
    domain's rows pad them NULL, instead of being re-derived over the padded
    rows (`count(status)` must not count the customer with no order)."""
    if not _projects_aggregate_inputs(parents, region_spans):
        return parents
    scalar_inputs = _aggregate_scalar_inputs(
        outputs, primary_addrs, region_spans, named, environment
    )
    if not scalar_inputs:
        return parents
    parent = parents[0].copy()
    available = _aggregate_parent_available(parent)
    if not all(concept_satisfiable(concept, planned) for concept in scalar_inputs):
        return parents
    # one the parent already computes is not an input to hand it
    parent_outputs = {o.address for o in parent.output_concepts}
    to_widen = [
        concept for concept in scalar_inputs if concept.address not in parent_outputs
    ]
    between = _named_basics_between(to_widen, named, available)
    to_widen = between + to_widen
    if to_widen:
        _widen_aggregate_inputs(parent, to_widen, available, parent_outputs)
    keep = _aggregate_input_keep(outputs, primary_addrs, scalar_inputs)
    keep |= set(region_spans) | {concept.address for concept in between}
    projected = assume_unique(
        [concept for concept in parent.output_concepts if concept.address in keep]
    )
    if not projected:
        return parents
    parent.set_output_concepts(projected)
    return [parent]


def _equality_pinned_addresses(condition: BoolExpr | None) -> set[str]:
    """Addresses a conjunctive condition pins to a single literal
    (`channel = 'STORE'`). A pinned column is single-valued and non-null on
    every row that passes, so it cannot contribute distinct rows to a grain
    that omits it."""
    if condition is None:
        return set()
    pinned: set[str] = set()
    for atom in decompose_condition(condition):
        if (
            not isinstance(atom, BuildComparison)
            or atom.operator != ComparisonOperator.EQ
        ):
            continue
        for concept_side, literal_side in (
            (atom.left, atom.right),
            (atom.right, atom.left),
        ):
            if isinstance(concept_side, BuildConcept) and isinstance(
                literal_side, (str, int, float, bool, date, datetime)
            ):
                pinned.add(concept_side.address)
    return pinned


def _unnested_addresses(node: StrategyNode, repeating: bool = False) -> set[str]:
    """Addresses of elements unnested below `node`; with `repeating`, only those
    of a list not declared `::unique`."""
    return {
        address
        for n in _iter_strategy_nodes(node)
        if isinstance(n, UnnestNode)
        for c in n.unnest_concepts
        if not (repeating and _unnests_unique_list(c))
        for address in (c.address, *c.pseudonyms)
    }


def _unnests_unique_list(concept: BuildConcept) -> bool:
    args = concept.lineage.concept_arguments if concept.lineage else []
    return len(args) == 1 and holds_unique_elements(args[0].datatype)


def _pairs_repeated_elements(keys: set[str], node: StrategyNode) -> bool:
    """Rows of a parent row and one of its list's elements repeat once per
    repeat in the list (`[1, 1]`), so they are never unique on a grain of the
    row's key and the element (`Cover.repeated_element_counts_once`). A
    literal list has no parent row: its repeats are rows of their own, and a
    list declared `::unique` has none (`Cover.unique_list_pairs_are_distinct`)."""
    elements = keys & _unnested_addresses(node)
    return bool(keys & _unnested_addresses(node, repeating=True)) and bool(
        keys - elements
    )


def _subtree_pinned_addresses(
    node: StrategyNode, seen: set[int] | None = None
) -> set[str]:
    """Literal-pinned addresses that hold on every row `node` emits.

    A pin keeps holding downstream through row-preserving or row-reducing
    shapes (select/filter/group/window) and through joins for children on a
    preserved side (each output row embeds one of their rows). It does NOT
    survive a union (other arms are unpinned) or null-extension (an outer
    join's non-preserved side), so those pins are dropped. At a join, a
    child's pin counts only when every sibling exposing the same address
    also pins it non-extended; otherwise the merged column may bind to the
    unpinned (or NULL-padded) source."""
    seen = seen or set()
    if id(node) in seen:
        return set()
    seen.add(id(node))
    pinned = _equality_pinned_addresses(node.conditions)
    if not isinstance(node, (SelectNode, GroupNode, FilterNode, WindowNode, MergeNode)):
        return pinned
    if isinstance(node, MergeNode):
        extended: set[str] = set()
        # A RIGHT_OUTER/FULL with an implicit (None) left side extends the
        # whole accumulated left, so treat every child but the named right
        # side as extended (a superset of the true accumulation: safe).
        implicit_left_rights: list[str] = []
        for join in node.resolve().joins:
            if not isinstance(join, Join):
                continue
            if join.join_type in (JoinType.LEFT_OUTER, JoinType.FULL):
                extended.add(join.right.identifier)
            if join.join_type in (JoinType.RIGHT_OUTER, JoinType.FULL):
                if join.left is None:
                    implicit_left_rights.append(join.right.identifier)
                else:
                    extended.add(join.left.identifier)
        child_pins: list[set[str]] = []
        child_outputs: list[set[str]] = []
        for parent in _row_source_parents(node):
            identifier = parent.resolve().identifier
            null_extended = identifier in extended or any(
                identifier != right for right in implicit_left_rights
            )
            child_pins.append(
                set() if null_extended else _subtree_pinned_addresses(parent, seen)
            )
            child_outputs.append({c.address for c in parent.output_concepts})
        for i, pins in enumerate(child_pins):
            for addr in pins:
                if all(
                    addr not in outputs or addr in child_pins[j]
                    for j, outputs in enumerate(child_outputs)
                    if j != i
                ):
                    pinned.add(addr)
        return pinned
    for parent in _row_source_parents(node):
        pinned |= _subtree_pinned_addresses(parent, seen)
    return pinned


def _keyed_finer(
    concept: BuildConcept, grain: set[str], environment: BuildEnvironment
) -> bool:
    """A filtered column claims the select's grain and holds a value per row
    it filters: its keys say so (`Windows.filtered_passenger_repeats_groups`)."""
    keys = concept.keys or set()
    return (
        concept.derivation == Derivation.FILTER
        and bool(keys)
        and not build_fd_determines_all(environment, grain, keys)
    )


def _at_or_above(
    concept: BuildConcept, grain: set[str], environment: BuildEnvironment
) -> bool:
    """A value the window's grain determines rides through its group:
    `max(height) by tree_form` beside a window over `species` is one value
    per species, though `tree_form` is no component of that grain. So does
    the column itself where the grain fixes it, the test FINAL elects a
    passthrough on (`_fold_descendant_contributors`): a rowset key carrying a
    grain of its own (`r.tag` at `r.tag, r.v2`) under a window over its
    partner's rows."""
    components = concept.grain.components
    return (
        components <= grain
        or build_fd_determines_all(environment, grain, components)
        or build_fd_determines_all(environment, grain, {concept.address})
    )


def _window_rows_at_grain(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    """A window ranks the distinct rows at the grain of what it reads. A
    parent finer than that (fact rows brought in only to compute a coarser
    aggregate the window orders by) repeats each row once per fact row, so it
    is grouped first. The group keeps every parent column at or above that
    grain, which a later pass may carry through the window."""
    needed = {c.address: c for c in outputs}
    supplied = _output_addresses(parents)
    for concept in outputs:
        # a value a parent hands over is read as itself: the column a
        # filtered or derived key was read off is no key of the window's rows
        # (`Filters.source_column_splits_null_group`)
        if concept.lineage is not None and concept.address not in supplied:
            needed |= {a.address: a for a in concept.lineage.concept_arguments}
    # the window's own grain: `rank(g)` ranks the distinct `g`, though `g`
    # (a property of `id`) sits at `id`
    grain = {
        component
        for concept in outputs
        if concept.derivation == Derivation.WINDOW and not concept.grain.abstract
        for component in concept.grain.components
    } or {
        component
        for concept in needed.values()
        if not concept.grain.abstract
        for component in concept.grain.components
    }
    kept = unique(
        [
            concept
            for parent in parents
            for concept in parent.output_concepts
            if concept.address in needed
            or concept.grain.abstract
            or (
                _at_or_above(concept, grain, environment)
                and not _keyed_finer(concept, grain, environment)
            )
        ],
        "address",
    )
    addresses = {concept.address for concept in kept}
    _show_hidden(parents, addresses)
    if all(
        build_fd_determines_all(
            environment, addresses, parent.resolve().grain.components
        )
        for parent in parents
    ):
        return parents
    return [
        GroupNode(
            output_concepts=kept,
            input_concepts=kept,
            environment=environment,
            parents=parents,
        )
    ]


def _show_hidden(parents: list[StrategyNode], addresses: set[str]) -> None:
    """A key of the window's rows a parent hides (a WHERE's merge hides the
    row key it joined on) is still a column the group reads."""
    for parent in parents:
        shown = parent.hidden_concepts & addresses
        if shown:
            parent.hidden_concepts -= shown
            parent.rebuild_cache()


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


def _at_input_grain(
    parent: StrategyNode,
    keys: set[str],
    environment: BuildEnvironment,
    seen: set[int] | None = None,
) -> bool:
    seen = seen or set()
    if id(parent) in seen:
        return False
    seen.add(id(parent))
    if _pairs_repeated_elements(keys, parent):
        return False
    resolved_grain = parent.resolve().grain.components
    unresolved = [
        component
        for component in resolved_grain
        if component not in keys
        and not strict_fd_determines(environment, keys, component)
    ]
    # A leftover component the stream pins to a single literal
    # (`channel = 'STORE'` under an all-channel union) can't split any
    # input-grain key group, so the rows are still unique at the input
    # grain without it. An unnested element can: a list repeats a value
    # (`[3, 3]`), so its rows are unique only on the element's ordinal.
    if not unresolved or set(unresolved) <= (
        _subtree_pinned_addresses(parent) - _unnested_addresses(parent)
    ):
        return True
    rows = _row_source_parents(parent)
    if isinstance(parent, SelectNode) and parent.force_group is False:
        return len(rows) == 1 and _at_input_grain(rows[0], keys, environment, seen)
    if isinstance(parent, MergeNode) and parent.force_group is not True:
        grained = [
            candidate
            for candidate in parent.parents
            if candidate.resolve().grain.components
        ]
        if len(grained) == 1:
            return _at_input_grain(grained[0], keys, environment, seen)
    return False


def _repeat_blind(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    partials: Mapping[str, BuildConcept],
) -> bool:
    """Every aggregate computed here reads its input's set of row values: a row
    repeated finer than the input grain changes none (`ValueSet.value_set_min_exact`).
    An inner aggregate's rows are no such set: the input grain completes them."""
    computed = [c for c in outputs if c.address in primary_addrs]
    return bool(computed) and all(
        isinstance(c.lineage, BuildAggregateWrapper)
        and c.lineage.function.operator in REPEAT_BLIND_AGGREGATES
        and not any(
            _scalar_of_aggregate(arg)
            for arg in _parent_supplied_args(c, primary_addrs, partials)
        )
        for c in computed
    )


def _parents_already_at_input_grain(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    input_grain: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """True when the parents already emit one row per aggregate-input-grain key,
    so the input-grain normalization GROUP is a no-op.

    When the SELECT sources its rows from the dimension keyed by the input
    grain, the rows are already unique at that grain, so deduping them is pure
    SQL bloat. Proven by resolving each parent's physical row grain and
    checking every component is functionally determined by the input-grain
    keys: fixing the input grain fixes the row. A finer parent key that the
    input grain does NOT determine (a per-item key under a per-order count)
    keeps the normalization, so a fact-line scan is still regrouped before
    aggregation.

    Never fires for non-standard grouping (ROLLUP/CUBE/GROUPING_SETS): those need
    the explicit normalization GROUP so a renamed grouping key stays in sync with
    its GROUP BY clause."""
    if not input_grain:
        return False
    if any(environment.pass_of(c) is not None for c in outputs):
        return False
    keys = set(input_grain)

    return all(_at_input_grain(parent, keys, environment) for parent in parents)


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


def _widen_passthrough_group(
    group: StrategyNode, join_key_concepts: list[BuildConcept]
) -> None:
    group_outputs = {o.address for o in group.output_concepts}
    # `inner` must rebuild per key (it is `group`'s parent, so a stale QDS would
    # be what `group` resolves against); `group` itself only needs one at the end.
    group_dirty = False
    for concept in join_key_concepts:
        if concept.address in group_outputs:
            continue
        for inner in group.parents:
            # `force_group` on the inner scan is fine here: the wrapping
            # GroupNode being widened performs the dedup either way.
            if not _widen_scan_chain(inner, concept):
                continue
            group_dirty |= widen_projection(
                group, [concept], input_candidates=[concept], rebuild=False
            )
            group_outputs.add(concept.address)
            break
    if group_dirty:
        group.rebuild_cache()


def _mangled_rowset_content_addresses(environment: BuildEnvironment) -> set[str]:
    """Addresses of the hidden per-rowset alias concepts a rowset body's renamed
    outputs materialize (`select aid as k` stores `local._rs_k`; see
    ``SemanticState.mangle_rowset_alias``). These are internals of the rowset;
    an un-renamed output's content is the base concept itself and is excluded.
    Their auto-pseudonym back to the authored source is rename plumbing, not a
    join axis."""
    out: set[str] = set()
    for concept in [
        *environment.concepts.values(),
        *environment.alias_origin_lookup.values(),
    ]:
        content = handle_content(concept)
        name = rowset_of(concept)
        if content is not None and name is not None and body_minted(content, name):
            out.add(content.address)
    return out


def _carried_handle_is_partial(
    environment: BuildEnvironment, concept: BuildConcept, available: set[str]
) -> bool:
    """A rowset handle carried onto a non-rowset scan is a PARTIAL binding
    when the scan's own member of the handle's scoped relation spans only
    part of the handle's domain: the member is a declared SUBSET side, or the
    relation is coalescing (`union`) so any single arm under-covers the axis.
    The anchor of a subset relation still carries the handle complete. Without
    the marking the scan's spelling of the handle reads as a full binding, the
    boundary dedups away as extraneous, and the readback adopts the scan's own
    key domain."""
    if concept.derivation != Derivation.ROWSET:
        return False
    subset_sides = environment.domain_graph.subset_sources()
    coalescing = environment.domain_graph.coalescing_relation_members()
    for canonical, members in environment.scoped_join_key_groups.items():
        if concept.address != canonical and concept.address not in members:
            continue
        bound = ((members | {canonical}) - {concept.address}) & available
        if not bound:
            continue
        if bound & subset_sides or members & coalescing:
            return True
    return False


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


def _carry_reads_a_set(concept: BuildConcept, parent: StrategyNode) -> bool:
    """Synthesizing ``concept`` on ``parent`` probes a set by address, and the
    rows the parent reads passed a condition probing a set of that address. A
    set's text is two sets where a WHERE reads every row and a select target
    the rows it kept (`Filters.kept_set_is_no_where_set`): the probe would read
    the WHERE's (`Filters.carried_key_reads_kept_set`)."""
    probed = set().union(
        *(lineage_existence_parts(c)[0] for c in iter_row_lineage(concept))
    )
    return bool(probed) and not probed.isdisjoint(_ancestor_sets(parent))


def _ancestor_sets(node: StrategyNode) -> set[str]:
    """The sets a condition gating the rows `node` reads probes."""
    out: set[str] = set()
    seen: set[int] = set()
    stack = list(node.parents)
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if current.conditions is not None:
            out |= {
                c.address
                for group in current.conditions.existence_arguments
                for c in group
            }
        stack.extend(current.parents)
    return out


def _join_key_concepts(
    parents: list[StrategyNode], environment: BuildEnvironment, addresses: set[str]
) -> list[BuildConcept]:
    sibling_outputs: dict[str, BuildConcept] = {}
    for parent in parents:
        for concept in parent.output_concepts:
            sibling_outputs.setdefault(concept.address, concept)
    out: list[BuildConcept] = []
    for address in sorted(addresses):
        join_key = sibling_outputs.get(address) or _concept_at(environment, address)
        if join_key is not None:
            out.append(join_key)
    return out


def _owed_keys(
    parent: StrategyNode, keys: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """The planned keys `parent` must be widened to: an alias of a column it
    holds is the same column (`team_id` beside `game_tall_team_id`). Only a
    rename: a merged or related name can differ in rows or NULLs."""
    held = {o.address for o in parent.output_concepts}
    return frozenset(
        k
        for k in keys
        if k in held
        or not (
            (c := environment.concepts.get(k)) is not None
            and (renamed := _renamed_addresses(c)) is not None
            and renamed <= held
        )
    )


def _carry_planned_keys(
    parents: list[StrategyNode],
    origin: dict[int, str],
    plan: JoinPlan,
    environment: BuildEnvironment,
    sides: Sequence[frozenset[str]] | None = None,
) -> None:
    """Widen each parent with the keys its own side of its planned pairings
    holds and its consumer's contract asks it to carry. An expression relation member two parents pair on is a
    planned key, so it is carried with them. `sides` are the groups each
    parent holds; a side merged below owes what its groups pair on here."""
    if len(parents) <= 1:
        return
    if sides is None:
        sides = [_origin_singleton(p, origin) or frozenset() for p in parents]
    crossing = plan.across(sides)
    for parent, members in zip(parents, sides):
        owed = (
            plan.owed_by(next(iter(members)))
            if len(members) == 1
            else frozenset().union(*(crossing.owed_by(gid) for gid in members))
        )
        if not (keys := _owed_keys(parent, owed, environment)):
            continue
        concepts = _join_key_concepts(parents, environment, set(keys))
        # a gate that hid the key it was joined on still holds the column
        hidden = [
            c
            for c in parent.output_concepts
            if c.address in keys and c.address in parent.hidden_concepts
        ]
        if hidden:
            parent.unhide_output_concepts(hidden)
        _carry_join_keys([parent], concepts, environment)
        # a merge whose scans were built without a stored key reads it off the
        # scan; a derived key re-derived below would mean another relation's
        held = {o.address for o in parent.output_concepts}
        for concept in concepts:
            if (
                concept.address not in held
                and concept.derivation == Derivation.ROOT
                and not parent.force_group
            ):
                _widen_scan_chain(parent, concept, environment=environment)


@dataclass(frozen=True)
class _KeySources:
    """Where `_project_planned_keys` finds a parent's planned keys: the plan,
    its sibling sides, built producers (`gated` ones keep a condition's rows)
    and a scan `source`."""

    parents: list[StrategyNode]
    plan: JoinPlan
    environment: BuildEnvironment
    producers: Sequence[StrategyNode]
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None
    gated: Collection[int]
    # the authored relations' members
    authored: frozenset[str]


def _rendered_planned_keys(
    parent: StrategyNode,
    owed: list[BuildConcept],
    outputs: set[str],
    authored: frozenset[str],
) -> list[BuildConcept]:
    """The owed keys a projection over `parent` renders off its outputs."""
    # a projection only stands in for the in-place widening an aggregate
    # cannot take; anything widenable already declined what it skipped
    return [
        c
        for c in owed
        if isinstance(parent, GroupNode)
        and c.address not in authored
        and concept_satisfiable(c, outputs)
        and not _carry_needs_own_node(c, outputs)
    ]


def _planned_key_lookups(
    ks: _KeySources,
    parent: StrategyNode,
    owed: list[BuildConcept],
    rendered: list[BuildConcept],
    outputs: set[str],
) -> list[tuple[StrategyNode, frozenset[str]]]:
    """A lookup per owed key the parent's rows determine but do not render."""
    environment = ks.environment
    # what the parent's rows determine: its outputs, and a column pinned
    # to one literal on every row (`city = 'X'`), a constant there
    determined = (
        strict_fd_closure(
            environment, frozenset(outputs | _subtree_pinned_addresses(parent))
        )
        if len(owed) > len(rendered)
        else frozenset()
    )
    # an authored relation's member or a rowset handle pairs as authored,
    # never through a producer of it or a rendering off its mate's column
    return [
        lookup
        for c in owed
        if c not in rendered
        and c.address in determined
        and c.address not in ks.authored
        and c.derivation != Derivation.ROWSET
        and (
            lookup := _key_lookup(
                c,
                parent,
                determined,
                [
                    p
                    for p in ks.producers
                    if c.derivation != Derivation.ROOT or id(p) not in ks.gated
                ],
                environment,
            )
            or _sourced_lookup(
                c,
                parent,
                determined,
                outputs,
                ks.source if not _held_beside_keys(c, parent, ks.parents) else None,
                environment,
            )
        )
        is not None
    ]


def _lookup_merge(
    parent: StrategyNode,
    owed: list[BuildConcept],
    rendered: list[BuildConcept],
    lookups: list[tuple[StrategyNode, frozenset[str]]],
    environment: BuildEnvironment,
) -> StrategyNode:
    """`parent` merged with its key lookups' producers, one value per row."""
    # nodes carry no `identifier`: dedupe the producers by identity
    spokes = list({id(p): (p, keys) for p, keys in lookups}.values())
    looked_up = [
        c
        for c in owed
        if c not in rendered and any(c.address in p.output_lcl for p, _ in spokes)
    ]
    return MergeNode(
        input_concepts=readable_outputs([parent, *(p for p, _ in spokes)]),
        output_concepts=[*parent.output_concepts, *looked_up],
        environment=environment,
        parents=[parent, *(p for p, _ in spokes)],
        planned_pairs=PlannedPairs.star(parent, spokes),
        # one value looked up per parent row: the rows are the parent's
        grain=parent.resolve().grain,
    )


def _with_planned_keys(
    ks: _KeySources, parent: StrategyNode, origin: dict[int, str]
) -> StrategyNode:
    """`parent`, or a node over it carrying the planned keys it lacks."""
    environment = ks.environment
    gid = _origin_group(parent, origin)
    outputs = {c.address for c in parent.output_concepts}
    owed = _join_key_concepts(
        ks.parents, environment, set(ks.plan.keys_for(gid) if gid else ()) - outputs
    )
    rendered = _rendered_planned_keys(parent, owed, outputs, ks.authored)
    lookups = _planned_key_lookups(ks, parent, owed, rendered, outputs)
    if not rendered and not lookups:
        return parent
    node = parent
    if lookups:
        node = _lookup_merge(parent, owed, rendered, lookups, environment)
    if rendered:
        node = _projection_over(node, rendered, environment)
    if gid is not None:
        origin[id(node)] = gid
    return node


def _project_planned_keys(
    parents: list[StrategyNode],
    origin: dict[int, str],
    plan: JoinPlan,
    environment: BuildEnvironment,
    producers: Sequence[StrategyNode] = (),
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None = None,
    gated: Collection[int] = (),
) -> list[StrategyNode]:
    """Hand each parent the planned keys widening in place could not. One its
    outputs render is projected over it: the plan pairs `min(x) by row_key`
    with an aggregate by `tree_id` on `row_key`. One they determine but do
    not render (`cluster_id`, computed off other aggregates) is looked up from
    a built producer keyed within the parent's outputs; with none, from a
    scan `source` plans of the key beside its own keys the parent holds
    (`tree_form` by `species` beside a summary's rows by `species`). A `gated`
    producer's rows are those a condition kept: it supplies derived keys, never
    a row column it passes through."""
    ks = _KeySources(
        parents,
        plan,
        environment,
        producers,
        source,
        gated,
        environment.all_scoped_join_group_members(),
    )
    return [_with_planned_keys(ks, parent, origin) for parent in parents]


def _rows_once(
    node: StrategyNode,
    plan: JoinPlan,
    origin: dict[int, str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """A value over groups alone (`JoinPlan.over_groups`) is one row per tuple
    of what it outputs. Built over a bridge finer than its grain (a value at
    `city, tree_form` bridged by the rows by `city, species`) its rows repeat,
    and FINAL would pair each repeat: it is deduped to its outputs."""
    gid = _origin_group(node, origin)
    if gid is None or gid not in plan.over_groups:
        return node
    outputs = {o.address for o in node.output_concepts}
    if set(node.resolve().grain.components) <= outputs:
        return node
    node.unhide_output_concepts(list(node.output_concepts))
    deduped = _forced_dedup(node, list(node.output_concepts), environment)
    origin[id(deduped)] = gid
    return deduped


def _held_beside_keys(
    key: BuildConcept, parent: StrategyNode, parents: list[StrategyNode]
) -> bool:
    """Another side holds `key` beside its own keys: the merge pairs through
    it, and a scan of the key would be a second copy of that side."""
    wanted = {key.address, *(key.keys or ())}
    return any(
        wanted <= {o.address for o in other.output_concepts}
        for other in parents
        if other is not parent
    )


def _sourced_lookup(
    key: BuildConcept,
    parent: StrategyNode,
    determined: frozenset[str],
    outputs: set[str],
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None,
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]] | None:
    """A lookup of `key` off a fresh scan of it beside its own keys, when the
    parent holds all of them: each parent row looks one value up."""
    keys: set[str] = set(key.keys or ())
    if (
        source is None
        or key.derivation != Derivation.ROOT
        or not keys
        or not keys <= outputs
    ):
        return None
    producer = source([environment.concepts[k] for k in sorted(keys)] + [key])
    producers = [producer] if producer is not None else []
    return _key_lookup(key, parent, determined, producers, environment)


def _key_lookup(
    key: BuildConcept,
    parent: StrategyNode,
    determined: frozenset[str],
    producers: Sequence[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]] | None:
    """A producer of `key` and the keys to join it on: columns of its grain
    that determine the rest, so each parent row looks one value up (joined on
    less, its rows repeat per value). A key either side lacks is carried onto
    it: the parent determines it, so its rows stay put (`cell` beside a
    per-tree row), and the producer's grain holds it."""
    for producer in producers:
        if key.address not in producer.output_lcl:
            continue
        grain = frozenset(producer.resolve().grain.components)
        keys = _lookup_keys(parent, producer, grain, determined, environment)
        if keys and _carry_lookup_keys(parent, producer, keys, environment):
            return producer, keys
    return None


def _lookup_keys(
    parent: StrategyNode,
    producer: StrategyNode,
    grain: frozenset[str],
    determined: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str] | None:
    """The fewest grain columns the parent determines that determine the whole
    grain; columns both sides already hold are kept over ones to carry."""
    keys = set(grain & determined)
    if not keys or not grain <= strict_fd_closure(environment, keys):
        return None
    held = {o.address for o in parent.output_concepts} & producer.output_lcl.addresses
    for address in sorted(keys, key=lambda a: (a in held, a)):
        if grain <= strict_fd_closure(environment, keys - {address}):
            keys.discard(address)
    return frozenset(keys)


def _carry_lookup_keys(
    parent: StrategyNode,
    producer: StrategyNode,
    keys: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """Project the lookup's keys off both sides; they are the producer's grain
    columns and ones the parent determines, so neither side's rows change."""
    for node in (producer, parent):
        held = {c.address for c in node.output_concepts}
        missing = _join_key_concepts([], environment, set(keys - held))
        if node is producer:
            for concept in missing:
                _widen_scan_chain(producer, concept, environment=environment)
        elif missing:
            _carry_join_keys([parent], missing, environment)
    return all(
        keys <= {c.address for c in node.output_concepts} for node in (producer, parent)
    )


def _carries_join_key(
    parent: StrategyNode,
    concept: BuildConcept,
    available: set[str],
    parent_rowsets: set[str],
) -> bool:
    """Whether leaf projection `parent` can render join key `concept` off
    what it can render (`available`)."""
    # A handle names a column of its own boundary. Another rowset's
    # boundary holding a mate of it (`union join agg.item = ss.item`)
    # would render the mate's value under the handle's address.
    if parent_rowsets and (name := rowset_of(concept)) and name not in parent_rowsets:
        return False
    if not renders_at(parent, concept, available):
        return False
    # Carrying a key the parent does not already emit means SYNTHESIZING
    # it from that parent's row inputs. A grain-collapsing derivation
    # cannot render that way (it needs its own aggregate/window node),
    # so widening a plain scan onto one emits a column nothing can
    # source (`avg(amount) by part` asked of the bare `rows` scan).
    if _carry_needs_own_node(concept, available):
        return False
    if _carry_reads_a_set(concept, parent):
        return False
    return not _reads_pending_partial(parent, concept)


def _widen_with_carried_keys(
    parent: StrategyNode,
    carried: list[BuildConcept],
    input_candidates: list[BuildConcept],
    available: set[str],
    parent_rowsets: set[str],
    environment: BuildEnvironment,
) -> None:
    """Widen `parent` onto the carried keys, partial where it holds them so."""
    # Outputs and partials both feed the same resolve; batch them into
    # one rebuild at the end.
    dirty = widen_projection(
        parent,
        carried,
        input_candidates=input_candidates,
        available_addresses=available,
        rebuild=False,
    )
    if any(o.derivation == Derivation.ROWSET for o in parent.output_concepts):
        existing_partials = {c.address for c in parent.partial_concepts}
        parent.partial_concepts.extend(
            [
                c
                for c in carried
                if c.derivation != Derivation.ROWSET
                and c.address not in existing_partials
            ]
        )
        dirty = True
    if not parent_rowsets:
        existing_partials = {c.address for c in parent.partial_concepts}
        partial_handles = [
            c
            for c in carried
            if c.address not in existing_partials
            and _carried_handle_is_partial(environment, c, available)
        ]
        if partial_handles:
            parent.partial_concepts.extend(partial_handles)
            dirty = True
    if dirty:
        parent.rebuild_cache()


def _carry_join_keys(
    parents: list[StrategyNode],
    join_key_concepts: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    for parent in parents:
        # A pure dedup GroupNode (every output rides through from its parents;
        # nothing aggregated locally, force_group dedups included) can safely
        # carry a declared join key: the key joins its parents' row stream, and
        # the dedup grain widens with it. Widen the inner scan first, then the
        # group's own projection.
        if isinstance(parent, GroupNode):
            inner_available = parent_output_addresses(parent)
            if parent.parents and all(
                o.address in inner_available for o in parent.output_concepts
            ):
                _widen_passthrough_group(parent, join_key_concepts)
            continue
        if isinstance(parent, UnnestNode):
            _widen_unnest_passthrough(parent, join_key_concepts)
            continue
        if parent.force_group or not isinstance(parent, _WIDENABLE_PROJECTIONS):
            continue
        # A leaf datasource scan can still emit any column its datasource binds,
        # so a partial merge key (a fact's `?d1` column that canonicalizes to the
        # declared join key) is carried as the join key instead of the merge
        # cross-joining the sibling that owns the key's complete domain (a
        # date-spine LEFT_OUTER merge: facts.d1->s1 vs the spine's complete s1 ->
        # `FULL JOIN ... on 1=1` cartesian).
        available = renderable_addresses(parent)
        if not available:
            continue
        parent_outputs = {concept.address for concept in parent.output_concepts}
        parent_rowsets = environment.rowsets_of(parent_outputs)
        # An existence concept is consumed via a subselect, not joined as a
        # row column, so it can't be carried as a widenable output.
        existence = {concept.address for concept in parent.existence_concepts}
        carried = [
            concept
            for concept in join_key_concepts
            if concept.address not in parent_outputs
            and concept.address not in existence
            and _carries_join_key(parent, concept, available, parent_rowsets)
        ]
        if carried:
            input_candidates = [
                c for concept in carried for c in _row_lineage_closure(concept)
            ]
            _widen_with_carried_keys(
                parent,
                carried,
                input_candidates,
                available,
                parent_rowsets,
                environment,
            )


def _widen_unnest_passthrough(
    node: UnnestNode, join_key_concepts: list[BuildConcept]
) -> None:
    """An unnest repeats each parent row per element, so it carries any column
    its parent already emits beside the element; it computes nothing else. The
    element is emitted under any merge twin of it too (`ecoregion_id` beside
    `unnest(native_ecoregions)`), which is no parent column to carry."""
    outputs = {
        address for c in node.output_concepts for address in (c.address, *c.pseudonyms)
    }
    from_parents = parent_output_addresses(node)
    carried = [
        c
        for c in join_key_concepts
        if c.address not in outputs and c.address in from_parents
    ]
    if carried:
        widen_projection(node, carried, input_candidates=carried)


def _descends_from_any(node: StrategyNode, targets: set[int]) -> bool:
    return any(id(n) in targets for n in _iter_strategy_nodes(node))


def _subtree_restrictions(node: StrategyNode) -> tuple[list[BoolExpr], bool]:
    """Row-reducing filters applied anywhere under `node`: the conditions, and
    whether it also restricts in a way nothing can be compared against (a
    semijoin subselect or a row limit)."""
    conditions: list[BoolExpr] = []
    opaque = False
    for current in _iter_strategy_nodes(node):
        if current.conditions is not None:
            conditions.append(current.conditions)
        if current.existence_concepts or current.limit is not None:
            opaque = True
    return conditions, opaque


def _restrictions_survive(node: StrategyNode, siblings: list[StrategyNode]) -> bool:
    """Every row restriction `node` applies, a sibling applies too, so
    dropping it from the merge removes no rows."""
    conditions, opaque = _subtree_restrictions(node)
    if opaque:
        return False
    if not conditions:
        return True
    # a filter under a set feeder restricts the set, not the sibling's rows
    # (`Filters.set_gate_restricts_no_row`)
    sibling_conditions = [
        current.conditions
        for sibling in siblings
        for current in _iter_strategy_nodes(sibling, _row_source_parents)
        if current.conditions is not None
    ]
    return all(
        any(condition_implies(other, condition) for other in sibling_conditions)
        for condition in conditions
    )


def _resolved_grain(node: StrategyNode) -> frozenset[str]:
    return frozenset(node.resolve().grain.components)


def _merge_component_count(visible: list[set[str]], live: list[int]) -> int:
    """How many join-connected groups the live contributors form; a shared
    output address is the axis the merge would join them on."""
    component = {idx: idx for idx in live}
    for position, left in enumerate(live):
        for right in live[position + 1 :]:
            if not visible[left] & visible[right]:
                continue
            merged = {component[left], component[right]}
            target = min(merged)
            component = {
                idx: target if group in merged else group
                for idx, group in component.items()
            }
    return len(set(component.values()))


def _filter_built_columns(
    environment: BuildEnvironment, node: StrategyNode, grain: Iterable[str]
) -> frozenset[str]:
    """What a built filter can be read on: its outputs, and each key of the grain
    it claims that is a row function of them (`form0` off `tree_form`,
    `Filters.filter_derives_its_row_keys`)."""
    held = {o.address for o in node.output_concepts}
    pending = set(grain) - held
    while True:
        derived = {
            key
            for key in pending
            if (concept := environment.concepts.get(key)) is not None
            and concept.derivation == Derivation.BASIC
            and {a.address for a in concept.concept_arguments} <= held
        }
        if not derived:
            return frozenset(held)
        held |= derived
        pending -= derived


@dataclass(frozen=True)
class _FoldSides:
    """The merge contributors `_fold_covered_contributors` weighs: what each
    holds (`visible`), holds partial, and the regions it reads."""

    parents: list[StrategyNode]
    visible: list[set[str]]
    partials: list[set[str]]
    reads: list[frozenset[str]]
    needed: set[str]
    cover_nodes: set[int]
    relation_members: frozenset[str]

    def renders_in_full(self, idx: int, others: list[int]) -> bool:
        """Whether the survivors render every needed address `idx` carries,
        none of them PARTIAL where `idx` holds it complete."""
        visible, partials = self.visible, self.partials
        return all(
            any(
                address in visible[j]
                and (address in partials[idx] or address not in partials[j])
                for j in others
            )
            for address in visible[idx] & self.needed
        )


def _fold_stand_in(sides: _FoldSides, idx: int, dropped: set[int]) -> int | None:
    """The survivor contributor `idx` folds into, or None when it stays."""
    visible, reads, parent = sides.visible, sides.reads, sides.parents[idx]
    if visible[idx] & sides.relation_members:
        return None
    if not _descends_from_any(parent, sides.cover_nodes):
        return None
    live = [j for j in range(len(sides.parents)) if j not in dropped]
    others = [j for j in live if j != idx]
    # its rows are a region's: only a survivor holding them can stand in
    if reads[idx] and not any(reads[idx] <= reads[j] for j in others):
        return None
    # Nothing at all in `needed` means this is an axis contributor whose
    # value is the join itself, not a column; only a cover contributor
    # whose columns moved elsewhere is foldable here.
    if not others or not visible[idx] & sides.needed:
        return None
    # Its columns living elsewhere doesn't make it inert: it may be the
    # only contributor sharing an axis with two siblings that share none
    # with each other, and dropping the bridge cross-joins them ON 1=1.
    if _merge_component_count(visible, others) > _merge_component_count(visible, live):
        return None
    if not sides.renders_in_full(idx, others):
        return None
    # Exactly its own key is shared with the survivors: fewer and the join
    # fans out, more and the join CONSTRAINS: the contributor is pairing
    # columns (item->order) that the survivors would otherwise pair freely,
    # so dropping it is not a no-op even though every column still renders.
    shared = visible[idx] & set().union(*(visible[j] for j in others))
    if _resolved_grain(parent) != shared:
        return None
    # ...on one survivor: split over two, its join is what pairs them
    # (`city` off one, `species` off another, met on a filtered value)
    stand_in = next((j for j in others if shared <= visible[j]), None)
    if stand_in is None:
        return None
    # a survivor sharing none of its columns pairs with it on nothing
    # (a one-row total): its filter restricts no key of these rows
    paired = [sides.parents[j] for j in others if visible[j] & visible[idx]]
    if not _restrictions_survive(parent, paired):
        return None
    return stand_in


def _fold_covered_contributors(
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    needed: set[str],
    cover_nodes: set[int],
    columns: list[set[str]],
    reads: list[frozenset[str]],
    absorbed: dict[int, list[StrategyNode]] | None = None,
) -> list[StrategyNode]:
    """Drop a merge contributor a sibling can now render in full. `absorbed`
    takes each dropped contributor by the survivor standing in for it: that
    survivor holds its group and pairs as it did, so the plan widens it to
    the dropped side's keys (`Filters.fold_keeps_its_pairing`).

    Election reads `output_concepts`, a projection boundary; the plan then
    widens a sibling PAST that boundary to the keys it owes, down to the scan
    that binds them. A contributor elected as the only exposer of a key can
    therefore end up rendering no column at all: the merge joins it to read
    nothing. The join is never built rather than built and deleted.

    `columns` are what each side holds, as stated (`_side_columns`): what its
    groups reach the merge with, what was folded into it or what a projection
    kept, and what the plan owes it. `reads` are the regions each side reads,
    off its group (`_planned_region_reads`). No built side's outputs or
    regions are read; its resolved grain, partial bindings and restrictions
    are.

    Rendering nothing is only the first condition; the rest are what make the
    drop row-identical rather than merely tidy:

    - The contributor was elected to cover a mandatory concept. An axis-only
      contributor (`_add_partial_completion_contributors`) is deliberately
      column-invisible (the axis IS its contribution), and is never folded.
      Nor is one holding a region's rows no survivor holds (`reads`), which
      covers an extent owner.
    - Dropping it leaves the survivors no less connected: it may be the only
      parent bridging two siblings that share no axis with each other.
    - A surviving sibling renders every needed address it carries, no less
      completely: a sibling holding the address PARTIAL cannot stand in for a
      complete binding.
    - What it shares with the survivors is exactly its own grain, so the join
      neither fanned them out nor constrained them.
    - It restricts no rows the survivors don't already restrict.
    """
    if len(parents) <= 1:
        return parents
    sides = _FoldSides(
        parents,
        columns,
        [{c.address for c in p.partial_concepts} for p in parents],
        reads,
        needed,
        cover_nodes,
        environment.all_scoped_join_group_members(),
    )
    dropped: set[int] = set()
    for idx, parent in enumerate(parents):
        stand_in = _fold_stand_in(sides, idx, dropped)
        if stand_in is None:
            continue
        logger.info(
            f"[v4] folding invisible FINAL contributor {type(parent).__name__} "
            f"outputs={sorted(columns[idx])}; siblings render all of "
            f"{sorted(columns[idx] & needed)}"
        )
        dropped.add(idx)
        if absorbed is not None:
            absorbed.setdefault(id(parents[stand_in]), []).append(parent)
    return [p for idx, p in enumerate(parents) if idx not in dropped]


def _padding_path(stream: StrategyNode) -> list[StrategyNode]:
    """`stream`, then each single-parent projection or grouping under it, down
    to the merge where its region padding happens; empty when there is none."""
    path = [stream]
    while not isinstance(path[-1], MergeNode):
        node = path[-1]
        if not isinstance(node, (SelectNode, GroupNode)) or len(node.parents) != 1:
            return []
        path.append(node.parents[0])
    return path


def _row_preserving(path: list[StrategyNode]) -> bool:
    """The merge's rows are `stream`'s: it is the merge, or projects it."""
    return len(path) == 1 or (
        len(path) == 2 and isinstance(path[0], SelectNode) and not path[0].conditions
    )


def _carries_through(
    path: list[StrategyNode],
    carried: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """`carried` can pass up `path` without changing its rows. A grouping
    carries only what its keys determine, and only when it is keyed on each
    region's own span: a group uniting a region's padding with value NULLs
    (`count(customer_id) by bucket`, cat in the NULL bucket) would split on
    a column that is NULL on one and not the other."""
    for node in path:
        if not isinstance(node, GroupNode):
            continue
        keys = {
            c.address
            for c in node.output_concepts
            if c.derivation != Derivation.AGGREGATE
        }
        if not region_reads(node) <= keys or not build_fd_determines_all(
            environment, keys, [c.address for c in carried]
        ):
            return False
    return True


def _pads_a_value_null_group(
    spans: frozenset[str],
    contributor: StrategyNode,
    keys: set[str],
    keyspace: Keyspace,
) -> bool:
    """A stream reading the regions of `spans` NULLs one of `keys` on a
    region's rows, and `contributor` has a value-NULL group on it."""
    regions = keyspace.live_regions_within(spans)
    value_nulls = {c.address for c in contributor.nullable_concepts}
    return any(
        key in value_nulls
        and any(not keyspace.defined_on(key, region) for region in regions)
        for key in keys
    )


def _pair_inside_padding_streams(
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    origin: dict[int, str],
    plan: JoinPlan,
    columns: Callable[[StrategyNode], set[str]],
    reads: list[frozenset[str]],
) -> list[StrategyNode]:
    """A grouping contributor holding no region pairs with a stream that
    padded one inside its own merge, there and not at FINAL.

    The stream's NULL on a `?` key it padded is mixed: padding on a region's
    row (cat, no order, so no bucket), a value elsewhere (order 100's NULL
    bucket). FINAL can only keep them apart with a column NULL exactly on the
    padded rows, and the stream need not carry one. Inside the merge the
    padded side's own keys are columns, so the earlier-padding guard
    (`join_resolution._padding_guards`) applies.

    `columns` are what each side holds, as stated (`_side_columns`); a
    stream also holds what it took in. `reads` are the regions each side
    reads, off its group (`_planned_region_reads`)."""
    keyspace = environment.span_scope.keyspace
    out = list(parents)
    held = {id(p): columns(p) for p in parents}
    spans = {id(p): read for p, read in zip(parents, reads)}
    for stream in parents:
        path = _padding_path(stream)
        if not path or not spans[id(stream)]:
            continue
        merge = path[-1]
        for other in list(out):
            if (
                other is stream
                or any(n is stream for n in _iter_strategy_nodes(other))
                or any(n is other for n in _iter_strategy_nodes(stream))
            ):
                continue
            shared = held[id(other)] & held[id(stream)]
            if not shared or not _pads_a_value_null_group(
                spans[id(stream)], other, shared, keyspace
            ):
                continue
            carried = [
                o
                for o in other.output_concepts
                if o.address in held[id(other)] - held[id(stream)]
            ]
            # the merge reads `other`'s outputs already; the nodes above it
            # dropped them
            in_merge = (
                bool(carried)
                and {c.address for c in carried} <= merge.output_lcl.addresses
            )
            if (
                not in_merge
                and not (
                    isinstance(other, GroupNode)
                    and not spans[id(other)]
                    and _row_preserving(path)
                )
            ) or not _carries_through(path, carried, environment):
                continue
            logger.info(
                f"[v4] {sorted(c.address for c in carried)} pair inside the merge "
                f"that pads {sorted(shared)}, not at FINAL"
            )
            if not in_merge:
                merge.add_parents([other])
                _plan_moved_contributor(merge, other, stream, origin, plan)
                merge.input_concepts = unique(merge.input_concepts + carried, "address")
                merge.add_output_concepts(carried, rebuild=False)
            for node in reversed(path[:-1]):
                node.input_concepts = unique(node.input_concepts + carried, "address")
                node.add_output_concepts(carried, rebuild=False)
            for node in reversed(path):
                node.rebuild_cache()
            held[id(stream)] |= {c.address for c in carried}
            out.remove(other)
    return out


def _plan_moved_contributor(
    merge: StrategyNode,
    other: StrategyNode,
    stream: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
) -> None:
    """A FINAL contributor moved into `stream`'s merge pairs with the rows
    there as the FINAL plan pairs it with `stream`."""
    mine = side_members(other, origin)
    theirs = side_members(stream, origin)
    if (
        not isinstance(merge, MergeNode)
        or merge.planned_pairs is None
        or mine is None
        or theirs is None
    ):
        return
    keys = PlannedPairs({}, plan.pair_keys()).between(mine, theirs)
    merge.planned_pairs = merge.planned_pairs.joined(id(other), mine, keys)


def _raise_if_rowset_islanded(
    parents: list[StrategyNode],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
) -> None:
    """A FINAL contributor sharing no join axis with any sibling (no common
    output address, pseudonym link, or scoped-relation mate) is about to
    cross-join ON 1=1. With a rowset boundary involved that is the
    Disconnected case (a rowset is opaque; only a declared join relates it back
    to its base), not a legitimate scalar cross join: confirm against the
    shared connectivity check with rowset islanding ON and surface the typed
    subgraph error. Grainless parents (constants, global aggregates) cross-join
    legitimately and stay out of the component analysis."""
    row_bearing = [p for p in parents if p.grain and p.grain.components]
    if len(row_bearing) < 2:
        return
    if not any(
        rowset_of(o) is not None for p in row_bearing for o in p.output_concepts
    ):
        return
    mangled_contents = _mangled_rowset_content_addresses(environment)
    keys: list[set[str]] = []
    for parent in row_bearing:
        addrs: set[str] = set()
        for o in parent.output_concepts:
            addrs.add(o.address)
            # A mangled body-local's pseudonym back to its authored source
            # (`_rs_k` ~ `a.aid`) is rename plumbing, not a join axis; it is
            # the phantom bridge islanding exists to sever.
            if o.address not in mangled_contents:
                addrs.update(o.pseudonyms)
        for relation in environment.scoped_join_relations():
            if addrs & relation:
                addrs |= relation
        keys.append(addrs)
    component = list(range(len(row_bearing)))
    for i in range(len(keys)):
        for j in range(i + 1, len(keys)):
            if keys[i] & keys[j]:
                merged = {component[i], component[j]}
                target = min(merged)
                component = [target if c in merged else c for c in component]
    if len(set(component)) > 1:
        raise_if_disconnected_for(mandatory_list, None, environment, graph)

        # The connectivity check can pass while the components still share no
        # axis: authored relations can route the components through a THIRD
        # rowset no contributor materializes (`subset join weeks.ws =
        # cur.src_ws` + `subset join nxt.nxt_ws = weeks.nxt`, a bridge). The
        # declarations relate the models, but realizing them as a join axis
        # needs the bridge rowset's (ws, nxt) pairs as a merge contributor,
        # which synthesis does not build; the merge would silently cross-join
        # ON 1=1. Detect the bridge and raise the typed error instead.
        exposed_rowsets = {
            name
            for p in row_bearing
            for o in p.output_concepts
            if (name := environment.rowset_of(o.address)) is not None
        }
        rowsets_by_component: dict[int, set[str]] = defaultdict(set)
        for idx, comp in enumerate(component):
            for addr in keys[idx]:
                name = environment.rowset_of(addr)
                if name is not None and name not in exposed_rowsets:
                    rowsets_by_component[comp].add(name)
        bridge_counts: Counter[str] = Counter()
        for names in rowsets_by_component.values():
            bridge_counts.update(names)
        bridges = sorted(n for n, count in bridge_counts.items() if count > 1)
        if bridges:
            raise UnresolvableQueryException(
                f"Query outputs are related only through rowset(s) "
                f"{bridges} joined on both sides (a bridge), which no "
                "output-producing source materializes; planning this join is "
                "not supported. Select a column from the bridge rowset, or "
                "join the outputs' sources directly."
            )


def _pads_keys(node: StrategyNode, group: GroupAttrs) -> bool:
    """Whether `node` emits rows some key `group` groups by is NULL on by a
    join's padding: the rows a GROUP_TO reader would group under one key."""
    nullable = {c.address for c in node.copy().resolve().nullable_concepts}
    return bool(nullable & group.grain_components)


def _slice_scope(parent: SpanScope, absent: frozenset[str]) -> SpanScope:
    """The scope a reader's slice of a ROOT parent is sourced under: the
    parent's, less the `~` a witness binds on a region none of the reader's
    values exists on (`_absent_witness_spans`). Any other span the reader may
    not extend it reads as the parent padded it: that padding is absence the
    reader's merge sheds."""
    return dc_replace(parent, unextended=parent.unextended | absent)


def _held_by(attrs: dict[str, GroupAttrs], gid: str) -> frozenset[str]:
    ownership = attrs[FINAL_NODE_ID].extent_ownership
    return ownership.holders.get(gid, frozenset()) if ownership else frozenset()


def _parent_reads(
    group_graph: nx.DiGraph, built: dict[str, StrategyNode], gid: str
) -> frozenset[str]:
    """The region spans `gid`'s built parents read (`region_reads`): the
    holders' rows above it."""
    return frozenset().union(
        *(region_reads(built[p]) for p in group_graph.predecessors(gid) if p in built)
    )


def _group_span_scope(
    scope: SpanScope,
    ownership: ExtentOwnership,
    gid: str,
    attrs: dict[str, GroupAttrs],
    parent_reads: frozenset[str],
    group_graph: nx.DiGraph,
) -> SpanScope:
    """The scope a group builds under. A region domain is the FINAL's own
    rows and reads every holder, as its every reader sees it there; any other
    group holds every holder's span neither it nor a parent it is built from
    holds the rows of (`parent_reads`), and extends the ones it reads only
    where a merge joins their rows (`SpanScope.reads`). A lookup makes no row
    of the completions FINAL joins it onto (`_lookup_spans`)."""
    group = attrs[gid]
    if group.extent_spans:
        return scope
    own = ownership.holders.get(gid, frozenset())
    return dc_replace(
        scope,
        held=scope.held | (ownership.held_spans - own - parent_reads),
        reads=(ownership.held_spans & parent_reads),
        unextended=scope.unextended
        | absent_spans(group, scope.keyspace)
        | _lookup_spans(group_graph, group, gid, scope.keyspace),
    )


def _lookup_spans(
    group_graph: nx.DiGraph, group: GroupAttrs, gid: str, keyspace: Keyspace
) -> frozenset[str]:
    """The completion-kept spans a lookup (a ROOT group only FINAL reads)
    carries. FINAL joins its partial source onto rows that already hold every
    member, so the lookup does not complete the source against the complete
    one itself (`customers LEFT JOIN notes`)."""
    kept = keyspace.completion_kept_spans
    if (
        not kept
        or group.derivation != Derivation.ROOT
        or not set(group_graph.successors(gid)) <= {FINAL_NODE_ID}
    ):
        return frozenset()
    return kept & set(group.members)


def absent_spans(group: GroupAttrs, keyspace: Keyspace) -> frozenset[str]:
    """The spans of each live region none of a grouping's values is defined on
    (`group(seats) by id` beside a model no flight reaches). Its padded rows
    are NULL on every key it groups by, so grouping them makes one NULL group
    of every extension member's values, which a reader pairing back on the key
    null-safely reads as theirs. Such a group pads none of them, whoever owns
    the extent. Its slice of a padding ROOT leaves out only the `~` the
    regions' witnesses bind (`_absent_witness_spans`)."""
    if group.derivation != Derivation.GROUP_TO or not group.primary_members:
        return frozenset()
    return frozenset().union(*(r.spans for r in _absent_regions(group, keyspace)))


def _absent_regions(group: GroupAttrs, keyspace: Keyspace) -> list[Region]:
    return [
        region
        for region in keyspace.live_regions
        if not any(keyspace.defined_on(m, region) for m in group.primary_members)
    ]


def _absent_witness_spans(group: GroupAttrs, keyspace: Keyspace) -> frozenset[str]:
    """The `~` the witnesses of each region `absent_spans` names bind on its
    keys: a slice joining through one pads that region's rows whichever
    source its spans were read off."""
    if group.derivation != Derivation.GROUP_TO or not group.primary_members:
        return frozenset()
    return frozenset().union(
        *(r.witness_spans for r in _absent_regions(group, keyspace) if r.spans)
    )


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


def _reads_only_values_defined_everywhere(atom: BoolExpr, keyspace: Keyspace) -> bool:
    """Every value the atom reads is defined on every region of the plan: a
    value pinned to the select's grain takes its fallback on a padded row,
    so `status is null` is false there however the row is joined, and the
    scan hosting the atom holds exactly its population."""
    arguments = list(atom.row_arguments)
    return bool(arguments) and all(
        arg.address in keyspace.keys_by_address
        and keyspace.defined_on(arg.address, region)
        for arg in arguments
        for region in keyspace.live_regions
    )


@dataclass(frozen=True)
class _PreMerge:
    """What a consumer's parents are merged against: the group plan they were
    built in and the columns each side renders."""

    environment: BuildEnvironment
    needed: set[str] | None
    carry_demands: Mapping[str, frozenset[str]]
    group_graph: nx.DiGraph | None
    built: dict[str, StrategyNode] | None
    attrs: dict[str, GroupAttrs] | None
    origin: dict[int, str] | None
    candidates: Sequence[str]
    bridges: Sequence[str]
    joined: Sequence[str]
    keying: frozenset[str]
    rendered: Mapping[str, frozenset[str]] | None
    narrowed: Mapping[int, frozenset[str]]


def _pruned_merge_parents(
    parents: list[StrategyNode],
    reads: Mapping[int, frozenset[str]],
    needed: set[str],
    absorbed: dict[int, list[StrategyNode]],
) -> list[StrategyNode]:
    """`parents` less the constant, passthrough and ancestor parents another
    covers; a passthrough's folds are recorded in `absorbed`."""
    parents = _fold_constant_parents(parents, needed)
    if len(parents) <= 1:
        return parents
    parents = _fold_passthrough_parents(parents, reads, absorbed)
    if len(parents) <= 1:
        return parents
    return _drop_ancestor_parents(parents, reads)


def _pre_merge_plan(
    parents: list[StrategyNode],
    ctx: _PreMerge,
    rows_absorbed: dict[int, list[StrategyNode]],
) -> JoinPlan | None:
    return _merge_plan(
        parents,
        ctx.attrs,
        ctx.origin,
        ctx.group_graph,
        ctx.bridges,
        ctx.needed,
        ctx.carry_demands,
        ctx.environment,
        rows_absorbed,
    )


def _keyed_parents(
    parents: list[StrategyNode],
    plan: JoinPlan,
    origin: dict[int, str],
    ctx: _PreMerge,
    absorbed: dict[int, list[StrategyNode]],
    rows_absorbed: dict[int, list[StrategyNode]],
) -> tuple[list[StrategyNode], dict[int, list[StrategyNode]]]:
    """The parents carrying, or projected to, the keys the plan joins them
    on, with their lookup sides held; and what each absorbed, by position."""
    environment = ctx.environment
    _carry_planned_keys(
        parents,
        origin,
        plan,
        environment,
        [_held_groups(parent, origin, rows_absorbed) for parent in parents],
    )
    before = parents
    parents = _project_planned_keys(
        parents,
        origin,
        plan,
        environment,
        [ctx.built[gid] for gid in ctx.candidates if ctx.built and gid in ctx.built],
    )
    rows_absorbed = _absorbed_by_position(before, parents, rows_absorbed)
    if ctx.attrs is None or ctx.rendered is None:
        return parents, rows_absorbed
    before = parents
    parents = _hold_lookup_sides(
        parents,
        ctx.attrs,
        origin,
        plan,
        ctx.needed,
        environment,
        [
            _side_columns(parent, origin, plan, ctx.rendered, ctx.narrowed, absorbed)
            for parent in parents
        ],
    )
    return parents, _absorbed_by_position(before, parents, rows_absorbed)


def _bridged_parents(
    parents: list[StrategyNode],
    plan: JoinPlan,
    built: dict[str, StrategyNode],
    ctx: _PreMerge,
) -> list[StrategyNode]:
    """`parents` joined to the bridges the plan elected."""
    return _join_elected_bridges(
        parents,
        [
            (_planned_side(built, gid), plan.keys_for(gid))
            for gid in plan.extras
            if gid in ctx.joined
        ],
        ctx.environment,
        frozenset(
            id(_planned_side(built, gid)) for gid in plan.extras if gid in ctx.keying
        ),
    )


def _planned_merge_join(
    parents: list[StrategyNode],
    plan: JoinPlan | None,
    origin: dict[int, str] | None,
    rows_absorbed: dict[int, list[StrategyNode]],
) -> dict[str, Any]:
    """The plan's join across `parents`, as MergeNode arguments."""
    if plan is None or origin is None:
        return {}
    return _planned_join(
        plan.across(
            [_held_groups(parent, origin, rows_absorbed) for parent in parents]
        ),
        {
            id(parent): (
                _held_groups(parent, origin, rows_absorbed)
                if side_members(parent, origin) is not None
                else None
            )
            for parent in parents
        },
    )


def _pre_merge_node(
    parents: list[StrategyNode],
    plan: JoinPlan | None,
    ctx: _PreMerge,
    rows_absorbed: dict[int, list[StrategyNode]],
    force_join_type: JoinType | None,
    preexisting_conditions: BoolExpr | None,
) -> MergeNode:
    origin, attrs = ctx.origin, ctx.attrs
    all_outputs = readable_outputs(parents)
    return MergeNode(
        input_concepts=all_outputs,
        output_concepts=all_outputs,
        environment=ctx.environment,
        parents=parents,
        force_join_type=force_join_type,
        preexisting_conditions=preexisting_conditions,
        gates=(
            _gate_sides(parents, origin, attrs, rows_absorbed)
            if origin is not None and attrs is not None
            else frozenset()
        ),
        # a region domain hosts its spans' extension rows: preserve it, and
        # the feeder only where it holds a value-NULL key
        host_stitch=any(p.region_spans for p in parents),
        **_planned_merge_join(parents, plan, origin, rows_absorbed),
    )


def _pre_merge_parents(
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    reads: Mapping[int, frozenset[str]],
    carry_demands: Mapping[str, frozenset[str]] | None = None,
    needed: set[str] | None = None,
    group_graph: nx.DiGraph | None = None,
    built: dict[str, StrategyNode] | None = None,
    force_join_type: JoinType | None = None,
    preexisting_conditions: BoolExpr | None = None,
    attrs: dict[str, GroupAttrs] | None = None,
    origin: dict[int, str] | None = None,
    candidates: Sequence[str] = (),
    bridges: Sequence[str] = (),
    joined: Sequence[str] = (),
    keying: frozenset[str] = frozenset(),
    rendered: Mapping[str, frozenset[str]] | None = None,
    narrowed: Mapping[int, frozenset[str]] | None = None,
) -> list[StrategyNode]:
    """Collapse a multi-parent set into a single MergeNode that auto-joins
    on shared output concepts. Non-merging generators (GroupNode for
    aggregate/group_to, WindowNode, FilterNode) emit `joins=[]` and let the
    renderer pick one parent as base, so multi-parent without a merge
    yields `Referenced table "X" not found` binder errors when the SELECT
    references the dropped parent. Wrapping here keeps the generators
    simple and the join logic in one place.

    `force_join_type` overrides join inference; a caller merging in a FILTER
    scan (a WHERE-only root a constraint edge feeds this consumer) passes
    INNER, since a filter may only remove rows and a preserving join would
    re-admit the rows it rejects. `preexisting_conditions` are the request
    atoms the parents' groups already applied: the merge's typing must not
    null-extend the branch carrying one (as the FINAL merge already knows),
    or a declared-subset boundary FULL-joined to a filtered scan of its
    superset resurrects the rows the WHERE rejected."""
    if len(parents) <= 1:
        return parents
    absorbed: dict[int, list[StrategyNode]] = {}
    parents = _pruned_merge_parents(parents, reads, needed or set(), absorbed)
    if len(parents) <= 1:
        return parents
    ctx = _PreMerge(
        environment,
        needed,
        carry_demands or {},
        group_graph,
        built,
        attrs,
        origin,
        candidates,
        bridges,
        joined,
        keying,
        rendered,
        narrowed or {},
    )
    rows_absorbed = (
        _finer_absorbed(absorbed, parents, origin, attrs, environment)
        if origin is not None and attrs is not None
        else {}
    )
    plan = _pre_merge_plan(parents, ctx, rows_absorbed)
    if plan is not None and origin is not None:
        parents, rows_absorbed = _keyed_parents(
            parents, plan, origin, ctx, absorbed, rows_absorbed
        )
    # After widening, not before: a parent that has just been handed the join
    # key it was missing needs no bridge.
    if plan is not None and built is not None:
        parents = _bridged_parents(parents, plan, built, ctx)
    node = _pre_merge_node(
        parents, plan, ctx, rows_absorbed, force_join_type, preexisting_conditions
    )
    return [node]


def _gate_sides(
    parents: list[StrategyNode],
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    absorbed: Mapping[int, list[StrategyNode]],
) -> frozenset[int]:
    """The parents holding only WHERE aggregates' own groups, beside one
    holding a select-phase group: they gate its rows and add none."""
    phases = {
        id(parent): {
            _gates_alone(attrs[gid]) for gid in _held_groups(parent, origin, absorbed)
        }
        for parent in parents
    }
    if not any(False in held for held in phases.values()):
        return frozenset()
    return frozenset(key for key, held in phases.items() if held == {True})


def _gates_alone(group: GroupAttrs) -> bool:
    """A WHERE aggregate's own group: its rows are every row's groups."""
    return group.is_condition and group.derivation in GROUPING_DERIVATIONS


def _row_grain(concepts: Iterable[BuildConcept]) -> frozenset[str]:
    """The keys of the rows `concepts` are read off: a filtered value's are
    its content's, as a filter claims the select's grain."""
    return frozenset().union(
        *(
            pairing_keys(source.grain.components if source.grain else ())
            for c in concepts
            for source in (
                [c.lineage.content]
                if isinstance(c.lineage, BuildFilterItem)
                and isinstance(c.lineage.content, BuildConcept)
                else [c]
            )
        )
    )


def _absorbed_by_position(
    before: list[StrategyNode],
    after: list[StrategyNode],
    absorbed: dict[int, list[StrategyNode]],
) -> dict[int, list[StrategyNode]]:
    """`absorbed` keyed by the nodes a one-for-one rewrite of the parents
    replaced each survivor with."""
    return {
        id(new): absorbed[id(old)]
        for old, new in zip(before, after, strict=True)
        if id(old) in absorbed
    }


def _side_columns(
    side: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> set[str]:
    """What a merge side holds, as stated (`_held_columns`), and what the
    plan widens it to carry (`_carry_planned_keys`)."""
    groups = _held_groups(side, origin, absorbed)
    owed = set().union(*(plan.owed_by(gid) for gid in groups))
    return owed | _held_columns(side, origin, rendered, narrowed, absorbed)


def _held_groups(
    side: StrategyNode,
    origin: dict[int, str],
    absorbed: Mapping[int, list[StrategyNode]],
) -> frozenset[str]:
    return (side_members(side, origin) or frozenset()) | frozenset(
        side_groups(absorbed.get(id(side), []), origin)
    )


def _held_columns(
    side: StrategyNode,
    origin: dict[int, str],
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> set[str]:
    """What a merge side holds before any planned widening, as stated: what
    its groups render, a sibling folded into it included, or what the
    consumer's input contract projected it to."""
    if id(side) in narrowed:
        return set(narrowed[id(side)])
    groups = _held_groups(side, origin, absorbed)
    return set().union(*(rendered.get(gid, frozenset()) for gid in groups))


def _emitted_columns(
    side: StrategyNode,
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    narrowed: Mapping[int, frozenset[str]],
) -> set[str]:
    """What a merge side emits, as stated: its groups' outputs, or what the
    consumer's input contract projected it to. Not what its groups could
    render: a dimension read by `order_id` renders `user_id` off the same
    rows, but supplies it only once something widens it to."""
    if id(side) in narrowed:
        return set(narrowed[id(side)])
    return set().union(
        *(attrs[gid].output_concepts for gid in side_members(side, origin) or ())
    )


def _final_supply(
    side: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    environment: BuildEnvironment,
) -> set[str]:
    """What a FINAL side supplies its siblings' projection: what it holds as
    stated, widening included, less an authored relation member it does not
    hold before it. That member pairs through the relation, never as a
    column (a rowset's `wc` meets `customer_id` on `union join`)."""
    held = _held_columns(side, origin, rendered, narrowed, {})
    authored = environment.all_scoped_join_group_members() - held
    return _side_columns(side, origin, plan, rendered, narrowed, {}) - authored


def _final_side_columns(
    side: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
    reaches: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    absorbed: Mapping[int, list[StrategyNode]],
    constants: Mapping[int, set[str]],
) -> set[str]:
    """`_side_columns` at FINAL, with the constants folded onto the side. A
    planned key is held only once a widening delivered it: one neither
    `_carry_planned_keys` nor `_project_planned_keys` could source (`tag`
    owed to a value by `city, tag` computed off aggregates alone) is owed,
    not held, and a sibling rendering it must stay."""
    groups = _held_groups(side, origin, absorbed)
    owed = set().union(*(plan.owed_by(gid) for gid in groups))
    undelivered = owed - {o.address for o in side.output_concepts}
    stated = _side_columns(side, origin, plan, reaches, narrowed, absorbed)
    return (stated - undelivered) | constants.get(id(side), set())


def _folded_constants(
    folded: Mapping[int, set[str]],
    replaced: Iterable[tuple[StrategyNode, StrategyNode]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> dict[int, set[str]]:
    """The constants `_fold_constant_parents` widened onto each side, keyed
    by the side as it now stands: projected in its place, or absorbing it."""
    out = {id(new): set(folded.get(id(old), set())) for new, old in replaced}
    for key, nodes in absorbed.items():
        for node in nodes:
            out.setdefault(key, set()).update(out.get(id(node), set()))
    return {key: cols for key, cols in out.items() if cols}


def _hold_lookup_sides(
    parents: list[StrategyNode],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
    plan: JoinPlan,
    needed: set[str] | None,
    environment: BuildEnvironment,
    columns: list[set[str]],
) -> list[StrategyNode]:
    """A row step claiming a coarser grain than the rows it reads, paired on
    keys that hold that grain, is a lookup on them: it holds each of their
    rows once. Left one row per source row, every row of a key meets every
    other (a class by species off the trees beside the per-tree step it is
    joined to on species, #977). It keeps what the keys determine; anything
    finer the reader needs, another side has to supply, or it stays whole.

    `columns` are what each side holds (`_side_columns`); a side held before
    supplies only what its keys determine. Whether the built rows are finer
    than the keys is the one physical read: it follows the datasource the
    scan resolved to. A filtered value's step is held the same way: built per
    row, it repeats its value once per row of its key
    (`Filters.lookup_side_counts_once`)."""
    held = list(parents)
    for idx, parent in enumerate(parents):
        gid = _origin_group(parent, origin)
        if gid is None or not parent.parents:
            continue
        group, keys = attrs[gid], plan.keys_for(gid)
        # a membership's step holds its set's feeder as a parent: a dedup
        # over it would read the feeder's rows; a filtered row identity
        # (`tree_id ? c`) is no value of the keys it pairs on
        lookups = (
            (Derivation.BASIC, Derivation.FILTER)
            if not (parent.existence_concepts and _reads_a_set(group, environment))
            and _filtered_off_keys(group, keys, environment)
            else (Derivation.BASIC,)
        )
        # a `by *` total is one value on every row, whatever keys it rides
        determined = build_fd_closure(environment, keys | {ALL_ROWS_ADDRESS})
        if (
            group.derivation not in lookups
            or not keys
            or not group.grain_components
            or not group.grain_components <= determined
            or not _rows_finer_than(parent, keys, environment)
        ):
            continue
        supplied = set().union(*(c for j, c in enumerate(columns) if j != idx))
        wanted = columns[idx] if needed is None else columns[idx] & needed
        if wanted - determined - supplied:
            continue
        # the reader's row columns only this side outputs stay whole on it
        others = {
            o.address
            for j, p in enumerate(parents)
            if j != idx
            for o in p.usable_outputs
        }
        if (
            needed is not None
            and (needed & {o.address for o in parent.usable_outputs})
            - determined
            - others
        ):
            continue
        columns[idx] &= determined
        exposed = {o.address: o for o in parent.usable_outputs}
        concepts = [c for address, c in exposed.items() if address in determined]
        held[idx] = _forced_dedup(parent, concepts, environment, determined)
    return held


def _reads_a_set(group: GroupAttrs, environment: BuildEnvironment) -> bool:
    """A value of `group` filters on a membership. A set wired below it for
    another value (the WHERE's, a sibling filter's) is no feeder of its own
    (`Filters.held_lookup_beside_a_set`)."""
    return any(
        isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
        and membership_set_addresses(lineage.where)
        for m in group.primary_members
    )


def _filtered_off_keys(
    group: GroupAttrs, keys: frozenset[str], environment: BuildEnvironment
) -> bool:
    """Every value `group` filters is a column it is paired on (`species ? c`
    beside `species`) or an aggregate, one value per group of its own grain
    (`Filters.aggregate_filter_counts_once`)."""
    return all(
        isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
        and isinstance(lineage.content, BuildConcept)
        and (
            lineage.content.address in keys
            or lineage.content.derivation == Derivation.AGGREGATE
        )
        for m in group.primary_members
    )


def _merge_plan(
    parents: list[StrategyNode],
    attrs: dict[str, GroupAttrs] | None,
    origin: dict[int, str] | None,
    group_graph: nx.DiGraph | None,
    bridges: Sequence[str],
    needed: set[str] | None,
    carry_demands: Mapping[str, frozenset[str]],
    environment: BuildEnvironment,
    absorbed: Mapping[int, list[StrategyNode]] | None = None,
) -> JoinPlan | None:
    """A consumer's join plan over the groups its row parents came from, with
    the bridges stage 2 elected for it (`GroupAttrs.bridges`) as extras. A
    side merged below the consumer stands for the groups it joins; it takes no
    bridge, since its own merge joined what pairs them. A sibling folded into
    a side is one of its groups: its rows are the side's
    (`Filters.folded_rows_key_the_side`). None when a side is no group's:
    resolve discovers the keys."""
    if attrs is None or origin is None or group_graph is None:
        return None
    own = [side_members(parent, origin) for parent in parents]
    if any(m is None for m in own):
        return None
    member_sets = [_held_groups(parent, origin, absorbed or {}) for parent in parents]
    sides = [gid for m in member_sets for gid in sorted(m)]
    merged_below = sum(len(m or ()) for m in own) != len(parents)
    cover = _side_cover(attrs, sides, needed or set(), environment)
    return plan_final_join(
        group_graph,
        attrs,
        cover,
        [c for concepts in cover.values() for c in concepts],
        environment,
        _required_final_contract(attrs).authored_axes,
        split=frozenset(gid for gid in sides if sides.count(gid) > 1),
        contracted={gid: carry_demands.get(gid, frozenset()) for gid in sides},
        extras=() if merged_below else bridges,
        columns={
            gid: _filter_built_columns(environment, parent, attrs[gid].grain_components)
            for parent in parents
            if (gid := _origin_group(parent, origin)) is not None
            and attrs[gid].derivation == Derivation.FILTER
        },
    )


def _finer_absorbed(
    absorbed: Mapping[int, list[StrategyNode]],
    parents: list[StrategyNode],
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> dict[int, list[StrategyNode]]:
    """Of the siblings folded into each parent, those whose rows are finer
    than the parent's own groups: the side holds those rows, keyed by their
    grain. One its own grain determines adds no row to pair."""
    out: dict[int, list[StrategyNode]] = {}
    for parent in parents:
        grain = strict_fd_closure(
            environment,
            frozenset().union(
                *(
                    pairing_keys(attrs[g].grain_components)
                    for g in side_members(parent, origin) or ()
                )
            ),
        )
        finer = [
            node
            for node in absorbed.get(id(parent), [])
            if _origin_group(node, origin) is not None
            and not _row_grain(node.output_concepts) <= grain
        ]
        if finer:
            out[id(parent)] = finer
    return out


def _side_cover(
    attrs: dict[str, GroupAttrs],
    sides: Iterable[str],
    wanted: set[str],
    environment: BuildEnvironment,
) -> dict[str, list[BuildConcept]]:
    """What each side of a merge outputs of `wanted`."""
    return {
        side: _concepts_at(
            environment, (a for a in attrs[side].output_concepts if a in wanted)
        )
        for side in sides
    }


def _merge_sides(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    aggregate_inputs: Sequence[str],
    environment: BuildEnvironment,
) -> list[str]:
    """The row parents `gid` merges: less one another covers (`_may_cover`),
    as `_parent_nodes_for` drops it."""
    parents = (
        list(aggregate_inputs)
        if attrs[gid].derivation == Derivation.AGGREGATE
        else read_row_parents(group_graph, group_edges, attrs, gid)
    )
    needed = _group_demand(group_graph, group_edges, attrs, gid, environment)
    supplies = {p: set(attrs[p].output_concepts) & needed for p in parents}
    return [
        p
        for p in parents
        if not any(
            other != p
            and _may_cover(group_graph, attrs, gid, p, other)
            and supplies[p] <= supplies[other]
            for other in parents
        )
    ]


def _condition_aggregate_keys(
    group: GroupAttrs, environment: BuildEnvironment
) -> frozenset[str]:
    """A filter decides its condition on each row it reads: the aggregates
    the condition reads meet there on every key of theirs, so their grains are
    keys of its rows (`Filters.condition_aggregates_meet_per_row`)."""
    if group.derivation != Derivation.FILTER:
        return frozenset()
    return frozenset(
        k
        for address in group.primary_members
        if isinstance(lineage := environment.concepts[address].lineage, BuildFilterItem)
        for arg in lineage.where.row_arguments
        if arg.is_aggregate
        for k in pairing_keys(arg.grain.components)
    )


def _peels_short_of_keys(
    attrs: dict[str, GroupAttrs], plan: JoinPlan
) -> frozenset[str]:
    """Elected dimension peels missing a key they pair on. A peel is a scan
    of whichever source serves its keys (a summary at `city, species`), which
    projects only the columns it binds: a key its keys merely determine
    (`tree_form`) is no column of it, so the merge would join keyless
    (`Cover.peel_bridges_only_on_its_columns`)."""
    return frozenset(
        gid
        for gid in plan.extras
        if attrs[gid].derivation == Derivation.ROOT
        and attrs[gid].dim_keys
        and not plan.keys_for(gid) <= set(attrs[gid].output_concepts)
    )


def _plan_group_bridges(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    planned: list[str],
    aggregate_inputs: Mapping[str, Sequence[str]],
    environment: BuildEnvironment,
) -> None:
    """Elect, before the build, the bridges each group's merge joins its row
    parents through, and shape every group a shaped bridge feeds."""
    authored = _required_final_contract(attrs).authored_axes
    for gid in planned:
        if attrs[gid].derivation == Derivation.UNION:
            continue
        sides = _merge_sides(
            group_graph,
            group_edges,
            attrs,
            gid,
            aggregate_inputs.get(gid, ()),
            environment,
        )
        if len(sides) < 2:
            continue
        cover = _side_cover(attrs, sides, set(attrs[gid].input_concepts), environment)
        demands = _input_contract_carry_demands(attrs[gid])
        candidates = _bridge_candidates(group_graph, group_edges, attrs, planned, gid)
        while True:
            bridged = elect_bridges(
                group_graph,
                attrs,
                cover,
                candidates,
                [c for concepts in cover.values() for c in concepts],
                environment,
                authored,
                contracted={side: demands.get(side, frozenset()) for side in sides},
                reader_grain=pairing_keys(attrs[gid].grain_components)
                | _condition_aggregate_keys(attrs[gid], environment),
            )
            short = _peels_short_of_keys(attrs, bridged)
            if not short:
                break
            candidates = [c for c in candidates if c not in short]
        attrs[gid].bridges = tuple(bridged.extras)
        # a bridge elected to key a pairing joins no islands and repeats a row
        # its keys do not identify: a BASIC's repeats dedup away, an
        # aggregate would count them, so its merge never joins one
        basic = attrs[gid].derivation in (
            Derivation.BASIC,
            Derivation.WINDOW,
            Derivation.FILTER,
        )
        if basic:
            attrs[gid].keying_bridges = bridged.keying
        attrs[gid].joined_bridges = tuple(
            b for b in bridged.extras if basic or b not in bridged.keying
        )
    shape_through_bridges(group_graph, group_edges, attrs, planned)


def _union_arm_parents(
    parent_builds: list[ParentBuild],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    needed: set[str],
    group_graph: nx.DiGraph,
    built: dict[str, StrategyNode],
    candidates: Sequence[str],
) -> list[StrategyNode]:
    """One parent per union arm. Arms stack, so parents merge only WITHIN an
    arm scope (a key scan beside a constant feeding the same arm), never
    across arms: two arms share no key and their join would be a cross
    product. Arm scopes are the parent groups' labels (see `union_arms`)."""
    by_arm: dict[str, list[StrategyNode]] = {}
    for parent in parent_builds:
        by_arm.setdefault(attrs[parent.group_id].label, []).append(parent.node)
    origin = {id(parent.node): parent.group_id for parent in parent_builds}
    arms: list[StrategyNode] = []
    for arm_parents in by_arm.values():
        arms.extend(
            _pre_merge_parents(
                arm_parents,
                environment,
                _region_reads_by_side(group_graph, attrs, arm_parents, origin),
                needed=needed,
                group_graph=group_graph,
                built=built,
                candidates=candidates,
            )
        )
    return arms


def _input_contract_projection_grain(
    group_attrs: GroupAttrs, parent_group_ids: set[str] | None = None
) -> frozenset[str]:
    """The consumer's projection grain, once any present row parent may take it."""
    if any(
        contract.may_project_dimension
        and (parent_group_ids is None or contract.parent_group_id in parent_group_ids)
        for contract in group_attrs.input_contracts
    ):
        return group_attrs.input_grain | group_attrs.projection_grain
    return frozenset()


def _input_contract_join_keys(group_attrs: GroupAttrs) -> frozenset[str]:
    """What a consumer sources: its input grain, whether or not a parent can
    carry each key, and each edge's side of its statement relations."""
    demands = _input_contract_carry_demands(group_attrs)
    return frozenset().union(
        group_attrs.input_grain if demands else frozenset(), *demands.values()
    )


def _input_contract_carry_demands(
    group_attrs: GroupAttrs,
) -> dict[str, frozenset[str]]:
    """What each row parent's edge asks it to carry into the consumer's merge;
    a group merged below the consumer has no edge to it, and is asked nothing."""
    return {
        contract.parent_group_id: contract.preserve_keys
        for contract in group_attrs.input_contracts
        if contract.channel == InputChannel.ROW_STREAM
    }


def _renders_grouped(node: StrategyNode) -> bool:
    """A node holding rows a source plan grouped, though its group's stage-2
    rows are not: a ROOT deduplicated at its datasource or rolled up off a
    summary, the one choice stage 2 does not make. The planner's own forced
    groups (a FINAL or region dedup, `_distinct_rows`) never decide a
    projection."""
    return any(n.grouped_at_source for n in _iter_strategy_nodes(node))


def _final_parent_shaped(
    parent: StrategyNode,
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    projected: set[int],
) -> bool:
    """A FINAL contributor's rows are shaped when its group's stage-2 rows
    are, when it renders grouped, or when the FINAL projected it itself."""
    gid = _origin_group(parent, origin)
    return (
        (gid is not None and attrs[gid].shapes_rows)
        or id(parent) in projected
        or _renders_grouped(parent)
    )


def _apply_input_contracts(
    parent_builds: list[ParentBuild],
    attrs: dict[str, GroupAttrs],
    group_attrs: GroupAttrs,
    needed: set[str],
    rendered: Mapping[str, frozenset[str]],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    parent_group_ids = {parent.group_id for parent in parent_builds}
    projection_grain_components = _input_contract_projection_grain(
        group_attrs, parent_group_ids
    )
    return _satisfy_parent_projection_contract(
        [parent.node for parent in parent_builds],
        [
            attrs[parent.group_id].shapes_rows or _renders_grouped(parent.node)
            for parent in parent_builds
        ],
        needed,
        projection_grain_components,
        environment,
        [set(rendered.get(parent.group_id, frozenset())) for parent in parent_builds],
    )


def _fd_at_grain(
    concept: BuildConcept,
    grain_components: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    if concept.address in grain_components:
        return True
    concept_grain = _grain_components(concept)
    if concept_grain and concept_grain <= grain_components:
        return True
    concept_keys = frozenset(concept.keys or set())
    if concept_keys and concept_keys <= grain_components:
        return True
    return strict_fd_determines(environment, grain_components, concept.address)


def _rows_finer_than(
    node: StrategyNode, grain: frozenset[str], environment: BuildEnvironment
) -> bool:
    rows = _resolved_grain(node)
    return bool(rows) and not (
        rows <= grain or strict_fd_determines_all(environment, grain, rows)
    )


def _single_row_node(node: StrategyNode) -> bool:
    return bool(node.output_concepts) and all(
        c.granularity == Granularity.SINGLE_ROW for c in node.output_concepts
    )


def _satisfy_parent_projection_contract(
    parents: list[StrategyNode],
    shaped: list[bool],
    needed: set[str],
    projection_grain_components: frozenset[str],
    environment: BuildEnvironment,
    supplied: list[set[str]],
) -> list[StrategyNode]:
    """Physically satisfy a declared parent projection-grain contract.

    Stage 2 chooses the projection grain. This adapter only decides whether a
    parent can be safely wrapped to satisfy that grain before it merges with an
    already-shaped sibling; it must not infer a target grain from sibling
    outputs or group attrs. `shaped[i]` says parent `i`'s rows are already
    shaped: it is never projected, and with none shaped nothing is.
    `supplied[i]` is what parent `i` supplies its siblings: in a per-group
    merge, what its group renders (`renders`), not what its node outputs.
    """
    if len(parents) <= 1 or not projection_grain_components:
        return parents

    # Pre-grouping a dimension parent to the group grain only makes sense to
    # protect an ALREADY-grouped sibling (an aggregate at the group grain) from
    # being fanned out by a row-grain detail merge. When every parent is a
    # row-grain scan feeding INTO this aggregate, there is no such sibling;
    # projecting one to the group grain just strips its finer row-grain join
    # key and the merge degrades to a 1=1 cross product.
    if not any(shaped):
        return parents

    # A leaf scan reports no inputs, which keeps it whole: its rows are the
    # sibling's join partner. Beside only one-row constants (a `by *` total,
    # joined on 1=1) nothing pairs on its rows, so it is projected like a
    # merge would be (#964).
    constants_only = all(
        _single_row_node(parent)
        for parent, is_shaped in zip(parents, shaped)
        if is_shaped
    )
    projected: list[StrategyNode] = []
    for idx, parent in enumerate(parents):
        if shaped[idx]:
            projected.append(parent)
            continue
        # What is available TO this parent is its own parents' outputs, not
        # what a sibling supplies: a WINDOW sibling READS `event_time` and
        # supplies only `lag(event_time)`, so crediting it with its inputs
        # would strip `event_time` off the dimension parent.
        own = {output.address for output in parent.usable_outputs}
        decision = _projection_for(
            parent,
            needed,
            projection_grain_components,
            environment,
            own if constants_only and not parent.parents else None,
            set().union(*(held for j, held in enumerate(supplied) if j != idx)),
        )
        if decision is None:
            projected.append(parent)
        elif decision.regroup:
            projected.append(
                GroupNode(
                    output_concepts=decision.concepts,
                    input_concepts=decision.concepts,
                    environment=environment,
                    parents=[parent],
                )
            )
        else:
            projected.extend(
                _wrap_for_grain(
                    parent, decision.concepts, environment, projection_grain_components
                )
            )
    return projected


@dataclass(frozen=True)
class _ParentProjection:
    concepts: list[BuildConcept]
    # group to the concepts themselves, keeping a bridge key, rather than wrap
    regroup: bool = False


def _fd_at_grain_addresses(
    addresses: set[str], grain: frozenset[str], environment: BuildEnvironment
) -> set[str]:
    return {
        addr
        for addr in addresses
        if (c := _concept_at(environment, addr)) is not None
        and _fd_at_grain(c, grain, environment)
    }


def _bridge_projection(
    parent: StrategyNode,
    fd_needed: set[str],
    carry: set[str],
    available: set[str],
    other_outputs: set[str],
    projection_grain_components: frozenset[str],
    environment: BuildEnvironment,
) -> _ParentProjection | None:
    """The parent regrouped to keep its bridge to a barrier sibling it
    shares no projected key with, or None when it shares one."""
    # When the dimension's projected grain (fd_needed) shares NO key with the
    # barrier sibling, the post-projection merge has nothing to join on and
    # cross-joins ON 1=1: the bridge between the two is a projection-grain
    # key the sibling outputs but fd_needed dropped (an aggregate's
    # input-grain key, `ride_date` linking `start_station.id` to the inner
    # `daily_rides` aggregate). Keep that bridge by grouping to the combined
    # grain, a per-(dim,key) dedup CTE. Guarded on disjointness so the
    # normal case (a dimension that already shares its keys with the
    # aggregate) is left to `_wrap_for_grain` untouched. The bridge may only
    # be DERIVABLE here (the dimension carries `ride_start_time`, from which
    # `ride_date` projects), so test satisfiability.
    join_keys = {
        addr
        for addr in projection_grain_components
        if addr not in fd_needed
        and addr in other_outputs
        and (c := _concept_at(environment, addr)) is not None
        and concept_satisfiable(c, available)
    }
    if not join_keys or not fd_needed.isdisjoint(other_outputs):
        return None
    # The GroupNode reads from `parent`, so its grain may only include
    # concepts the parent actually outputs. `fd_needed` is derived from
    # what is available to the parent (its own parents' outputs) and can
    # contain an FD attribute the parent drops, e.g. a row key that is
    # FD-determined by the row grain but lives only as a WHERE filter
    # applied at the scan, never as a column here. Grouping on it would
    # fail input validation; keep only real outputs.
    own_outputs = {output.address for output in parent.usable_outputs}
    return _ParentProjection(
        _concepts_at(
            environment, sorted((fd_needed | join_keys | carry) & own_outputs)
        ),
        regroup=True,
    )


def _projection_for(
    parent: StrategyNode,
    needed: set[str],
    projection_grain_components: frozenset[str],
    environment: BuildEnvironment,
    available: set[str] | None,
    other_outputs: set[str],
) -> _ParentProjection | None:
    """How one unshaped parent is projected to the contract grain beside
    siblings supplying `other_outputs`; None keeps it as built. `available`
    overrides what the parent's own parents offer it."""
    grain = projection_grain_components
    own_outputs = {output.address for output in parent.usable_outputs}
    if available is None:
        available = parent_output_addresses(parent)
    parent_needed = available & needed
    fd_candidates = _fd_at_grain_addresses(parent_needed, grain, environment)
    # A sibling supplies a grain key, and an attribute this parent only
    # reads (#972: the species' fit beside a class computed off the trees):
    # neither is this parent's to project, and a projection to a column it
    # does not output cannot render.
    fd_needed = {
        addr
        for addr in fd_candidates
        if addr not in other_outputs or (addr not in grain and addr in own_outputs)
    }
    if parent_needed - fd_candidates:
        return None
    concepts = _concepts_at(environment, sorted(fd_needed))
    # `parent_needed` is measured off the parent's INPUTS, so a value the
    # parent computes itself (a BASIC sibling's `revenue`, a date
    # projection) is invisible to it, and the projection below would strip
    # it, leaving the consuming aggregate with no source for that output.
    # Carry those through. Restricted to FD-at-grain so the projection's
    # row count is unchanged, and to what no sibling parent already
    # supplies, so this never re-shapes a plain dimension re-join. One
    # that is NOT FD at the grain (`quantity as q` beside `count(...) by
    # item_desc`) cannot be projected to it at all: the parent stays as
    # built, like an input in `non_fd_needed`.
    own_needed = {
        address
        for address in own_outputs
        if address in needed
        and address not in parent_needed
        and address not in other_outputs
    }
    carry = _fd_at_grain_addresses(own_needed, grain, environment)
    # a value computed over finer rows, FD at the grain, is projected to
    # it (a class by species off the trees, #972); a leaf scan reports no
    # inputs and stays whole (see above), and rows at the grain already
    # need no projection
    if own_needed - carry or not (
        concepts
        or (carry and parent.parents and _rows_finer_than(parent, grain, environment))
    ):
        return None
    concepts.extend(_concepts_at(environment, sorted(carry)))
    bridged = _bridge_projection(
        parent, fd_needed, carry, available, other_outputs, grain, environment
    )
    return bridged or _ParentProjection(concepts)


def _topological_order(group_graph: nx.DiGraph, group_edges: EdgeMap) -> list[str]:
    """Topological order across all dependency edge kinds (lineage /
    constraint / existence). Each kind expresses a different dataflow
    relationship downstream, but all of them require the source group to
    be built before the consumer: a constraint sibling has to be
    JOIN-ready, an existence source has to be subselect-ready.

    A cycle means no build order exists, which is always a planner bug.
    Raising is deliberate: an empty order would build nothing, fall through
    to a partial plan, and return rows, turning an unorderable dependency
    into a silently dropped filter."""
    dep_graph = dependency_subgraph(group_graph, group_edges)
    try:
        return list(nx.topological_sort(dep_graph))
    except nx.NetworkXUnfeasible as exc:
        cycle = nx.find_cycle(dep_graph)
        raise UnresolvableQueryException(
            "Query planning produced a circular dependency between group nodes, "
            f"so there is no valid build order: {cycle}"
        ) from exc


def _pass_window_columns(node: StrategyNode, provided: list[BuildConcept]) -> None:
    """A window keeps its input's rows, so a column it owes FINAL that its
    input holds (`r.tag` beside `rank r.tag` under `union join r.tag = t.tag`)
    is a real output, not a bridge: a FINAL-deferred WHERE wraps the window in
    a merge that reads the column off the window's CTE."""
    if not isinstance(node, WindowNode):
        return
    held = {c.address for p in node.parents for c in p.output_concepts}
    out = {c.address for c in node.output_concepts}
    passed = [c for c in provided if c.address not in out and c.address in held]
    if passed:
        node.set_output_concepts(unique(node.output_concepts + passed, "address"))


def _bridge_pseudonyms(node: StrategyNode, provided: list[BuildConcept]) -> None:
    """Add the merge-canonical concepts as hidden bridge outputs on a sole FINAL
    contributor so the CTE layer can map every requested alias of a merged key
    onto the column it computes.

    A single contributor computes a merged key under one alias (`unnest_array.a`,
    an `unnest`/struct field carrying the attr-access lineage) but the user may
    write a *different* alias of the same key (`local.a`, the merge origin of the
    written `wrapper.a`). Sibling aliases don't list each other as pseudonyms
    (each only knows the canonical origin), so the CTE-layer pseudonym match
    can't bridge the written `wrapper.a` to the output `unnest_array.a` and the
    column drops from the SELECT. `per_group` resolved each output to the
    canonical concept, which carries the full equivalence class; expose it as a
    *hidden* output (it has no lineage of its own, so it renders via its
    canonical sibling): the user-facing alias resolves through it, while hiding
    keeps it out of the grain/GROUP BY/projection. A no-op when an output already
    names the canonical (the user wrote the produced alias directly), so the
    direct-match cases (`unnest_array.a` selected as itself) are untouched."""
    out_addrs = {o.address for o in node.output_concepts}
    bridges: list[BuildConcept] = []
    for m in provided:
        if m.address in out_addrs:
            continue
        if any(output_covers(o, m) for o in node.output_concepts):
            bridges.append(m)
    if not bridges:
        return
    node.set_output_concepts(
        unique(node.output_concepts + bridges, "address"),
        rebuild=False,
        change_visibility=False,
    )
    node.hidden_concepts = set(node.hidden_concepts or set()) | {
        m.address for m in bridges
    }
    node.rebuild_cache()


def _holds_statement_rows(
    reader: GroupAttrs, required: frozenset[str], environment: BuildEnvironment
) -> bool:
    """A reader of a region carries the statement's rows: a row stream does,
    an aggregate only when its grain determines the statement's."""
    if reader.derivation not in GROUPING_DERIVATIONS:
        return True
    return strict_fd_determines_all(environment, reader.grain_components, required)


def _add_region_domain_contributors(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    groups: Sequence[str],
    per_group: dict[str, list[BuildConcept]],
    projections: dict[str, list[BuildConcept]],
    environment: BuildEnvironment,
) -> None:
    """A region domain contributes ROWS (its members, NULL on everything
    absent there), so a domain whose every column a sibling also renders is
    added as a contributor of no concepts, unless a contributor already reads
    it and holds the statement's rows. An aggregate over the region holds them
    only at its own grain: aggregates by `status` and by `name` each read the
    region, but only the domain's rows pair a name with a status. A rename of
    something the domain carries (`item_desc as d`) is projected on the
    domain: any other host holds it for matched members only. The domain's
    scan is never asked for it: a rename in the request widens the source."""
    required = _required_final_contract(attrs).required_grain
    for gid in sorted(groups):
        if not attrs[gid].extent_spans:
            continue
        readers = nx.descendants(group_graph, gid)
        if gid not in per_group and any(
            other in readers
            and _holds_statement_rows(attrs[other], required, environment)
            for other in per_group
        ):
            continue
        per_group.setdefault(gid, [])
        renames = [
            concept
            for other, concepts in per_group.items()
            if other != gid
            for concept in concepts
            if _renders_rename_of_member(concept, attrs[gid])
        ]
        moved = {c.address for c in renames}
        for other in [o for o in per_group if o != gid]:
            per_group[other] = [c for c in per_group[other] if c.address not in moved]
            if other in projections:
                projections[other] = [
                    c for c in projections[other] if c.address not in moved
                ]
        per_group[gid].extend(renames)
        projections.setdefault(gid, []).extend(renames)


def _project_final_contributors(
    built: dict[str, StrategyNode],
    projections: dict[str, list[BuildConcept]],
    environment: BuildEnvironment,
) -> None:
    """Wrap each contributor in one projection of the columns the FINAL
    election hosted on it beyond what its build renders."""
    for gid, concepts in projections.items():
        if concepts:
            built[gid] = _projection_over(built[gid], concepts, environment)


def _renders_rename_of_member(concept: BuildConcept, domain: GroupAttrs) -> bool:
    """`concept` renames a member of `domain` its rows can render: it outputs
    the rename itself or every argument of it."""
    args = _renamed_addresses(concept)
    if args is None:
        return False
    held = {*domain.output_concepts, *domain.members}
    return args <= set(domain.primary_members) and (
        concept.address in held or args <= held
    )


def _exposed_outputs(
    gid: str,
    rendered: dict[str, frozenset[str]],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    complete_only: bool,
) -> set[str]:
    """What a group renders; with `complete_only`, less its declared partials."""
    outputs = set(rendered[gid])
    if complete_only:
        return outputs - declared_partial(attrs[gid], environment)
    return outputs


def _covered_members(
    per_group: dict[str, list[BuildConcept]],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> tuple[set[str], set[str]]:
    """What the chosen contributors cover, and the part they cover PARTIAL."""
    covered: set[str] = set()
    covered_partial: set[str] = set()
    for gid, concepts in per_group.items():
        partial = declared_partial(attrs[gid], environment)
        # a rename projects its member: `a.k as k` covers `a.k`
        for concept in through_renames(concepts):
            covered.add(concept.address)
            if concept.address in partial:
                covered_partial.add(concept.address)
    return covered, covered_partial


def _completion_triggers(
    relation: frozenset[str],
    covered: set[str],
    covered_partial: set[str],
    coalescing: set[str],
) -> tuple[bool, frozenset[str]] | None:
    """Whether a mate must expose the member COMPLETE, and the members of
    `relation` that ask for it; None when nothing does.

    Coalescing sides are BOTH partial by declaration (neither domain contains
    the other; the coalesce of the sides is what's complete), so the mate
    boundary qualifies by exposing the member at all. A subset anchor must
    expose it COMPLETE: a partial carrier can't clear the demanded member's
    own partial."""
    if relation & covered & coalescing:
        return False, relation & covered
    if relation & covered_partial:
        return True, relation & covered_partial
    return None


def _scoped_mates(
    relation: frozenset[str], triggers: frozenset[str], environment: BuildEnvironment
) -> set[str]:
    return {
        addr
        for addr in relation - triggers
        if (c := environment.concepts.get(addr)) is not None and c.address == addr
    }


def _mate_provider(
    addr: str,
    groups: Sequence[str],
    chosen: set[str],
    rendered: dict[str, frozenset[str]],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    complete_only: bool,
) -> str | None:
    """The first unchosen group exposing mate `addr`."""
    return next(
        (
            gid
            for gid in sorted(groups)
            if gid not in chosen
            and addr
            in _exposed_outputs(gid, rendered, attrs, environment, complete_only)
        ),
        None,
    )


def _boundary_read_by_chosen(
    provider: str,
    triggers: frozenset[str],
    chosen: set[str],
    rendered: dict[str, frozenset[str]],
    group_graph: nx.DiGraph,
) -> bool:
    return any(
        triggers & rendered[gid] and provider in nx.ancestors(group_graph, gid)
        for gid in chosen
    )


def _add_partial_completion_contributors(
    groups: Sequence[str],
    per_group: dict[str, list[BuildConcept]],
    attrs: dict[str, GroupAttrs],
    rendered: dict[str, frozenset[str]],
    environment: BuildEnvironment,
    group_graph: nx.DiGraph,
) -> None:
    """A mandatory scoped-join member completes through its group-mate's
    boundary: add as an axis-only contributor a group rendering a COMPLETE
    rowset-handle mate the chosen contributors don't carry (the request itself
    happened in `_unsourced_relation_mates`). Two triggers:

    - the covering contributor leaves the member PARTIAL: it is a declared
      subset side, and only the mate's boundary carries the axis
      (rowset-anchor `subset join cust = members.mid`); the FINAL merge then
      pairs the sides and `_clear_groupmate_completed_partials` un-marks the
      member.
    - the member belongs to a COALESCING (`union`/`full`) relation: a
      demanded member projects the unified axis, so every side's boundary must
      join the merge even though it covers no mandatory output (bare-member
      projection).

    A coalescing mate is not added beside a contributor that shows the member
    and already reads the mate's boundary: that contributor's rows are the completed axis, filtered by
    the WHERE, and the boundary joined again pads back the rows it rejected
    (`Rowsets.completed_axis_read_once`).

    Decided off what each group renders (`renders.renders`). Edits
    `per_group` in place."""
    if not environment.scoped_join_key_groups:
        return
    chosen = set(per_group)
    covered, covered_partial = _covered_members(per_group, attrs, environment)
    coalescing = environment.domain_graph.coalescing_relation_members()
    for relation in environment.scoped_join_relations():
        found = _completion_triggers(relation, covered, covered_partial, coalescing)
        if found is None:
            continue
        complete_only, triggers = found
        mates = _scoped_mates(relation, triggers, environment)
        exposed: set[str] = set()
        for gid in chosen:
            exposed |= _exposed_outputs(
                gid, rendered, attrs, environment, complete_only
            )
        for addr in sorted(mates - exposed):
            provider = _mate_provider(
                addr, groups, chosen, rendered, attrs, environment, complete_only
            )
            if provider is None:
                continue
            if not complete_only and _boundary_read_by_chosen(
                provider, triggers, chosen, rendered, group_graph
            ):
                continue
            per_group.setdefault(provider, [])
            chosen.add(provider)


def _fold_descendant_contributors(
    plan: _Plan, cover: "_FinalCover", environment: BuildEnvironment
) -> None:
    """Reroute FINAL to read a contributor's columns *through* a basic
    descendant instead of merging the two.

    A basic group B preserves the row set of the contributor S it was grafted
    onto (by `_route_basics_through_richer_siblings`), so B can pass S's
    columns straight through. Move S's coverage onto B as a passthrough and
    drop S as a separate contributor; otherwise the FINAL merge re-joins B to
    S on whatever column they happen to share, which for a rename of a
    grouping key is the value itself and fans out. Works for any basic, not
    just renames: B already resolved against S, we only widen its projection.
    Edits `per_group` in place; B's passthrough is owed in `passthroughs`.

    Passthrough = add S's concepts to B's input AND output: `resolve_concept_
    map` sources an output from a parent only when it's also an input
    (`inherited`); an output that isn't an input is re-derived in B's own CTE
    (which would recompute S's aggregates from their source columns). Whether
    B's parents carry S's columns is read off what they render
    (`renders.parents_render`). A basic built off aggregates alone holds one
    row per their grain, not S's rows, so it passes nothing through."""
    group_graph, group_edges, attrs = plan.group_graph, plan.group_edges, plan.attrs
    per_group, rendered = cover.per_group, cover.rendered
    passthroughs = cover.passthroughs
    grouped: GroupedRowMemo = {}
    relations = environment.scoped_join_relations()
    relation_keys = environment.all_scoped_join_group_members()
    for b_gid in list(per_group.keys()):
        if b_gid not in per_group or attrs[b_gid].derivation not in (
            Derivation.BASIC,
            Derivation.WINDOW,
        ):
            continue
        if attrs[b_gid].derivation == Derivation.BASIC and reads_grouped_rows_only(
            group_graph, group_edges, attrs, b_gid, grouped
        ):
            continue
        reads = parents_render(
            group_graph, group_edges, attrs, b_gid, rendered, environment
        )
        # a window keeps one row per tuple of its grain, so it carries only
        # what that grain computes (`rank(name)` holds no `item_id`)
        grain = attrs[b_gid].grain_components - {ALL_ROWS_ADDRESS}
        closure = (
            set(build_fd_closure(environment, grain))
            if attrs[b_gid].derivation == Derivation.WINDOW and grain
            else None
        )
        for s_gid in nx.ancestors(group_graph, b_gid):
            if s_gid not in per_group:
                continue
            s_concepts = per_group[s_gid]
            if not all(c.address in reads for c in s_concepts):
                continue
            if closure is not None and not all(
                concept_satisfiable(c, closure) for c in s_concepts
            ):
                continue
            # nor a side whose relation key the window's grain misses, when
            # it pairs with a contributor the window never read (`t` beside
            # `r` under `union join r.k = t.k`, ranked over `t.city` alone):
            # its columns are one joined row's
            if (
                closure is not None
                and not rendered.get(s_gid, frozenset()) & relation_keys <= closure
                and _pairs_past(
                    s_gid, b_gid, per_group, rendered, relations, group_graph
                )
            ):
                continue
            per_group[b_gid].extend(s_concepts)
            passthroughs.setdefault(b_gid, []).extend(s_concepts)
            del per_group[s_gid]


def _pairs_past(
    s_gid: str,
    b_gid: str,
    per_group: dict[str, list[BuildConcept]],
    rendered: dict[str, frozenset[str]],
    relations: Sequence[frozenset[str]],
    group_graph: nx.DiGraph,
) -> bool:
    """`s_gid` pairs through a scoped relation with a FINAL contributor that
    `b_gid` does not read, so `b_gid`'s rows are not the joined rows."""
    held = rendered.get(s_gid, frozenset())
    mates = frozenset().union(*(r - held for r in relations if r & held))
    read = nx.ancestors(group_graph, b_gid)
    return any(
        rendered.get(o, frozenset()) & mates
        for o in per_group
        if o not in (s_gid, b_gid) and o not in read
    )


def _distinct_rows(node: StrategyNode, elements: set[str]) -> StrategyNode:
    """`node`'s rows, once each, when they carry the expanded rows' columns
    beside the element: joined as a filter, a repeated element would repeat
    every row it matches (`Unnest.self_join_squares`). Elements alone (a
    literal `unnest([...])`) are the rows themselves, repeats included."""
    outputs = list(node.output_concepts)
    if {c.address for c in outputs} <= elements:
        return node
    return GroupNode(
        output_concepts=outputs,
        input_concepts=outputs,
        environment=node.environment,
        parents=[node],
        force_group=True,
    )


def _join_element_filters(
    node: StrategyNode, filters: list[StrategyNode], environment: BuildEnvironment
) -> StrategyNode:
    """Join each element filter after the unnest `node`, on the element and
    the expanded rows' columns it carries (an element is read on its row)."""
    # the filter join hides the expanded rows from a later widening,
    # so the expansion carries its parents' columns up front
    expanded = [
        o
        for parent in node.parents
        for o in parent.output_concepts
        if o.address not in parent.hidden_concepts
    ]
    widen_projection(node, expanded)
    elements = _unnested_addresses(node)
    keys = frozenset(elements | {o.address for o in expanded})
    distinct = [_distinct_rows(f, elements) for f in filters]
    return MergeNode(
        input_concepts=node.output_concepts
        + [o for f in filters for o in f.output_concepts],
        output_concepts=node.output_concepts,
        environment=environment,
        parents=[node, *distinct],
        force_join_type=JoinType.INNER,
        planned_pairs=PlannedPairs.star(node, [(f, keys) for f in distinct]),
    )


def _element_filters(
    parents: list[StrategyNode],
    parent_builds: Sequence["ParentBuild"],
    group: GroupAttrs,
    group_edges: EdgeMap,
    gid: str,
) -> list[StrategyNode]:
    """Constraint parents of an unnest that hold its elements (a condition
    copy of the unnest, filtering `group_region = 1`). Their rows are elements,
    not the rows the unnest expands: merged in before it, they pair with the
    array's rows on nothing; they join the elements after."""
    members = set(group.primary_members)
    out = []
    for parent, build in zip(parents, parent_builds):
        if edge_kind(group_edges, build.group_id, gid) != EdgeKind.CONSTRAINT:
            continue
        if members & {o.address for o in parent.output_concepts}:
            out.append(parent)
    return out


def _fold_into_argument_unnests(
    plan: _Plan,
    cover: "_FinalCover",
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """Read a ROOT contributor's columns through the unnest of its rows that a
    FINAL WHERE argument is read on. `select tree_id where ecoregion_id = 2`
    relates `ecoregion_id` to trees only through the unnest of their species'
    regions; joined beside the trees instead, the argument pairs with no row
    of them and the merge cross-joins (`_fold_descendant_contributors`).

    A WHERE that can keep a row with no element (`e > 1 or city = 'B'`) also
    keeps the rows the expansion drops (an empty list): the contributor stays,
    and the unnest joins beside it on the keys of its rows."""
    group_graph, group_edges, attrs = plan.group_graph, plan.group_edges, plan.attrs
    per_group, rendered = cover.per_group, cover.rendered
    passthroughs = cover.passthroughs
    covered = {c.address for c in mandatory_list}
    atoms = attrs[FINAL_NODE_ID].condition_atoms
    args = _row_argument_addresses(atoms) - covered
    if not args:
        return
    non_null = set().union(*(gather_non_null_proofs(atom) for atom in atoms))
    names = set(args)
    for relation in environment.scoped_join_relations():
        if relation & args:
            names |= relation
    for b_gid, group in attrs.items():
        if b_gid in per_group or group.derivation != Derivation.UNNEST:
            continue
        read = names & set(group.output_concepts)
        if not read:
            continue
        rejects_absent = bool(read & non_null) or bool(
            _merged_spellings(group, environment) & non_null
        )
        reads = parents_render(
            group_graph, group_edges, attrs, b_gid, rendered, environment
        )
        # an unnest repeats its parents' rows, so it renders what they hold
        # and the row derivations over it (`group_id * 10` beside the unnest)
        for s_gid in list(per_group):
            if attrs[s_gid].derivation not in (Derivation.ROOT, Derivation.BASIC):
                continue
            s_concepts = per_group[s_gid]
            if not all(concept_satisfiable(c, reads) for c in s_concepts):
                continue
            moved = (
                s_concepts
                if rejects_absent
                else [c for c in s_concepts if c.purpose == Purpose.KEY]
            )
            if not moved:
                continue
            per_group.setdefault(b_gid, []).extend(moved)
            passthroughs.setdefault(b_gid, []).extend(moved)
            if rejects_absent:
                del per_group[s_gid]


def _pass_through_final_contributors(
    built: dict[str, StrategyNode],
    passthroughs: dict[str, list[BuildConcept]],
) -> None:
    """Widen a copy of each basic the FINAL reads an ancestor contributor's
    columns through, taking as inputs the ones its parents render."""
    for gid, concepts in passthroughs.items():
        node = built[gid].copy()
        if widen_projection(
            node,
            concepts,
            input_candidates=concepts,
            available_addresses=parent_output_addresses(node),
        ):
            built[gid] = node


def _hosts_rename(
    concept: BuildConcept, available: set[str], environment: BuildEnvironment
) -> bool:
    """A node with `available` outputs can render `concept`. A rename of a
    `union join` member is the coalesced axis: only a node carrying every
    member of the relation holds all of its rows."""
    relation = {c.address for c in renamed_coalescing_relation(concept, environment)}
    return (
        relation <= available
        and concept_satisfiable(concept, available)
        and not _crosses_unsourced_barrier(concept, available)
    )


def _available_to_host(
    gid: str,
    rendered: dict[str, frozenset[str]],
    per_group: dict[str, list[BuildConcept]],
) -> set[str]:
    """What a contributor can host a rename over: what it renders and what the
    cover gave it."""
    return set(rendered[gid]) | {c.address for c in per_group[gid]}


def _promote_final_aliases_to_grouping_contributors(
    plan: _Plan,
    cover: "_FinalCover",
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """Host a FINAL rename on a grouping contributor that renders what it
    renames, decided off what each contributor renders (`renders.renders`)
    and the concepts the cover gave it. A hosted rename is owed in
    `projections`."""
    for concept in mandatory_list:
        _promote_rename(plan.attrs, cover, concept, environment)
    # A contributor whose EVERY mandatory output is a pure rename satisfiable
    # off one grouping sibling rides that sibling wholesale, rendering the
    # alias inside the aggregate's own GROUP BY select. Otherwise the FINAL
    # joins the rename host back to the aggregate null-safe on the whole dim
    # tuple just to read the aliases. Group-level, not per-concept: promoting
    # only some outputs leaves the contributor (and its join) alive, so
    # nothing is won.
    for src_gid in list(cover.per_group):
        members = cover.per_group.get(src_gid)
        if members and _renames_only(plan, src_gid, members):
            _promote_rename_contributor(plan, cover, src_gid, members, environment)


def _promote_rename(
    attrs: dict[str, GroupAttrs],
    cover: "_FinalCover",
    concept: BuildConcept,
    environment: BuildEnvironment,
) -> None:
    """Move `concept` onto the first other grouping contributor that hosts
    its rename."""
    per_group, rendered = cover.per_group, cover.rendered
    current_gid = next(
        (
            gid
            for gid, concepts in per_group.items()
            if any(c.address == concept.address for c in concepts)
        ),
        None,
    )
    grouping_candidates = [
        gid
        for gid in per_group
        if gid != current_gid
        and attrs[gid].derivation in GROUPING_DERIVATIONS
        and _renders_grouping_rows(rendered[gid], environment)
    ]
    for gid in grouping_candidates:
        available = _available_to_host(gid, rendered, per_group)
        if not _hosts_rename(concept, available, environment):
            continue
        cover.projections.setdefault(gid, []).append(concept)
        for old_gid in list(per_group):
            per_group[old_gid] = [
                c for c in per_group[old_gid] if c.address != concept.address
            ]
            if not per_group[old_gid]:
                del per_group[old_gid]
        per_group[gid].append(concept)
        return


def _renames_only(plan: _Plan, src_gid: str, members: list[BuildConcept]) -> bool:
    """Whether non-grouping contributor `src_gid` outputs only renames and
    gates nothing by existence."""
    return (
        plan.attrs[src_gid].derivation not in GROUPING_DERIVATIONS
        and not existence_predecessors(plan.group_graph, plan.group_edges, src_gid)
        and all(_renamed_addresses(c) is not None for c in members)
    )


def _hosts_renames_of(
    plan: _Plan,
    cover: "_FinalCover",
    gid: str,
    src_gid: str,
    members: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """Whether `gid` can host every rename of contributor `src_gid`."""
    group_graph, attrs, rendered = plan.group_graph, plan.attrs, cover.rendered
    # `attrs[gid].derivation` is the GROUP's classification, and a
    # ROLLUP that also carries its own renamed dimensions classifies
    # BASIC, so the derivation test alone misses it and the FINAL
    # joins the rename host back onto the rollup. That join is not
    # merely redundant: the FINAL will not dedup a grouping-set node
    # (see `node_nulls_grouping_keys`), and a join on a dimension
    # column that is non-unique in its own table (an SCD business key)
    # multiplies every rollup row. Ask what the node EMITS, which is
    # the same question the dedup asks.
    # The group the renames read holds their rows by construction:
    # built apart, the rename stream joins its host back on whatever
    # row key both were sourced at.
    if (
        attrs[gid].derivation not in GROUPING_DERIVATIONS
        and not _renders_grouping_rows(rendered[gid], environment)
        and gid not in nx.ancestors(group_graph, src_gid)
    ):
        return False
    available = _available_to_host(gid, rendered, cover.per_group)
    if not all(_hosts_rename(c, available, environment) for c in members):
        return False
    return feeder_conditions_implied(group_graph, attrs, src_gid, gid)


def _promote_rename_contributor(
    plan: _Plan,
    cover: "_FinalCover",
    src_gid: str,
    members: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """Move every rename of `src_gid` onto the first other contributor that
    hosts them all."""
    per_group = cover.per_group
    for gid in list(per_group):
        if gid == src_gid or not _hosts_renames_of(
            plan, cover, gid, src_gid, members, environment
        ):
            continue
        cover.projections.setdefault(gid, []).extend(members)
        member_addrs = {c.address for c in members}
        for old_gid in list(per_group):
            if old_gid == gid:
                continue
            per_group[old_gid] = [
                c for c in per_group[old_gid] if c.address not in member_addrs
            ]
            if not per_group[old_gid]:
                del per_group[old_gid]
        per_group[gid].extend(members)
        return


def _renders_grouping_rows(
    rendered: frozenset[str], environment: BuildEnvironment
) -> bool:
    """Whether a group renders ROLLUP/CUBE/GROUPING SETS rows: the stage-2
    twin of `node_nulls_grouping_keys`."""
    return any(
        (c := environment.concepts.get(address)) is not None
        and environment.pass_of(c) is not None
        for address in rendered
    )


def _projection_root_concepts(
    concepts: list[BuildConcept],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    addresses: set[str] = set()
    for concept in concepts:
        addresses.add(concept.address)
        grain_components = _grain_components(concept)
        addresses.update(grain_components)
        # A property's keys identify the row it belongs to (address.city ->
        # address.id), so the dim scan needs them. But a self-grained identifier
        # (grain == {itself}) may carry keys that are a COARSER parent grain
        # (a fact's customer id keyed by the fact's line grain); expanding
        # those drags the fact into an otherwise pure dimension scan. Skip keys
        # for such identifiers.
        if grain_components != {concept.address}:
            addresses.update(concept.keys or set())
    # an aggregate is read at its own grain: a key finer than it (`site` under
    # a sum by `zone`) would read a summary's rows un-rolled
    rolled = [c for c in concepts if c.is_aggregate]
    named = {c.address for c in concepts}
    return [
        c
        for address in sorted(addresses)
        if (c := _concept_at(environment, address)) is not None
        and (
            address in named
            or not any(
                finer_than_grain(c, r.grain, environment.concepts) for r in rolled
            )
        )
    ]


def _fresh_final_root_projection(
    projected: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    conditions: BuildWhereClause | None,
    arm_local: bool,
) -> StrategyNode | None:
    node = plan_source(
        SourceRequest(
            outputs=projected,
            environment=environment,
            graph=graph,
            history=history,
            conditions=conditions,
            arm_local=arm_local,
        )
    )
    if node is None or conditions is None:
        return node
    # plan_source validates a conditioned request as COMPLETE when the plan
    # merely CARRIES the condition's row args (see `_conditions_met`'s
    # found-addresses clause), on the assumption that a later step applies the
    # WHERE. This re-slice has no such after-step, so an unapplied condition
    # silently vanishes (a NULL-enrichment row rides the FINAL merge back in).
    # Wrap unless the plan provably applies it.
    for existing in (node.conditions, node.preexisting_conditions):
        if existing is not None and condition_implies(existing, conditions.conditional):
            return node
    return SelectNode(
        output_concepts=node.output_concepts,
        input_concepts=node.output_concepts,
        environment=environment,
        parents=[node],
        conditions=conditions.conditional,
    )


def _add_needed_concept(needed: set[str], concept: BuildConcept) -> None:
    needed.add(concept.address)
    if concept.grain is not None:
        needed.update(concept.grain.components)


def _add_aggregate_needed_concepts(
    needed: set[str], concept: BuildConcept, partials: Mapping[str, BuildConcept]
) -> None:
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        if concept.lineage is None:
            return
        for arg in concept.lineage.concept_arguments:
            _add_needed_concept(needed, arg)
        return
    for argument in sourced_function_arguments(concept, partials):
        for arg in get_concept_arguments(argument):
            _add_needed_concept(needed, arg)
    for group_key in concept.lineage.by:
        needed.add(group_key.address)
    for input_concept in _aggregate_row_preserving_inputs(concept, partials):
        for row_input in _row_lineage_closure(input_concept):
            if row_input.address != input_concept.address:
                _add_needed_concept(needed, row_input)


def _scalar_of_aggregate(concept: BuildConcept) -> bool:
    if concept.derivation == Derivation.AGGREGATE:
        return True
    return concept.derivation == Derivation.BASIC and any(
        _scalar_of_aggregate(c) for c in concept.concept_arguments
    )


def _reads_inner_aggregate_rows(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    grain: frozenset[str],
    partials: Mapping[str, BuildConcept],
) -> bool:
    """Every aggregate here reads only inner aggregates at `grain` and scalars of
    its keys, so its input rows are one per key: a finer parent fans them out."""
    args = [
        arg
        for c in outputs
        if c.address in primary_addrs and isinstance(c.lineage, BuildAggregateWrapper)
        for arg in _parent_supplied_args(c, primary_addrs, partials)
    ]
    return any(_scalar_of_aggregate(a) for a in args) and all(
        _function_of(a, set(grain)) for a in args
    )


def _scoped_join_twins(
    environment: BuildEnvironment, grain: frozenset[str]
) -> set[str]:
    """The other members of a scoped join relation a grain key is in, which
    pair with it wherever both sides hold the row."""
    twins: set[str] = set()
    for relation in environment.scoped_join_relations():
        if relation & grain:
            twins |= relation
    return twins - grain


def _applied_condition_reads(parents: list[StrategyNode]) -> set[str]:
    """Every concept the WHERE a parent already applied reads, through
    lineage: `min(r.v1) by r.city <= 2` reads `r.city`. A twin it reads kept
    through the dedup lets FINAL prove the aggregate side's padding fails it,
    as it does over the undeduped rows (36913)."""
    stack = [
        c
        for p in parents
        if p.preexisting_conditions is not None
        for c in p.preexisting_conditions.concept_arguments
    ]
    seen: set[str] = set()
    while stack:
        c = stack.pop()
        if c.address in seen:
            continue
        seen.add(c.address)
        if c.lineage:
            stack.extend(c.lineage.concept_arguments)
    return seen


def _parent_supplied_args(
    concept: BuildConcept, primary_addrs: set[str], partials: Mapping[str, BuildConcept]
) -> list[BuildConcept]:
    """Lineage args of `concept` that a PARENT has to supply.

    An arg that is itself a primary member is computed at this group (a `case`
    over `grouping(...)` reads the grouping virtual the same node emits), so the
    parent owns its inputs, not the arg itself. Walk through those; stop at
    everything else."""
    stack = sourced_arguments(concept, partials)
    seen: set[str] = set()
    supplied: list[BuildConcept] = []
    while stack:
        arg = stack.pop()
        if arg.address in seen:
            continue
        seen.add(arg.address)
        if arg.address in primary_addrs and arg.lineage is not None:
            stack.extend(arg.lineage.concept_arguments)
            continue
        supplied.append(arg)
    return supplied


def _with_null_members(
    node: StrategyNode,
    spans: frozenset[str],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
) -> StrategyNode:
    """The domain's rows beside the NULL member of each `?` span: the rows of
    every source binding the span `?` where it is NULL, one each, FULL-joined
    on the span (they match no dimension row). The member rides the domain
    as a value NULL, so its join back pairs null-safely with the fact's rows
    keyed on it (`get_modifiers`); `_distinct_projection` above folds the
    members into one row."""
    joins: list[NodeJoin] = []
    parents: list[StrategyNode] = [node]
    for span in sorted(spans):
        key = environment.concepts[span]
        for datasource in datasources:
            if not any(
                key.equivalent_addresses & nc.equivalent_addresses
                for nc in datasource.nullable_concepts
            ):
                continue
            member = SelectNode(
                input_concepts=[key],
                output_concepts=[key],
                environment=environment,
                datasource=datasource,
                nullable_concepts=[key],
                force_group=True,
                conditions=BuildComparison(
                    left=key, right=MagicConstants.NULL, operator=ComparisonOperator.IS
                ),
            )
            joins.append(
                NodeJoin(
                    right=member, join_type=JoinType.FULL, left=node, concepts=[key]
                )
            )
            parents.append(member)
    if len(parents) == 1:
        return node
    return MergeNode(
        input_concepts=list(node.output_concepts),
        output_concepts=list(node.output_concepts),
        environment=environment,
        parents=parents,
        node_joins=joins,
        partial_concepts=list(node.partial_concepts),
        nullable_concepts=[environment.concepts[span] for span in sorted(spans)],
    )


def _distinct_projection(
    node: StrategyNode, concepts: list[BuildConcept], environment: BuildEnvironment
) -> StrategyNode:
    """`node` deduplicated to `concepts`, whole; itself when already there."""
    usable = {o.address for o in node.usable_outputs}
    outputs = unique([c for c in concepts if c.address in usable], "address")
    grain = set(node.grain.components) if node.grain else set()
    if not outputs or (grain and grain <= {c.address for c in outputs}):
        return node
    return _forced_dedup(node, outputs, environment)


def _orthogonal_dedup(
    parent_node: StrategyNode,
    needed_concepts: list[BuildConcept],
    merge_grain_components: frozenset[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """`parent_node` collapsed to distinct rows of the needed projection and
    the merge keys it carries; itself when it cannot supply them."""
    parent_usable = {o.address for o in parent_node.usable_outputs}
    distinct_by_addr: dict[str, BuildConcept] = {}
    for needed in needed_concepts:
        distinct_by_addr.setdefault(needed.address, needed)
    for addr in sorted(merge_grain_components & parent_usable):
        key_concept = _concept_at(environment, addr)
        if key_concept is not None:
            distinct_by_addr.setdefault(addr, key_concept)
    distinct_outputs = list(distinct_by_addr.values())
    if any(o.address not in parent_usable for o in distinct_outputs):
        return parent_node
    return _forced_dedup(parent_node, distinct_outputs, environment)


def _determined_by_axis(
    concept: BuildConcept,
    grain_components: frozenset[str],
    axis: frozenset[str],
    environment: BuildEnvironment,
    rows_within_axis: bool,
) -> bool:
    """Whether the rows' identity `axis` determines `concept`, so it rides
    that identity rather than its own grain. A grain reaching past the axis
    rides it too, off rows finer than it (`r.v1` by `r.city, r.species` the
    axis `r.species` fixes, 235531)."""
    return (
        (
            grain_components.isdisjoint(axis)
            or (not grain_components <= axis and not rows_within_axis)
        )
        # The concept-map FD closure is the authority on "is this
        # determined by that": it walks grain, keys and equivalence
        # classes transitively (nation.id -> customer.id), which
        # neither a raw `keys` subset test nor
        # `BuildGrain.from_concepts` does on its own; `from_concepts`
        # folds the property hierarchy only, so an enum declared `key
        # city` that a source binds at grain(tree_id) never folds into
        # it.
        and strict_fd_determines(environment, axis, concept.address)
    ) or (
        # a value at a grain the rows determine (`sum(x) by city, species`
        # beside `tree_id`): bucketed at its own grain it pairs with the
        # rows on the keys both carry, short of `city`
        concept.is_aggregate
        and not grain_components <= axis
        and all(strict_fd_determines(environment, axis, c) for c in grain_components)
    )


def _bucket_grain(
    concept: BuildConcept,
    merge_grain_components: frozenset[str],
    parent_grain_components: frozenset[str],
    parent_outputs: set[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The grain `concept` is projected at off the parent."""
    # Each concept's natural grain is the key it functionally depends on
    # (e.g. text_id is a property of customer.id, so its grain is
    # {customer.id}). `BuildGrain.from_concepts([c])` is the wrong helper
    # here: that asks "what grain do these concepts collectively require",
    # which can include the concept itself as a self-key.
    grain_components = _grain_components(concept)
    # A dimension reached *through* the merge grain key (its `keys` are the
    # merge grain) is functionally determined by it and already lives in
    # this parent at that grain, e.g. `order.customer.id` (keys={order.id})
    # selected next to `sum(...) by order.id`. Deduping it to its own
    # key-grain ({order.customer.id}) drops `order.id`, so the FINAL merge
    # loses its join key and degrades to `ON 1=1` (fan-out). Project it at
    # the merge grain instead, keeping the join key. Only the part of the
    # merge grain this parent can SUPPLY participates: a parent that
    # carries `customer_sk` but not the sibling aggregate's `state` still
    # projects its FD dims at {customer_sk}; demanding the full axis would
    # shatter the scan into self-grain buckets with no join key.
    #
    # With no merge grain to supply (a pure projection: no aggregate, no
    # rowset, so the join plan pins nothing) fall back to
    # the parent's own grain, then to the concept's own keys. A dimension
    # this parent's rows determine must ride that identity rather than
    # dedup to its own key-grain, or two properties of one key bound by a
    # single key-grain source become two keyless GroupNodes and the merge
    # pairs every key with every value.
    axis = (merge_grain_components or parent_grain_components) & parent_outputs
    if not axis:
        axis = frozenset(concept.keys or ()) & parent_outputs
    # A member of the identity the rows are unique on: bucketed alone,
    # it shares no key with the axis's other members.
    rows_within_axis = bool(parent_grain_components) and (
        parent_grain_components <= strict_fd_closure(environment, axis)
    )
    if concept.address in axis or (
        axis
        and _determined_by_axis(
            concept, grain_components, axis, environment, rows_within_axis
        )
    ):
        return axis
    return grain_components


def _grain_wrap(
    parent_node: StrategyNode,
    grain_comps: frozenset[str],
    concepts: list[BuildConcept],
    parent_grain_components: frozenset[str],
    parent_outputs: set[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """`parent_node` aggregated to one bucket's grain; itself when already
    there or when it cannot supply the bucket."""
    if grain_comps == parent_grain_components or not grain_comps:
        return parent_node
    if not grain_comps <= parent_outputs:
        return parent_node
    grain_concepts = _concepts_at(environment, grain_comps)
    # Dedup by address, keep concept order stable.
    outputs_by_addr: dict[str, BuildConcept] = {}
    for c in concepts + grain_concepts:
        outputs_by_addr.setdefault(c.address, c)
    outputs = list(outputs_by_addr.values())
    if any(output.address not in parent_outputs for output in outputs):
        return parent_node
    return GroupNode(
        output_concepts=outputs,
        input_concepts=outputs,
        environment=environment,
        parents=[parent_node],
    )


def _wrap_for_grain(
    parent_node: StrategyNode,
    needed_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    merge_grain_components: frozenset[str] = frozenset(),
    dedup_orthogonal: bool = False,
) -> list[StrategyNode]:
    """When a parent feeds a merge edge, its grain may be wider than the
    natural grain of the concepts the merge actually wants; joining the
    parent's wider-grain rows into a per-key aggregate blows up cardinality.

    For each natural-grain bucket among `needed_concepts`, emit a GroupNode
    that aggregates `parent_node` to that grain and exposes only those
    concepts plus the grain keys. Buckets whose grain already matches the
    parent's grain pass through unchanged. Applies to intermediate aggregates
    as well as roots (a `sum(...) by (a, b)` whose downstream merge only needs
    grain `{a}` for one column)."""
    if not needed_concepts:
        return [parent_node]

    # A needed concept that is NOT functionally determined by the merge grain is
    # a finer/orthogonal row key (e.g. `product_id` next to a `group(store_id) by
    # wh_id` whose merge grain is {store_id, wh_id}). Bucketing it to its own
    # natural grain shatters the scan into per-key GroupNodes that share no join
    # key, so the FINAL merge cross-joins them ON 1=1 (a forced-join disambiguator
    # selecting a group property alongside an unrelated key). Keep the parent
    # whole at its row grain; the FINAL dedup groups it down to the output grain.
    # UNLESS the caller says that dedup never runs (`dedup_orthogonal`: a
    # ROLLUP/CUBE/GROUPING SETS sibling makes the FINAL skip it, since a dedup
    # would re-aggregate the subtotal rows); then collapse to distinct rows of
    # the needed projection + join keys HERE, one GroupNode so the join keys
    # stay beside the orthogonal dims (a leaf dim outside the grouping key list
    # must join back per distinct pair, not per source row).
    if merge_grain_components and any(
        not _fd_at_grain(concept, merge_grain_components, environment)
        for concept in needed_concepts
    ):
        if not dedup_orthogonal:
            return [parent_node]
        return [
            _orthogonal_dedup(
                parent_node, needed_concepts, merge_grain_components, environment
            )
        ]

    parent_grain = parent_node.grain or parent_node.resolve().grain
    parent_grain_components = frozenset(parent_grain.components)
    parent_outputs = {o.address for o in parent_node.usable_outputs}
    by_grain: dict[frozenset[str], list[BuildConcept]] = defaultdict(list)
    for concept in needed_concepts:
        grain_components = _bucket_grain(
            concept,
            merge_grain_components,
            parent_grain_components,
            parent_outputs,
            environment,
        )
        by_grain[grain_components].append(concept)
    return [
        _grain_wrap(
            parent_node,
            grain_comps,
            concepts,
            parent_grain_components,
            parent_outputs,
            environment,
        )
        for grain_comps, concepts in by_grain.items()
    ]


def _join_elected_bridges(
    parents: list[StrategyNode],
    bridges: Sequence[tuple[StrategyNode, frozenset[str]]],
    environment: BuildEnvironment,
    keying: frozenset[int] = frozenset(),
) -> list[StrategyNode]:
    """Join the bridges the join plan elected (`join_plan.elect_bridges`),
    each with the keys the plan pairs it on, so the merge below joins on an
    axis instead of `ON 1=1`.

    `select id, min(x) by id, min(y) by cell` leaves two aggregates, one keyed
    on `id` and one on `cell`: the row stream holding both keys bridges them.

    Each bridge joins two of the plan's islands, or keys a pairing
    (`JoinPlan.keying`): the plan states which, so no built side is read. A
    keying bridge also reaches below for a key it holds, which is what it
    exists to hold; an island bridge, for one it does not."""
    if len(parents) < 2:
        return parents
    parents = list(parents)
    for bridge, keys in bridges:
        if any(bridge is parent for parent in parents):
            continue
        if keys:
            concepts = _join_key_concepts([bridge], environment, set(keys))
            _carry_join_keys([bridge], concepts, environment)
            held = {o.address for o in bridge.output_concepts}
            for concept in concepts:
                # an island bridge joins on nothing without its keys
                if concept.derivation == Derivation.ROOT and (
                    id(bridge) in keying or concept.address not in held
                ):
                    _widen_scan_chain(bridge, concept, environment=environment)
        parents.append(bridge)
    return parents


def _sole_partners(plan: JoinPlan, contributors: Sequence[str]) -> frozenset[str]:
    """The sides some contributor pairs with alone under `plan`: joined
    whatever the islands, since another side exposing the same column is no
    pairing the plan states (a species value beside two scans of the trees,
    planned on `species` with only one of them)."""
    sole: set[str] = set()
    for gid in contributors:
        partners = {
            p.right if p.left == gid else p.left
            for p in plan.pairings
            if gid in (p.left, p.right)
            and p.left != p.right
            and p.kind != PairingKind.SCALAR
        }
        if len(partners) == 1:
            sole |= partners
    return frozenset(sole)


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


def _widen_to_gate_keys(
    node: StrategyNode, keys: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    return frozenset(
        concept.address
        for concept in _concepts_at(environment, keys)
        if _widen_scan_chain(node, concept, environment=environment)
    )


def _bridged_carryable(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    keys: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Of `keys`, what `gid` can carry, or a bridge its merge joins can: the
    merge's rows are that bridge's (a value by `city, tree_form` paired
    through the tree rows carries their `species`)."""
    return frozenset().union(
        *(
            carryable(group_graph, attrs, side, keys, environment)
            for side in (gid, *attrs[gid].joined_bridges)
        )
    )


def _gate_grain_keys(concepts: list[BuildConcept]) -> frozenset[str]:
    return frozenset(
        key
        for concept in concepts
        if concept.derivation == Derivation.AGGREGATE and concept.grain
        for key in concept.grain.components
    )


def _filter_arg_producers(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    candidates: Collection[str],
    missing_addrs: Collection[str],
    spans: frozenset[str] = frozenset(),
) -> dict[str, str]:
    """The group producing each `missing_addr`: a FINAL-deferred filter's
    row-arg that isn't a user output (a global aggregate compared against a
    per-key aggregate)."""
    return {
        addr: gid
        for addr in sorted(missing_addrs)
        if (gid := _filter_arg_producer(group_graph, attrs, candidates, addr, spans))
    }


def _planned_side(built: dict[str, StrategyNode], gid: str) -> StrategyNode:
    """The node of a side a join plan elected. A planned group may build
    nothing (a FINAL-only group whose outputs another group delivers, a
    disconnected scan); electing it is a plan that cannot be assembled."""
    if (node := built.get(gid)) is None:
        raise UnbuiltGroupException(
            f"[v4] join plan elected group {gid}, which built nothing."
        )
    return node


def _uncovered_final_side(
    built: dict[str, StrategyNode], planned: list[str]
) -> StrategyNode:
    """The FINAL when no group covers a mandatory concept: the first planned
    group."""
    return _planned_side(built, planned[0])


def _filter_arg_parents(
    built: dict[str, StrategyNode], producers: dict[str, str]
) -> tuple[list[StrategyNode], list[BuildConcept]]:
    """The `producers`' nodes as cross-join parents, plus the concepts they
    supply, so the FINAL filter node can pull them in as hidden inputs."""
    nodes: list[StrategyNode] = []
    concepts: list[BuildConcept] = []
    for addr, gid in producers.items():
        supplier = _planned_side(built, gid)
        concept = next(o for o in supplier.output_concepts if o.address == addr)
        # The group is being pulled in PRECISELY to supply this column, so a
        # projection that hides it defeats the purpose: the FINAL merge reads
        # parents' `usable_outputs`, so a hidden-only supplier trips the node
        # input invariant instead of rendering (a correlated inline subquery
        # whose rowset hides its own correlation key).
        if addr in supplier.hidden_concepts:
            supplier.unhide_output_concepts([concept])
        concepts.append(concept)
        if supplier not in nodes:
            nodes.append(supplier)
    return nodes, concepts


def _filter_arg_producer(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    candidates: Collection[str],
    addr: str,
    spans: frozenset[str],
) -> str | None:
    """The most derived of `candidates` outputting `addr`; beside a region's
    rows, one carrying every span first, and an aggregate group only for what
    it computes. A one-row value comes from a group
    computing it at its own grain, never off rows that merely carry it (a
    `count(tree_id) by *` beside every tree joins on nothing)."""
    return max(
        (gid for gid in candidates if addr in attrs[gid].output_concepts),
        key=lambda gid: (
            spans <= set(attrs[gid].output_concepts),
            attrs[gid].grain_components == {ALL_ROWS_ADDRESS},
            # an aggregate group builds what it computes, never a coarser
            # value its stated set carries beside (`count_distinct(tag) by
            # species` on the `city, species` group)
            attrs[gid].derivation != Derivation.AGGREGATE
            or addr in attrs[gid].primary_members,
            sum(1 for a in nx.ancestors(group_graph, gid) if a in candidates),
        ),
        default=None,
    )


@dataclass
class _FinalExtras:
    """The groups the FINAL merge joins beside its sides to evaluate its
    WHERE, by the address each is joined for, and the arguments a ROOT side
    carries through its wrap instead."""

    arg_producers: dict[str, str]
    gate_hosts: dict[str, str]
    carried: dict[str, str] = field(default_factory=dict)

    def carried_by(self, gid: str) -> list[str]:
        return [addr for addr, side in self.carried.items() if side == gid]

    @property
    def groups(self) -> list[str]:
        return list(
            dict.fromkeys([*self.arg_producers.values(), *self.gate_hosts.values()])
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


def _final_extra_sides(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    candidates: Sequence[str],
    per_group: dict[str, list[BuildConcept]],
    bridges: Sequence[str],
    filter_only_addrs: set[str],
    environment: BuildEnvironment,
) -> _FinalExtras:
    """The groups the FINAL merge joins beside its sides to evaluate its WHERE:
    each filter-only argument's producer, and the row stream computing a gate
    key none of them renders (`count(id) by genus`, genus derived). A ROOT
    contributor holds its cover, plus each argument it outputs that no other
    side does: it carries that through its wrap rather than joining again. A
    set produces no argument: it carries one only for the rows its own
    condition kept."""
    candidates = [g for g in candidates if not only_a_set(group_graph, group_edges, g)]
    sides = [*per_group, *bridges]
    roots = [g for g in per_group if attrs[g].derivation == Derivation.ROOT]
    available = set().union(
        *(
            (
                {c.address for c in per_group[gid]}
                if gid in per_group and attrs[gid].derivation == Derivation.ROOT
                else set(attrs[gid].output_concepts)
                | _merged_spellings(attrs[gid], environment)
            )
            for gid in sides
        )
    )
    spans = frozenset().union(
        *(_group_region_reads(group_graph, attrs, gid) for gid in sides)
    )
    carried = _filter_arg_producers(
        group_graph, attrs, roots, filter_only_addrs - available, spans
    )
    available |= set(carried)
    extras = _FinalExtras(
        _filter_arg_producers(
            group_graph,
            attrs,
            candidates,
            _region_paired_args(filter_only_addrs, available, spans, environment),
            spans,
        ),
        {},
        carried,
    )
    args = _concepts_at(environment, extras.arg_producers)
    absent = _gate_grain_keys(
        [
            c
            for atom in attrs[FINAL_NODE_ID].condition_atoms
            for c in _concepts_at(environment, args_holding_on_absent(atom))
        ]
    )
    for address in sorted(_gate_grain_keys(args) - available):
        # a ROOT side holding the key of a gate that holds on an absent group
        # carries it: a second scan beside it pairs the gate with rows the
        # side never filtered, and their padding passes
        if address in absent and (
            root := next(
                (g for g in roots if address in attrs[g].output_concepts), None
            )
        ):
            extras.carried[address] = root
        elif host := _gate_key_row_stream(address, attrs, candidates):
            extras.gate_hosts[address] = host
    return extras


def _join_gate_hosts(
    parents: list[StrategyNode],
    gate_keys: frozenset[str],
    extras: _FinalExtras,
    built: dict[str, StrategyNode],
) -> list[StrategyNode]:
    """`parents` plus the row stream the plan elected for each of `gate_keys`,
    which the plan has none of them carry (a key pinned to columns their rows
    lack)."""
    for address in sorted(gate_keys):
        host = extras.gate_hosts.get(address)
        if host and (node := _planned_side(built, host)) not in parents:
            parents = parents + [node]
    return parents


def _group_region_reads(
    group_graph: nx.DiGraph, attrs: dict[str, GroupAttrs], gid: str
) -> frozenset[str]:
    """The region domains `gid` reads, as `region_reads` finds them on its
    built node: a rowset boundary's body reads are the body's."""
    out: set[str] = set()
    stack, seen = [gid], set()
    while stack:
        g = stack.pop()
        if g in seen or g not in attrs:
            continue
        seen.add(g)
        out |= attrs[g].extent_spans
        if attrs[g].derivation == Derivation.ROWSET and g != gid:
            continue
        stack.extend(group_graph.predecessors(g))
    return frozenset(out)


def _region_reads_by_side(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    parents: Sequence[StrategyNode],
    origin: dict[int, str],
) -> dict[int, frozenset[str]]:
    """The region domains each side reads, off the groups it holds
    (`side_members`): a merge assembled below the consumer reads its sides'."""
    reads: dict[int, frozenset[str]] = {}
    for parent in parents:
        if (members := side_members(parent, origin)) is None:
            raise ValueError(
                f"[v4] {type(parent).__name__} parent maps to no planned group; "
                "its region reads are unplanned."
            )
        reads[id(parent)] = frozenset().union(
            *(_group_region_reads(group_graph, attrs, gid) for gid in members)
        )
    return reads


def _planned_region_reads(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    parents: Sequence[StrategyNode],
    origin: dict[int, str],
) -> list[frozenset[str]]:
    """Each of `parents`' region reads, off the group the plan built it for."""
    reads = []
    for parent in parents:
        if (gid := _origin_group(parent, origin)) is None:
            raise ValueError(
                f"[v4] {type(parent).__name__} parent maps to no planned group; "
                "its region reads are unplanned."
            )
        reads.append(_group_region_reads(group_graph, attrs, gid))
    return reads


def _region_paired_args(
    filter_only: set[str],
    available: set[str],
    spans: frozenset[str],
    environment: BuildEnvironment,
) -> set[str]:
    """The FINAL atom's hidden inputs no contributor supplies. Beside a
    region's rows an aggregate pairs on its grain, read off the row stream
    (`coalesce(sum(amount) by status, 0)` needs each row's `status`)."""
    missing = filter_only - available
    if not spans:
        return missing
    grain = _gate_grain_keys(_concepts_at(environment, missing))
    return missing | (grain - available)


def _required_final_contract(attrs: dict[str, GroupAttrs]) -> FinalAssemblyContract:
    contract = attrs[FINAL_NODE_ID].final_contract
    if contract is None:
        raise ValueError("FINAL contract missing; Stage 2 must declare final_contract")
    return contract


def _group_to_grain_if_required(
    node: StrategyNode,
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    environment: BuildEnvironment,
) -> StrategyNode:
    """Dedup a non-grouping FINAL contributor to the requested output grain.

    A row-preserving contributor (a ROOT scan or plain projection) whose source
    grain is finer than the selected concepts' grain must be grouped down to
    that grain; otherwise duplicate rows at the coarser grain survive into the
    output and inflate any downstream aggregate that reads them. This is the
    dedup the FINAL assembly otherwise skips for the single-contributor case.

    The group-required decision is made against the user-requested concepts
    only, but the GroupNode keeps any hidden grain keys the node exposed for
    sibling joins: grouping by them alongside the requested columns preserves
    those keys (and the join handle) without changing the dedup grain.
    Aggregates already sit at their own grain and are left untouched; a
    window's rows are its own grain's, which a select of its value beside a
    coarser column repeats (`select g, rank(x) over (order by g)`). A
    MergeNode resolves its own grouping via `force_group`."""
    targets = _final_dedup_targets(node, mandatory_list, final_contract, environment)
    return node if targets is None else _dedup_to_targets(node, targets, environment)


def _final_dedup(
    node: StrategyNode,
    holds: frozenset[str],
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]]:
    """`_group_to_grain_if_required`, and what of `holds` the dedup keeps."""
    targets = _final_dedup_targets(node, mandatory_list, final_contract, environment)
    if targets is None:
        return node, holds
    return _dedup_to_targets(node, targets, environment), holds & {
        t.address for t in targets
    }


def _final_dedup_targets(
    node: StrategyNode,
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    environment: BuildEnvironment,
) -> list[BuildConcept] | None:
    """The outputs the FINAL dedup projects `node` to; None when it keeps it."""
    if not final_contract.deduplicate_to_grain:
        return None
    contract_outputs = [
        concept
        for concept in mandatory_list
        if concept.address in final_contract.output_addresses
    ]
    if isinstance(node, WindowNode) and any(
        _reads_aggregate(o) for o in node.output_concepts
    ):
        return None
    if (
        node.force_group
        and not _holds_summary_rows(node, contract_outputs)
        and not _groups_past_outputs(node, contract_outputs, environment)
    ):
        return None
    # A non-standard-grouping (ROLLUP/CUBE/GROUPING SETS) contributor's rows are
    # already final-shape: subtotal/total rows are distinct outputs, so a dedup
    # to the requested grain re-aggregates them away (and a grouping()-derived
    # dim can't be re-grouped outside its grouping set). Flat passthrough.
    # Skipping the dedup here is what obliges the FINAL not to join such a
    # node on a non-unique key: same predicate, both sides.
    if node_nulls_grouping_keys(node):
        return None
    if check_if_group_required(
        downstream_concepts=contract_outputs,
        parents=[node.resolve()],
        environment=environment,
    ).required is not True and not _merged_past_outputs(
        node, contract_outputs, environment
    ):
        return None
    held = {o.address for o in node.output_concepts}
    # A requested output no column names directly surfaces under a pseudonym:
    # a struct field under its origin address (`s.a` for `local.a`), a merged
    # derivation under its own (`merged_lat` for `latitude`), beside `tree_id`
    # matched by name. Keep the covering output so the projection renders; the
    # CTE layer maps the two by pseudonym for the user-facing alias.
    by_pseudonym = [m for m in contract_outputs if m.address not in held]
    return [
        o
        for o in node.output_concepts
        if o.address in final_contract.output_addresses
        or any(output_covers(o, m) for m in by_pseudonym)
    ]


def _merged_past_outputs(
    node: StrategyNode, outputs: list[BuildConcept], environment: BuildEnvironment
) -> bool:
    """An ungrouped merge supplying a shown column off rows on a key the
    outputs do not determine: a shown property's grain is its key, so rows at
    `(city, species)` read as unique at `city, tree_form` though two species
    share a form (`SelectGrain.rows_past_a_property_key`). A key a shown
    derived value is keyed by is the select's own (`sum(amt) by customer`);
    a rowset's column is a column of its rows, as a root one is, anchoring
    them only while no shown aggregate groups by its value."""
    if not isinstance(node, MergeNode) or node.resolve().group_required:
        return False
    shown = {a for c in outputs for a in (c.address, *c.equivalent_addresses)}
    keyed = {
        k
        for c in outputs
        if c.derivation not in (Derivation.ROOT, Derivation.ROWSET)
        for k in c.grain.components
    }
    closure = strict_fd_closure(environment, shown | keyed)
    return any(
        not _resolved_grain(parent) <= closure
        for parent in node.parents
        if shown & {o.address for o in parent.usable_outputs}
    )


def _reads_aggregate(concept: BuildConcept, seen: frozenset[str] = frozenset()) -> bool:
    """A window ordered by an aggregate that inherits the select's grain gives
    the select its keys, not itself (`_grain_contribution`), so its rows
    already sit at the select's grain. A rowset column is a column of its
    rows, whatever its body computed."""
    if concept.derivation == Derivation.ROWSET:
        return False
    for arg in concept.concept_arguments:
        if arg.address in seen:
            continue
        if isinstance(arg.lineage, BuildAggregateWrapper):
            if arg.lineage.grain_inherited:
                return True
            continue
        if arg.is_aggregate or _reads_aggregate(arg, seen | {arg.address}):
            return True
    return False


def _finish_read_partials(
    node: StrategyNode,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """A BASIC over a summary's partial (`max(x) by * - max(x)` by form, off
    per-species maxima) reads the finished value: the rows are re-summed to
    the partial's own grain first. Computed off the partial, it is one value
    per summary row (`Rollup.value_off_a_partial_is_per_summary_row`)."""
    resolved = node.resolve()
    held = {o.address for o in node.output_concepts}
    # what the node already computed rides through as itself
    read = {
        arg.address
        for c in outputs
        if c.address in primary_addrs - held and c.lineage is not None
        for arg in c.lineage.concept_arguments
    }
    pending = [
        c
        for c in pending_rollups(resolved.rollup_concepts, resolved.grain)
        if c.address in read
    ]
    grains = {pairing_keys(c.grain.components) for c in pending}
    if len(grains) != 1 or not (keys := next(iter(grains))) or not keys <= held:
        return node
    closure = strict_fd_closure(environment, keys)
    partials = {c.address for c in pending}
    targets = [
        o
        for o in node.output_concepts
        if o.address in closure
        or o.address in partials
        or o.granularity == Granularity.SINGLE_ROW
    ]
    if not (read | {c.address for c in outputs if c.address in held}) <= {
        o.address for o in targets
    }:
        return node
    return _dedup_to_targets(node.copy(), targets, environment)


def _dedup_to_targets(
    node: StrategyNode, targets: list[BuildConcept], environment: BuildEnvironment
) -> StrategyNode:
    if isinstance(node, MergeNode):
        # Narrow to the requested grain *before* force-grouping: a MergeNode
        # exposes its join/filter columns as outputs, so force_group alone
        # would GROUP BY the full merge grain and dedup nothing.
        node.force_group = True
        node.set_output_concepts(
            unique(targets, "address"), rebuild=False, change_visibility=False
        )
        node.rebuild_cache()
        return node
    # A rollable aggregate exposed by a row-preserving scan being grouped to a
    # coarser grain is a precomputed value at the finer grain (a
    # materialized-root rollup from a finer summary table), so re-aggregate it
    # with SUM rather than dedup it. Exact-grain materialized aggregates never
    # reach here: their scan already matches the target grain, so no group is
    # required.
    rollup = _stored_partials(node, targets)
    return GroupNode(
        output_concepts=targets,
        input_concepts=targets,
        environment=environment,
        parents=[node],
        partial_concepts=list(node.partial_concepts),
        preexisting_conditions=node.preexisting_conditions,
        hidden_concepts=set(node.hidden_concepts) if node.hidden_concepts else None,
        rollup_concepts=rollup or None,
    )


def _stored_partials(
    node: StrategyNode, targets: list[BuildConcept]
) -> list[BuildConcept]:
    """The rollable aggregates of `targets` that `node` holds as partials, at a
    grain finer than their own. One at its own grain is final, a value of its
    keys, which a coarser dedup groups by and never re-sums
    (`SelectGrain.by_keys_split_tuple`)."""
    resolved = node.resolve()
    # a finished aggregate joined beside finer rows is no partial of them
    held = {c.address for c in resolved.rollup_concepts}
    rollable = [
        o
        for o in targets
        if o.address in held and o.is_aggregate and _is_rollable_aggregate(o)
    ]
    return pending_rollups(rollable, resolved.grain) if rollable else []


def _groups_past_outputs(
    node: StrategyNode, outputs: list[BuildConcept], environment: BuildEnvironment
) -> bool:
    """A grouping that kept a key the outputs do not determine (a derived
    key's own grain, `species` of `fc`) holds a row per value of it. Hidden,
    it counts when it keys a property shown without it: `tree_form as f`
    grouped by `species` repeats a form per species
    (`SelectGrain.hidden_key_repeats_property`). A filtered value's keys are
    the one exception where its condition reads finer than them: `select
    name, bulk_name` is a row per product."""
    closure = strict_fd_closure(environment, {c.address for c in outputs})
    hidden = node.hidden_concepts or set()
    keys_of = partial(_keys_of, outputs)
    property_keys = keys_of(
        lambda c: c.purpose == Purpose.PROPERTY
        and not isinstance(c.lineage, BuildFilterItem)
    ) - keys_of(partial(_collapsed_filter, environment=environment))
    return any(
        o.address not in closure
        and not o.is_aggregate
        and (o.address not in hidden or o.address in property_keys)
        for o in node.output_concepts
    )


def _collapsed_filter(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """A filtered value whose condition reads finer than its keys: one value
    per key where any row of it passes, so its rows are its keys'."""
    return isinstance(concept.lineage, BuildFilterItem) and any(
        not build_fd_determines(environment, set(concept.keys or ()), arg.address)
        for arg in concept.lineage.where.row_arguments
    )


def _keys_of(
    outputs: list[BuildConcept], which: Callable[[BuildConcept], bool]
) -> set[str]:
    return {key for c in outputs if which(c) for key in c.keys or ()}


def _holds_summary_rows(node: StrategyNode, outputs: list[BuildConcept]) -> bool:
    """A grouping that kept a summary's keys (a join handle a filter needed)
    still holds a summary value per summary row; the dedup to the requested
    grain is the re-sum that finishes it."""
    resolved = node.resolve()
    demanded = {c.address for c in outputs}
    return any(
        c.address in demanded
        for c in pending_rollups(resolved.rollup_concepts, resolved.grain)
    )


def _hide_final_only_grain_keys(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    node: StrategyNode,
    mandatory_addresses: set[str],
) -> None:
    output_addrs = {o.address for o in node.output_concepts}
    grain_addrs = set(attrs[gid].grain_components)
    for anc in nx.ancestors(group_graph, gid):
        if anc != FINAL_NODE_ID and attrs[anc].derivation in GROUPING_DERIVATIONS:
            grain_addrs |= set(attrs[anc].grain_components)
    hide = (grain_addrs & output_addrs) - mandatory_addresses
    if not hide:
        return
    existing = set(node.hidden_concepts or set())
    node.hidden_concepts = existing | hide
    node.rebuild_cache()


def _group_applies_conditions(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    where: BuildWhereClause,
    environment: BuildEnvironment | None = None,
) -> bool:
    """Whether the atoms placed at `gid`, or above it and still holding on its
    rows, imply `where`.

    A FINAL-deferred atom can be double-placed at a lower host (the aggregate
    group's pre-filter wrapper). Re-applying it on a sole contributor is at
    best redundant; for a ROLLUP contributor it is destructive: the feeder
    re-join pairs on grouping keys the ROLLUP NULLs at subtotal rows, so the
    subtotal/total rows drop."""
    held = where_of(
        _atoms_at(attrs, gid)
        + accumulated_atoms_above(group_graph, attrs, gid)
        + _atoms_of_groups_aggregated(group_graph, attrs, gid, environment)
    )
    return held is not None and condition_implies(held.conditional, where.conditional)


def _atoms_of_groups_aggregated(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment | None,
) -> list[BoolExpr]:
    """The atoms of a grouping ancestor `gid` re-aggregates: when every input
    `gid` reads is that ancestor's output or a function of its grain, `gid`
    holds only the groups the atom kept (`sum(sum(x) by city, species) by
    tree_form` under a WHERE placed on the `(city, species)` group). A row
    value it read beside them would re-admit the rows the atom rejected, as
    would another rowset's column, reached through a join key: its rows were
    joined past the atom (`rank t.w0 over r.v0` under `union join`)."""
    group = attrs[gid]
    if environment is None or group.derivation not in GROUPING_DERIVATIONS:
        return []
    atoms: list[BoolExpr] = []
    for anc in group_graph.predecessors(gid):
        a = attrs.get(anc)
        if a is None or a.derivation not in GROUPING_DERIVATIONS:
            continue
        reach = set(a.output_concepts) | strict_fd_closure(
            environment, a.grain_components
        )
        if set(group.input_concepts) <= reach and environment.rowsets_of(
            group.input_concepts
        ) <= environment.rowsets_of(a.output_concepts):
            atoms.extend(x for x in a.condition_atoms if x not in atoms)
    return atoms


def _aggregate_input_rows(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The columns the rows aggregate `gid` reads hold: what its input groups
    carry, less what its scalar input projection hides (the arguments of a
    CASE it computes inline)."""
    a = attrs[gid]
    held = frozenset().union(
        *(
            carries(attrs[p], frozenset(), frozenset(), environment)
            for p in group_graph.predecessors(gid)
        )
    )
    outputs = _concepts_at(environment, a.output_concepts)
    primary = set(a.primary_members)
    scalar = _aggregate_scalar_inputs(
        outputs, primary, frozenset(), frozenset(), environment
    )
    if not scalar:
        return held
    return held & _aggregate_input_keep(outputs, primary, scalar)


def _row_condition_before_aggregate(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    where: BuildWhereClause,
    environment: BuildEnvironment,
) -> bool:
    """Whether a sole aggregate contributor's input rows hold every row arg of
    the FINAL WHERE, so it applies before the aggregate."""
    if attrs[gid].derivation not in AGGREGATING_DERIVATIONS:
        return False
    held = _aggregate_input_rows(group_graph, attrs, gid, environment)
    return bool(held) and all(arg.address in held for arg in condition_row_args(where))


def _push_row_condition_before_group(
    node: StrategyNode,
    where: BuildWhereClause,
    environment: BuildEnvironment,
) -> bool:
    """Filter the input rows of the aggregate `node` builds, when they carry
    every row arg of `where`; a gate fed beside the rows (`count(x) by * > 1`
    over a nested aggregate) is left to the FINAL WHERE."""
    current = node
    while isinstance(current, SelectNode) and len(current.parents) == 1:
        current = current.parents[0]
    if not isinstance(current, GroupNode) or not current.parents:
        raise ValueError(
            f"[v4] planned to apply {where.conditional} before an aggregate, "
            f"but the contributor built {type(current).__name__}. This is a "
            "planner bug."
        )
    held = _output_addresses(current.parents)
    if any(arg.address not in held for arg in condition_row_args(where)):
        return False
    current.parents = [_filtered_rows(list(current.parents), where, environment)]
    current.rebuild_cache()
    return True


def _filtered_rows(
    parents: list[StrategyNode], where: BuildWhereClause, environment: BuildEnvironment
) -> SelectNode:
    """`parents`' rows under `where`, with every column they output."""
    outputs = list(
        {o.address: o for parent in parents for o in parent.output_concepts}.values()
    )
    return SelectNode(
        input_concepts=outputs,
        output_concepts=outputs,
        environment=environment,
        parents=parents,
        conditions=where.conditional,
    )


def _clear_groupmate_completed_partials(
    node: StrategyNode, environment: BuildEnvironment
) -> None:
    """Un-mark a scoped-join key the merge itself completes.

    A subset-side member (`subset join a.store = b.store`, a ⊆ b) is partial on
    its own contributor (it spans only the subset domain), but this merge pairs
    it with its complete group-mate via the authored equality, so the merged
    relation spans the anchor's domain and the key renders as the coalesced
    group axis. Leaving it partial trips the final no-complete-source guard
    for a value that is in fact complete here.

    A relation whose anchor members are ABSENT from the plan entirely (the
    query never references the anchor side, so it was never sourced) is pure
    domain metadata: the subset side's own domain IS the output domain, and
    its partial clears too (collapsing to the subset side alone)."""
    if not node.partial_concepts or not environment.scoped_join_key_groups:
        return
    complete_outputs: set[str] = set()
    all_outputs: set[str] = set()
    for parent in node.parents:
        parent_partial = {c.address for c in parent.partial_concepts}
        all_outputs |= {c.address for c in parent.output_concepts}
        complete_outputs |= {
            c.address for c in parent.output_concepts if c.address not in parent_partial
        }
    rowset_addresses = {
        c.address
        for parent in node.parents
        for c in parent.output_concepts
        if c.derivation == Derivation.ROWSET
    }
    keep: list[BuildConcept] = []
    for concept in node.partial_concepts:
        mates: set[str] = set()
        for canonical, members in environment.scoped_join_key_groups.items():
            if concept.address in members or concept.address == canonical:
                mates |= (members | {canonical}) - {concept.address}
        if not mates:
            keep.append(concept)
            continue
        if concept.derivation == Derivation.ROWSET:
            # A boundary-marked subset member clears through a complete mate,
            # or when no mate is in the plan at all.
            if mates & complete_outputs or not mates & all_outputs:
                continue
            keep.append(concept)
            continue
        # A RAW datasource-bound member (`subset join cust = members.mid`) is
        # partial on its own contributor but complete through the relation when
        # its mate is a ROWSET handle carrying the anchor's whole domain: the
        # key renders as the coalesced axis, exactly as for a rowset-handle
        # member. Without a complete ROWSET mate it must keep tripping the
        # guard; that is the deliberate author-facing error for a member whose
        # only binding is its own scoped declaration.
        if mates & complete_outputs & rowset_addresses:
            continue
        keep.append(concept)
    if len(keep) != len(node.partial_concepts):
        node.partial_concepts = keep
        node.partial_lcl = LooseBuildConceptList(concepts=keep)


def _filter_only_root_concepts(
    gid: str,
    group_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The bucket's filter-only WHERE args its projection lacks."""
    # A filter-only WHERE arg the SELECT never projects (a dim attribute
    # FD by this dim bucket's key) is not in `group_concepts`, so
    # `_root_atoms_satisfiable_from` would drop its atom and the fresh
    # re-source would lose the WHERE. When such an arg was peeled INTO
    # this bucket (a primary member), add it to the projection so
    # plan_source sources the dim table and applies the filter. It
    # isn't mandatory, so the FINAL merge selects only the outputs and
    # never leaks it. Restricted to bucket members so a
    # global-aggregate/cross-arm filter arg (handled as a hidden
    # cross-join input via `_filter_arg_parents`) is untouched.
    bucket_members = _own_members(attrs, gid)
    seen_group_addrs = {c.address for c in group_concepts}
    # A materialized aggregate's scan applies a WHERE finer than its grain
    # itself (`ConceptAttrs.scan_filtered`); projecting that filter column
    # would read the summary's rows at the filter's grain, un-rolled.
    rolled = [c for c in group_concepts if c.is_aggregate]
    return [
        c
        for address in sorted(
            arg.address
            for atom in _atoms_at(attrs, gid)
            for arg in atom.row_arguments
            if arg.address in bucket_members
        )
        if address not in seen_group_addrs
        and (c := _concept_at(environment, address)) is not None
        and not any(finer_than_grain(c, r.grain, environment.concepts) for r in rolled)
    ]


def _fresh_root_resource(
    gid: str,
    node: StrategyNode,
    group_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    root_request: RootRequest,
    graph: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> StrategyNode | None:
    """The root re-sourced over `group_concepts`, or None when `node`
    already answers it or an atom is one the scan cannot state."""
    root_atoms = _atoms_at(attrs, gid)
    satisfiable = _root_atoms_satisfiable_from(root_atoms, group_concepts)
    # The fresh re-source keeps the root group's own WHERE, and is
    # skipped when an atom is one the scan cannot state (its value
    # comes from a constraint parent): `node` alone applies it.
    # The root re-sources under the scope it was built under.
    with under_span_scope(environment, root_request.scope):
        # a region domain's rows are identified by its spans: a
        # rename it carries (`group_id as g`) adds no grain of its own
        projected = (
            unique(group_concepts, "address")
            if attrs[gid].extent_spans
            else _projection_root_concepts(group_concepts, environment)
        )
        request = RootRequest(
            frozenset(c.address for c in projected),
            where_of(satisfiable),
            environment.span_scope,
            preexisting=root_request.preexisting,
        )
        # Only a request the built node does not answer is planned:
        # the preserved keys and filter-only args widened it beyond
        # what the scan carries, or the scope moved.
        return (
            _fresh_final_root_projection(
                projected,
                environment,
                graph,
                history,
                request.conditions,
                arms_delivered,
            )
            if projected
            and len(satisfiable) == len(root_atoms)
            and not request.answered_by(node, root_request)
            else None
        )


def _wrap_root_for_merge(
    gid: str,
    node: StrategyNode,
    merge_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    projection_grain: frozenset[str],
    grouping_sibling: bool,
) -> list[StrategyNode]:
    if not attrs[gid].extent_spans:
        return _wrap_for_grain(
            node,
            merge_concepts,
            environment,
            projection_grain,
            dedup_orthogonal=grouping_sibling,
        )
    # A region's rows are identified by ALL its spans together:
    # bucketing the keys by natural grain would stitch each back
    # on its own and NULL the rest on the extension rows.
    wrapped = _distinct_projection(node, merge_concepts, environment)
    wrapped.region_spans = attrs[gid].extent_spans
    return [wrapped]


def _resourced_root_contributor(
    gid: str,
    node: StrategyNode,
    group_concepts: list[BuildConcept],
    projection_grain: frozenset[str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    root_request: RootRequest,
    graph: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
    grouping_sibling: bool,
) -> tuple[StrategyNode, list[StrategyNode]]:
    """A ROOT contributor to FINAL, re-sourced when the merge needs more of
    it than its build carries (preserved join keys, filter-only args), and
    wrapped to the grain the merge joins it at: the source and its wraps."""
    filter_only_concepts = _filter_only_root_concepts(
        gid, group_concepts, attrs, environment
    )
    group_concepts.extend(filter_only_concepts)
    fresh = _fresh_root_resource(
        gid,
        node,
        group_concepts,
        attrs,
        environment,
        root_request,
        graph,
        history,
        arms_delivered,
    )
    if fresh is not None:
        node = fresh
    # The filter-only args above exist so the scan can SOURCE and APPLY
    # the WHERE; they are not columns the merge consumes. Bucketing them
    # by natural grain shatters off a GroupNode at the filter's own grain
    # (`date_dim.date` -> {date_sk}) that projects nothing anyone reads,
    # and it shares no key with the real projection, so the merge
    # cross-joins it ON 1=1. The condition is already applied inside
    # `node`, so dropping them here loses nothing.
    merge_concepts = [c for c in group_concepts if c not in filter_only_concepts]
    wrapped = _wrap_root_for_merge(
        gid,
        node,
        merge_concepts,
        attrs,
        environment,
        projection_grain,
        grouping_sibling,
    )
    return node, wrapped


def _resourced_root_bridge(
    gid: str,
    node: StrategyNode,
    keys: frozenset[str],
    filter_only: set[str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    root_request: RootRequest | None,
    graph: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> StrategyNode:
    """A ROOT bridge supplies only the keys it pairs on. Where one unfiltered
    scan of its own binds them (`species, tree_form` off the species lookup,
    not the trees joined to it), it is re-sourced and deduplicated to them as
    a ROOT contributor is, so the FINAL joins the lookup instead of
    regrouping the row stream. A re-source reading more (a join, a WHERE)
    builds a second copy of rows the bridge's own node already shares. A
    bridge holding an argument of the FINAL's WHERE stays whole: the WHERE
    reads it there."""
    if (
        root_request is None
        or attrs[gid].derivation != Derivation.ROOT
        or attrs[gid].extent_spans
        or filter_only & {o.address for o in node.output_concepts}
    ):
        return node
    source, wraps = _resourced_root_contributor(
        gid,
        node,
        _concepts_at(environment, keys),
        keys,
        attrs,
        environment,
        root_request,
        graph,
        history,
        arms_delivered,
        False,
    )
    leaves = set(_leaf_datasources(source))
    lookup = (
        len(leaves) == 1
        and leaves < set(_leaf_datasources(node))
        and source.conditions is None
    )
    return wraps[0] if lookup and len(wraps) == 1 else node


def _sole_conditions_applied(
    gid: str,
    sole_node: StrategyNode,
    final_conditions: BuildWhereClause | None,
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> bool:
    """Whether the sole contributor already applies the WHERE deferred onto
    FINAL, pushing a population-scope row condition before its aggregate."""
    if final_conditions is None:
        return False
    if _group_applies_conditions(
        group_graph, attrs, gid, final_conditions, environment
    ):
        return True
    # A row condition available on the contributor's input is
    # population-scope. Apply it there before aggregation rather than
    # materializing the same input as a filter-only sibling. This also
    # preserves ROLLUP subtotal rows whose grouping keys become NULL.
    if not final_conditions.existence_arguments and _row_condition_before_aggregate(
        group_graph, attrs, gid, final_conditions, environment
    ):
        return _push_row_condition_before_group(
            sole_node, final_conditions, environment
        )
    return False


def _gate_pairs_sole(
    gid: str,
    sole_node: StrategyNode,
    sole_avail: frozenset[str],
    filter_only_addrs: set[str],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> bool:
    """Whether a WHERE gate's producer pairs with the sole contributor on its
    grain, widening the contributor to the gate keys it can carry."""
    # a gate's producer pairs on its grain, which the dedup would strip
    missing = _concepts_at(environment, filter_only_addrs - sole_avail)
    gate_keys = _gate_grain_keys(missing)
    # a gate pairs on its whole grain: one key short, it keeps the rows
    # it rejected on another (`SelectGrain.gate_paired_short_of_its_grain`)
    # the all-rows marker of a `by *` gate is no key to carry
    asked = _bridged_carryable(
        group_graph, attrs, gid, pairing_keys(gate_keys - sole_avail), environment
    )
    _widen_to_gate_keys(sole_node, asked, environment)
    return bool(gate_keys & (sole_avail | asked))


def _feeders_pair_sole(
    gid: str,
    sole_node: StrategyNode,
    filter_only_addrs: set[str],
    mandatory_addresses: set[str],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    cover: "_FinalCover",
    environment: BuildEnvironment,
    arg_candidates: Sequence[str],
) -> bool:
    """Whether a FINAL-deferred condition's feeder pairs with the sole
    contributor on a column its dedup to the output grain would strip.

    A feeder joining a region holder on its span (`select name where status
    is null`: the condition scan carries `customer_id`, the domain hides it),
    or on a column the holder carries beside its outputs (`count(order_id)
    by city`), which the dedup to `name` would strip. A feeder pairs on what
    its rows hold or can be widened to."""
    sole_avail = cover.holds(gid)
    gate_paired = _gate_pairs_sole(
        gid, sole_node, sole_avail, filter_only_addrs, group_graph, attrs, environment
    )
    feeder_outs = [
        carries(attrs[feeder], frozenset(), frozenset(), environment)
        for feeder in _filter_arg_producers(
            group_graph, attrs, arg_candidates, filter_only_addrs - sole_avail
        ).values()
    ]
    scoped_addrs = environment.all_scoped_join_group_members()
    relation_paired = any(outs & scoped_addrs for outs in feeder_outs)
    spans = _group_region_reads(group_graph, attrs, gid)
    region_paired = bool(spans) and any(
        outs & (spans | sole_avail) - mandatory_addresses for outs in feeder_outs
    )
    return relation_paired or region_paired or gate_paired


def _feeder_joined_sole(
    gid: str,
    sole_node: StrategyNode,
    outputs: list[BuildConcept],
    apply_final_conditions: Callable[[StrategyNode, str, frozenset[str]], StrategyNode],
    cover: "_FinalCover",
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    environment: BuildEnvironment,
) -> StrategyNode:
    """The raw contributor under the condition its feeder joins back on, then
    deduped to the output grain."""
    # A FINAL-deferred presence-probe filter joins its feeder back on the
    # probe's key group. The normal path hides non-mandatory grain keys and
    # dedups to the output grain FIRST, which strips the join key and
    # degrades the feeder join to 1=1; apply the condition over the raw
    # contributor (keys intact), then dedup the filtered rows. Same path
    # for a feeder that participates in a scoped relation with this
    # contributor (`where return_demos.r_ticket is not null` over a
    # `union join return_demos.demo_id = c_demo` selecting only c_name):
    # its join back rides the relation axis, which only the raw
    # contributor can still widen to.
    conditioned = apply_final_conditions(sole_node, gid, cover.holds(gid))
    # The feeder join reads the probe at ITS OWN row grain (the fact
    # side of the relation), fanning the contributor out; the merge's
    # claimed grain predates that join, so grain-satisfaction checks
    # wave the dedup through. Collapse explicitly to the requested
    # outputs after the filter.
    if conditioned is not sole_node and final_contract.deduplicate_to_grain:
        final_node: StrategyNode = _dedup_to_mandatory(
            conditioned, {c.address for c in mandatory_list}, environment
        )
    else:
        final_node = _group_to_grain_if_required(
            conditioned, mandatory_list, final_contract, environment
        )
    _bridge_pseudonyms(final_node, outputs)
    return final_node


def _deduped_sole(
    gid: str,
    sole_node: StrategyNode,
    outputs: list[BuildConcept],
    applied: bool,
    apply_final_conditions: Callable[[StrategyNode, str, frozenset[str]], StrategyNode],
    cover: "_FinalCover",
    mandatory_list: list[BuildConcept],
    final_contract: FinalAssemblyContract,
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> StrategyNode:
    """The contributor deduped to the output grain, then under the WHERE
    deferred onto FINAL unless it already applies it."""
    # The contributing group's outputs include grain keys it exposed
    # for sibling JOINs (see `_concept_sets`). At the user-
    # facing FINAL projection those keys aren't part of mandatory and
    # would otherwise leak into the SELECT. Mask them with
    # hidden_concepts; only valid at the FINAL layer, since hiding
    # them at an intermediate group blocks downstream consumers from
    # using them as JOIN keys (MergeNode validates non-hidden parent
    # outputs only).
    # A basic riding a window-over-aggregate (dimensions over a
    # ROLLUP-then-rank) passes the aggregate's grain keys through as
    # row-identity / partition columns. Those aren't this basic's declared
    # grain, so add every grouping ancestor's grain to the hide candidates;
    # otherwise the carried keys leak into the FINAL projection alongside
    # their mandatory rename.
    _hide_final_only_grain_keys(
        group_graph, attrs, gid, sole_node, {c.address for c in mandatory_list}
    )
    final_node, holds = _final_dedup(
        sole_node, cover.holds(gid), mandatory_list, final_contract, environment
    )
    # The multi-contributor path projects `per_group` directly; the
    # single-contributor path returns the node's raw output, which can name a
    # merged key under a sibling alias the user didn't write. Bridge last, so
    # the hidden bridge concepts can't perturb the grain decision above.
    _bridge_pseudonyms(final_node, outputs)
    conditioned = (
        final_node if applied else apply_final_conditions(final_node, gid, holds)
    )
    if conditioned is final_node:
        return conditioned
    # Applying a FINAL-deferred condition can wrap the contributor in a node
    # that reads it at a finer grain than the output: a membership
    # (`cust_id in <set>`) filters a contributor that carries an extra grain
    # key (`channel`) only so the IN-set subselect can read it, so the
    # filtered rows still duplicate at the output grain. Re-dedup the
    # conditioned result (no-op when it already sits at the output grain).
    return _group_to_grain_if_required(
        conditioned, mandatory_list, final_contract, environment
    )


def _assemble_sole_contributor(
    gid: str, cover: "_FinalCover", facts: "_FinalFacts"
) -> StrategyNode:
    """FINAL when one group covers every output: that group's node, deduped
    to the output grain, under the WHERE deferred onto FINAL."""
    sole_node = facts.built[gid]
    _pass_window_columns(sole_node, cover.per_group[gid])
    # A sole contributor can CONTAIN the completion merge (the ratio BASIC
    # over `subset join a.wk = b.wk` pairs both boundaries internally), so
    # the subset-side key it carries is complete here even though the
    # multi-contributor clearing at the FINAL merge never runs.
    _clear_groupmate_completed_partials(sole_node, facts.environment)
    applied = _sole_conditions_applied(
        gid,
        sole_node,
        facts.conditions,
        facts.group_graph,
        facts.attrs,
        facts.environment,
    )
    feeders_pair = (
        facts.conditions is not None
        and not applied
        and _feeders_pair_sole(
            gid,
            sole_node,
            facts.filter_only_addrs,
            {c.address for c in facts.mandatory_list},
            facts.group_graph,
            facts.attrs,
            cover,
            facts.environment,
            facts.arg_candidates,
        )
    )
    if facts.probe_args or feeders_pair:
        return _feeder_joined_sole(
            gid,
            sole_node,
            cover.per_group[gid],
            facts.apply,
            cover,
            facts.mandatory_list,
            facts.contract,
            facts.environment,
        )
    return _deduped_sole(
        gid,
        sole_node,
        cover.per_group[gid],
        applied,
        facts.apply,
        cover,
        facts.mandatory_list,
        facts.contract,
        facts.group_graph,
        facts.attrs,
        facts.environment,
    )


def _unhide_condition_reads(
    node: StrategyNode, reads: list[BuildConcept]
) -> StrategyNode:
    """`node`, a copy with `reads` unhidden when it carries any of them hidden."""
    if hidden := [c for c in reads if c.address in node.hidden_concepts]:
        node = node.copy()
        node.unhide_output_concepts(hidden)
    return node


@dataclass(frozen=True)
class _FinalArgs:
    """A FINAL contributor's filter-only WHERE args: what it holds, the
    regions it reads, the groups producing the args it lacks and their
    built nodes and columns."""

    avail: set[str]
    spans: frozenset[str]
    producers: dict[str, str]
    nodes: list[StrategyNode]
    concepts: list[BuildConcept]


def _final_args(
    gid: str,
    holds: frozenset[str],
    filter_only_addrs: set[str],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    candidates: Sequence[str],
    environment: BuildEnvironment,
) -> _FinalArgs:
    avail = set(holds)
    spans = _group_region_reads(group_graph, attrs, gid)
    producers = _filter_arg_producers(
        group_graph,
        attrs,
        candidates,
        _region_paired_args(filter_only_addrs, avail, spans, environment),
        spans,
    )
    arg_nodes, arg_concepts = _filter_arg_parents(built, producers)
    return _FinalArgs(avail, spans, producers, arg_nodes, arg_concepts)


def _final_arg_join(
    node: StrategyNode,
    gid: str,
    keep: list[BuildConcept],
    args: _FinalArgs,
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    environment: BuildEnvironment,
) -> dict[str, Any]:
    """The planned join of contributor `node` with its WHERE arguments'
    producers, the keys it asks for carried onto both."""
    feeders = list(dict.fromkeys(args.producers.values()))
    origin = {id(built[f]): f for f in feeders} | {id(node): gid}
    asks = _condition_join_asks(
        attrs, args.producers, args.concepts, args.avail, args.spans, environment
    )
    plan = _condition_join_plan(
        {gid: keep},
        feeders,
        asks,
        keep,
        group_graph,
        attrs,
        environment,
    )
    if asks:
        _carry_asked_keys([node, *args.nodes], origin, plan, environment)
    return _planned_across([node, *args.nodes], origin, plan)


def _final_condition_gates(
    gid: str,
    producers: dict[str, str],
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
) -> frozenset[int]:
    if _gates_alone(attrs[gid]):
        return frozenset()
    return frozenset(
        id(_planned_side(built, g))
        for g in set(producers.values())
        if _gates_alone(attrs[g])
    )


def _final_existence_sources(
    final_conditions: BuildWhereClause,
    built: dict[str, StrategyNode],
    node: StrategyNode,
    feeder_cache: "_CleanFeederCache | None",
) -> tuple[list[BuildConcept], list[StrategyNode]]:
    """The membership (`x in <set>`) columns of a WHERE deferred onto FINAL
    and their subselect feeders: hosted on a merge built here, they are
    wired here too."""
    ex_groups = _condition_existence_arg_groups(final_conditions.conditional)
    ex_concepts = _flatten_arg_groups(ex_groups)
    ex_parents = (
        _existence_parents_for(ex_groups, built, skip=node, feeder_cache=feeder_cache)
        if ex_groups
        else []
    )
    return ex_concepts, ex_parents


def _apply_final_conditions(
    node: StrategyNode,
    gid: str,
    holds: frozenset[str],
    final_conditions: BuildWhereClause | None,
    filter_only_addrs: set[str],
    mandatory_list: list[BuildConcept],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    candidates: Sequence[str],
    environment: BuildEnvironment,
    feeder_cache: "_CleanFeederCache | None",
) -> StrategyNode:
    """`node`, contributor `gid` holding `holds`, under the WHERE deferred onto
    FINAL, its filter-only args' producers joined in as hidden inputs."""
    mandatory_addresses = {c.address for c in mandatory_list}
    if final_conditions is None:
        return node
    # Project only the user-requested columns. The merge below may expose
    # extra align inputs (per-arm keys folded into the align key) that
    # aren't mandatory and don't render at this layer.
    keep = [o for o in node.output_concepts if o.address in mandatory_addresses]
    args = _final_args(
        gid,
        holds,
        filter_only_addrs,
        group_graph,
        attrs,
        built,
        candidates,
        environment,
    )
    row_arg_addrs = {c.address for c in condition_row_args(final_conditions)}
    row_concepts = [
        concept for concept in node.output_concepts if concept.address in row_arg_addrs
    ]
    # a WHERE argument the contributor carries hidden is read by the WHERE, and
    # a kept output it bridges hidden (`r.tag` beside its `union` mate `t.tag`)
    # by the merge wrapping it
    node = _unhide_condition_reads(node, row_concepts + keep)
    ex_concepts, ex_parents = _final_existence_sources(
        final_conditions, built, node, feeder_cache
    )
    planned = (
        _final_arg_join(node, gid, keep, args, group_graph, attrs, built, environment)
        if args.nodes
        else {}
    )
    sources = ConditionSources(
        row_concepts=row_concepts + args.concepts,
        row_parents=args.nodes,
        existence_concepts=ex_concepts,
        existence_parents=ex_parents,
    )
    return inject_condition_at_node(
        node,
        final_conditions,
        keep,
        environment,
        sources,
        hidden_concepts=(
            {c.address for c in args.concepts} - mandatory_addresses
            if args.nodes
            else None
        ),
        input_concepts=[
            c for c in node.output_concepts if c.address not in node.hidden_concepts
        ]
        + args.concepts,
        condition_on_merge=bool(args.nodes),
        combine_existing=False,
        gates=_final_condition_gates(gid, args.producers, attrs, built),
        **planned,
    )


def _condition_join_asks(
    attrs: dict[str, GroupAttrs],
    producers: dict[str, str],
    arg_concepts: list[BuildConcept],
    avail: set[str],
    spans: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """The keys a FINAL condition's feeders join its contributor on: a gate's
    grain the contributor never projects (`sum(amount) by status > 35` over
    `select oid`), the spans of a region it holds (cross-joined, any fact
    row's value would pass for every member), and the scoped relations a
    feeder takes part in."""
    asks = (_gate_grain_keys(arg_concepts) - avail) | spans
    for feeder in set(producers.values()):
        feeder_outs = carries(attrs[feeder], frozenset(), frozenset(), environment)
        for relation in environment.scoped_join_relations():
            if feeder_outs & relation:
                asks |= relation
    return asks


def _condition_join_plan(
    cover: dict[str, list[BuildConcept]],
    extras: Sequence[str],
    asks: frozenset[str],
    mandatory: Sequence[BuildConcept],
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> JoinPlan:
    """The join plan of a merge hosting a FINAL condition: `cover` beside the
    `extras` joined to filter it, each side contracted to the `asks` it or a
    bridge its merge joins can carry."""
    return plan_final_join(
        group_graph,
        attrs,
        cover,
        mandatory,
        environment,
        _required_final_contract(attrs).authored_axes,
        contracted={
            side: _bridged_carryable(group_graph, attrs, side, asks, environment)
            for side in (*cover, *extras)
        },
        extras=extras,
    )


def _carry_asked_keys(
    nodes: list[StrategyNode],
    origin: dict[int, str],
    plan: JoinPlan,
    environment: BuildEnvironment,
) -> None:
    """Widen `nodes` to the asks `plan` finds each side can hold. Only the
    asks, not the pairing keys: a FINAL side is deduped to the output grain,
    and its plan carries name the row columns beneath that dedup (`order_id`
    under `select customer_id, label`)."""
    _carry_planned_keys(nodes, origin, dc_replace(plan, pairings=()), environment)


def _planned_across(
    parents: list[StrategyNode], origin: dict[int, str], plan: JoinPlan
) -> dict[str, Any]:
    """What resolve may pair `parents` on under `plan`; nothing when some
    side's rows are no planned group's."""
    sides = {id(parent): side_members(parent, origin) for parent in parents}
    held = [side for side in sides.values() if side is not None]
    if len(held) < len(parents):
        return {}
    return _planned_join(plan.across(held), sides)


def _planned_join(
    plan: JoinPlan, sides: dict[int, frozenset[str] | None]
) -> dict[str, Any]:
    """A MergeNode's join plan under `plan`, already read over its sides:
    which two sides pair on which keys."""
    return {
        "planned_pairs": PlannedPairs(
            {key: side for key, side in sides.items() if side is not None},
            plan.pair_keys(),
            order=plan.precedence,
        ),
    }


def _gate_key_row_stream(
    address: str, attrs: dict[str, GroupAttrs], candidates: Collection[str]
) -> str | None:
    """The row stream computing a gate's derived key: a BASIC group, never the
    gate's own feeder (which carries the key too). The select phase's first.
    Else the scan holding a property key the sides' grain determines
    (`count_distinct(tag) by tree_form` beside rows keyed by `species`)."""
    hosts = sorted(
        (attrs[gid].derivation != Derivation.BASIC, attrs[gid].is_condition, gid)
        for gid in candidates
        if attrs[gid].derivation in (Derivation.BASIC, Derivation.ROOT)
        and address in attrs[gid].output_concepts
    )
    return hosts[0][2] if hosts else None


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


def _elect_final_cover(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    groups: Sequence[str],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> _FinalCover:
    """Elect the FINAL's contributors from `groups`, off what each renders."""
    cover = _FinalCover(
        list(groups),
        elect_cover(
            group_graph,
            group_edges,
            attrs,
            groups,
            mandatory_list,
            environment,
            attrs[FINAL_NODE_ID].extent_ownership or ExtentOwnership(),
        ),
        {},
        {},
    )
    rendered = cover.rendered = renders(group_graph, group_edges, attrs, environment)
    if not cover.per_group:
        return cover
    _add_partial_completion_contributors(
        groups, cover.per_group, attrs, rendered, environment, group_graph
    )
    plan = _Plan(group_graph, group_edges, attrs)
    _fold_descendant_contributors(plan, cover, environment)
    _fold_into_argument_unnests(plan, cover, mandatory_list, environment)
    _promote_final_aliases_to_grouping_contributors(
        plan, cover, mandatory_list, environment
    )
    # last: the promotion above drops a contributor left with no concepts,
    # which is all a row-only domain ever has
    _add_region_domain_contributors(
        group_graph, attrs, groups, cover.per_group, cover.projections, environment
    )
    return cover


def _undetermined_output_keys(
    outputs: Sequence[BuildConcept],
    grain: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Output keys the suppliers' pins do not determine: a row stream supplies
    them beside a grouped value, and the merge's rows are unique only with
    them (`select city, species, city ? sum(h) by city > 2`)."""
    return frozenset(
        c.address
        for c in outputs
        if c.purpose == Purpose.KEY
        and c.derivation == Derivation.ROOT
        and not build_fd_determines_all(environment, grain, {c.address})
    )


_ApplyFinalConditions = Callable[[StrategyNode, str, frozenset[str]], StrategyNode]


@dataclass(frozen=True)
class _FinalFacts:
    """What every FINAL path reads: the plan's inputs, the WHERE deferred onto
    FINAL, the output contract, the filter-only args that WHERE reads, the
    groups that may produce them, and `apply`, which puts a contributor under
    that WHERE."""

    group_graph: nx.DiGraph
    attrs: dict[str, GroupAttrs]
    built: dict[str, StrategyNode]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    conditions: BuildWhereClause | None
    contract: FinalAssemblyContract
    filter_only_addrs: set[str]
    arg_candidates: list[str]
    apply: _ApplyFinalConditions

    @property
    def probe_args(self) -> list[BuildConcept]:
        if self.conditions is None:
            return []
        return [
            arg
            for arg in condition_row_args(self.conditions)
            if is_presence_probe(arg.address)
        ]


def _final_facts(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    mandatory_list: list[BuildConcept],
    cover: "_FinalCover",
    environment: BuildEnvironment,
    feeder_cache: "_CleanFeederCache | None",
) -> _FinalFacts:
    # A cross-arm post-merge filter (e.g. `cnt_00 <= cnt_99`) that no pre-final
    # group could host was deferred onto FINAL by `_inject_conditions`; apply it
    # as a WHERE over the assembled merge, where both columns coexist.
    atoms = attrs[FINAL_NODE_ID].condition_atoms
    conditions = where_of(atoms)
    contract = _required_final_contract(attrs)
    # Row-args a FINAL-deferred filter needs that aren't user outputs (a global
    # aggregate compared against a per-key one). Their producing groups get
    # cross-joined in as hidden inputs, else the WHERE dangles.
    filter_only_addrs = _row_argument_addresses(atoms) - {
        c.address for c in mandatory_list
    }
    # a set produces no argument: it holds only the rows its own condition kept
    candidates = [
        g for g in cover.groups if not only_a_set(group_graph, group_edges, g)
    ]
    apply = partial(
        _apply_final_conditions,
        final_conditions=conditions,
        filter_only_addrs=filter_only_addrs,
        mandatory_list=mandatory_list,
        group_graph=group_graph,
        attrs=attrs,
        built=built,
        candidates=candidates,
        environment=environment,
        feeder_cache=feeder_cache,
    )
    return _FinalFacts(
        group_graph,
        attrs,
        built,
        mandatory_list,
        environment,
        conditions,
        contract,
        filter_only_addrs,
        candidates,
        apply,
    )


def _uncovered_final(cover: "_FinalCover", facts: _FinalFacts) -> StrategyNode:
    """FINAL when the cover elected no contributor: its first group, deduped."""
    first = cover.groups[0]
    node, holds = _final_dedup(
        _uncovered_final_side(facts.built, cover.groups),
        cover.holds(first),
        facts.mandatory_list,
        facts.contract,
        facts.environment,
    )
    return facts.apply(node, first, holds)


def _merged_final(
    fa: "_FinalAssembly", mandatory_list: list[BuildConcept], graph: ReferenceGraph
) -> StrategyNode | None:
    """FINAL over several contributors: its sides shaped, bridged and gated,
    under one merge."""
    parents = _resourced_final_roots(fa)
    parents = _shaped_final_sides(fa, parents)
    parents = _joined_final_bridges(fa, parents)
    _raise_if_rowset_islanded(parents, mandatory_list, fa.environment, graph)
    shown = _final_outputs(fa, parents)
    parents = _joined_final_gates(fa, parents, shown)
    return _final_merge(fa, parents, shown)


def _assemble_final_node(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    root_requests: dict[str, RootRequest],
    cover: "_FinalCover",
    feeder_cache: "_CleanFeederCache | None" = None,
    arms_delivered: bool = False,
) -> StrategyNode | None:
    """Build the FINAL output node: merge the groups the stage-2 `cover`
    elected to cover `mandatory_list`. When a single group already covers
    every mandatory concept, return it as-is. Otherwise wrap the contributing
    groups in a MergeNode whose auto-join logic links them on shared output
    concepts.

    ROOT contributions are projected down to the needed concepts' natural
    grain via `_wrap_for_grain` so the merge join doesn't blow up cardinality
    (a customer property at customer grain instead of one row per fact
    line)."""
    if not built:
        return None
    facts = _final_facts(
        group_graph,
        group_edges,
        attrs,
        built,
        mandatory_list,
        cover,
        environment,
        feeder_cache,
    )
    per_group = cover.per_group
    if not per_group:
        return _uncovered_final(cover, facts)
    _pass_through_final_contributors(built, cover.passthroughs)
    _project_final_contributors(built, cover.projections, environment)
    if len(per_group) == 1:
        return _assemble_sole_contributor(next(iter(per_group)), cover, facts)
    fa = _final_assembly(
        group_graph,
        group_edges,
        attrs,
        built,
        mandatory_list,
        environment,
        graph,
        history,
        root_requests,
        cover,
        arms_delivered,
        facts,
    )
    return _merged_final(fa, mandatory_list, graph)


@dataclass
class _FinalAssembly:
    """What FINAL's merge path reads and fills, one record for its steps:
    the plan's inputs, the join plan over the cover, and what each side holds
    as the sides are shaped."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    built: dict[str, StrategyNode]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    graph: ReferenceGraph
    history: V4History
    root_requests: dict[str, RootRequest]
    cover: _FinalCover
    arms_delivered: bool
    final_conditions: BuildWhereClause | None
    final_contract: FinalAssemblyContract
    filter_only_addrs: set[str]
    # a filter holds what its node does, not the select grain it claims
    built_filters: dict[str, frozenset[str]]
    bridged: JoinPlan
    extras: _FinalExtras
    plan: JoinPlan
    final_merge_grain: frozenset[str]
    # the group each side's node is built for
    origin: dict[int, str]
    # the ROOT contributors the FINAL itself grouped to the merge grain
    projected: set[int] = field(default_factory=set)
    wrapped: dict[int, frozenset[str]] = field(default_factory=dict)
    # what each side holds, as stated (`_side_columns`): a side the FINAL
    # wrapped or projected holds what that projection kept, else what its
    # groups reach the FINAL with
    narrowed: dict[int, frozenset[str]] = field(default_factory=dict)
    reaches: dict[str, frozenset[str]] = field(default_factory=dict)
    absorbed: dict[int, list[StrategyNode]] = field(default_factory=dict)
    # a folded constant is held by the side it was widened onto
    constants: dict[int, set[str]] = field(default_factory=dict)
    # a survivor holds its absorbed sibling's rows, and pairs as it did (the
    # trees folded into a class step still pair with a flag by city, species)
    also_holds: dict[int, frozenset[str]] = field(default_factory=dict)

    @property
    def mandatory_addresses(self) -> set[str]:
        return {c.address for c in self.mandatory_list}

    @property
    def per_group(self) -> dict[str, list[BuildConcept]]:
        return self.cover.per_group

    @property
    def bridges(self) -> list[str]:
        return self.bridged.extras

    @property
    def gated(self) -> set[int]:
        """A filter's rows are those its condition kept
        (`Filters.lookup_reads_ungated_rows`)."""
        return {
            id(n)
            for g, n in self.built.items()
            if self.attrs[g].derivation == Derivation.FILTER
        }

    def side_cols(self, side: StrategyNode) -> set[str]:
        return _final_side_columns(
            side,
            self.origin,
            self.plan,
            self.reaches,
            self.narrowed,
            self.absorbed,
            self.constants,
        )

    def holdings(self, parents: list[StrategyNode]) -> list[frozenset[str]]:
        return [
            (_origin_singleton(parent, self.origin) or frozenset())
            | self.also_holds.get(id(parent), frozenset())
            for parent in parents
        ]

    def region_reads(self, parents: list[StrategyNode]) -> list[frozenset[str]]:
        return _planned_region_reads(self.group_graph, self.attrs, parents, self.origin)

    def project_planned_keys(self, parents: list[StrategyNode]) -> list[StrategyNode]:
        """A planned key no widening reaches (a derived `cell` the per-tree
        step's rows determine) is looked up from the step computing it: left
        unheld, the sides pair on whatever else they share (#977)."""
        return _project_planned_keys(
            parents,
            self.origin,
            self.plan,
            self.environment,
            list(self.built.values()),
            lambda outputs: plan_source(
                SourceRequest(
                    outputs=outputs,
                    environment=self.environment,
                    graph=self.graph,
                    history=self.history,
                )
            ),
            self.gated,
        )


def _final_assembly(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    built: dict[str, StrategyNode],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    root_requests: dict[str, RootRequest],
    cover: _FinalCover,
    arms_delivered: bool,
    facts: _FinalFacts,
) -> _FinalAssembly:
    """The join plan over the cover. It states, from stage-2 facts, what
    identifies each contributor's rows and which keys each ROOT must carry to
    pair with its siblings. Its merge grain is the grain the grouping and
    barrier-pinned contributors fix: a dimension scan projects its FD
    attributes at it (keeping the join key) instead of deduping to its own key
    grain and cross-joining ON 1=1."""
    per_group = cover.per_group
    built_filters = {
        gid: _filter_built_columns(environment, node, attrs[gid].grain_components)
        for gid, node in built.items()
        if gid in attrs and attrs[gid].derivation == Derivation.FILTER
    }
    bridged = elect_bridges(
        group_graph,
        attrs,
        per_group,
        _bridge_candidates(group_graph, group_edges, attrs, cover.groups),
        mandatory_list,
        environment,
        facts.contract.authored_axes,
        reader_grain=pairing_keys(facts.contract.required_grain),
        built=built_filters,
    )
    extras = _final_extra_sides(
        group_graph,
        group_edges,
        attrs,
        cover.groups,
        per_group,
        bridged.extras,
        facts.filter_only_addrs,
        environment,
    )
    plan = plan_final_join(
        group_graph,
        attrs,
        per_group,
        mandatory_list,
        environment,
        facts.contract.authored_axes,
        extras=bridged.extras + extras.groups,
        built=built_filters,
    )
    return _FinalAssembly(
        group_graph=group_graph,
        group_edges=group_edges,
        attrs=attrs,
        built=built,
        mandatory_list=mandatory_list,
        environment=environment,
        graph=graph,
        history=history,
        root_requests=root_requests,
        cover=cover,
        arms_delivered=arms_delivered,
        final_conditions=facts.conditions,
        final_contract=facts.contract,
        filter_only_addrs=facts.filter_only_addrs,
        built_filters=built_filters,
        bridged=bridged,
        extras=extras,
        plan=plan,
        final_merge_grain=plan.merge_grain,
        origin={id(node): gid for gid, node in built.items()},
    )


def _resourced_final_roots(fa: _FinalAssembly) -> list[StrategyNode]:
    """The contributors as FINAL joins them, each at its declared identity.
    Only root scans are re-sourced and wrapped: their grain is the row-level
    source-table grain (often much wider than the merge wants), and a SELECT
    DISTINCT-style projection is always safe. Wrapping an intermediate
    aggregate is not: it would re-aggregate partial sums."""
    environment, plan, attrs = fa.environment, fa.plan, fa.attrs
    contributing = list(fa.per_group.keys())
    # A grouping-sets sibling suppresses the FINAL dedup (`_group_to_grain_if_
    # required` passes a subtotal-bearing merge through), so a row-grain leaf
    # contributor must dedup itself before the merge instead.
    grouping_sibling = _groups_null_grouping_keys(attrs, contributing, environment)
    parents: list[StrategyNode] = []
    for gid in contributing:
        node = fa.built[gid]
        if attrs[gid].derivation != Derivation.ROOT:
            parents.append(node)
            continue
        # a carried key, and the keys it pairs on, must survive the wrap:
        # grouping to a grain without one dedups it straight back out. An
        # authored relation's member pairs as authored, never as a column.
        carry = plan.carry_demands[gid] | (
            plan.keys_for(gid) - environment.all_scoped_join_group_members()
        )
        group_concepts = list(fa.per_group[gid])
        seen_group_concepts = {concept.address for concept in group_concepts}
        group_concepts.extend(
            c
            for address in sorted(carry | set(fa.extras.carried_by(gid)))
            if (c := _concept_at(environment, address)) is not None
            and address not in seen_group_concepts
        )
        source, wraps = _resourced_root_contributor(
            gid,
            node,
            group_concepts,
            fa.final_merge_grain | carry,
            attrs,
            environment,
            fa.root_requests[gid],
            fa.graph,
            fa.history,
            fa.arms_delivered,
            grouping_sibling,
        )
        fa.origin.update((id(wrap), gid) for wrap in wraps)
        fa.projected.update(id(wrap) for wrap in wraps if wrap is not source)
        fa.wrapped.update(
            (id(wrap), frozenset(o.address for o in wrap.usable_outputs))
            for wrap in wraps
            if wrap is not source
        )
        parents.extend(wraps)
    return [
        (
            _at_declared_identity(
                parent,
                parents,
                attrs[side],
                plan.identity[side] | plan.keys_for(side),
                environment,
                fa.cover.owed(side) | fa.filter_only_addrs,
            )
            if (side := fa.origin.get(id(parent))) is not None
            else parent
        )
        for parent in parents
    ]


def _shaped_final_sides(
    fa: _FinalAssembly, parents: list[StrategyNode]
) -> list[StrategyNode]:
    """The sides narrowed to what FINAL reads and widened to the keys its
    plan pairs them on, siblings one projection renders folded into it."""
    environment, plan, origin, built = fa.environment, fa.plan, fa.origin, fa.built
    # Sibling contributors that descend from a common richer parent (one
    # renames the aggregate's grouping key while others derive from that same
    # aggregate) expose no shared output key (their declared grain is the
    # source-row grain), so the merge would cross-join them ON 1=1. Fold any
    # contributor whose outputs a row-preserving sibling already renders off
    # its own parents, collapsing the columns into one projection instead of
    # joining (same passthrough logic the per-group `_pre_merge_parents`
    # uses).
    final_needed = fa.mandatory_addresses | set(fa.final_merge_grain)
    folded: dict[int, set[str]] = {}
    parents = _fold_constant_parents(parents, final_needed, folded)
    # the FINAL WHERE reads its filter-only args off these parents
    contracted = parents
    fa.reaches = {
        gid: (
            fa.cover.holds(gid) & strict_fd_closure(environment, fa.built_filters[gid])
            if gid in fa.built_filters
            else fa.cover.holds(gid)
        )
        for gid in built
    }
    parents = _satisfy_parent_projection_contract(
        parents,
        [_final_parent_shaped(p, origin, fa.attrs, fa.projected) for p in parents],
        final_needed | fa.filter_only_addrs,
        fa.final_merge_grain,
        environment,
        [
            _final_supply(p, origin, plan, fa.reaches, fa.wrapped, environment)
            for p in parents
        ],
    )
    fa.narrowed = fa.wrapped | {
        id(new): frozenset(o.address for o in new.usable_outputs)
        for new, old in zip(parents, contracted)
        if new is not old
    }
    replaced = list(zip(parents, contracted))
    parents = _fold_passthrough_parents(
        parents,
        _region_reads_by_side(fa.group_graph, fa.attrs, parents, origin),
        fa.absorbed,
    )
    fa.constants = _folded_constants(folded, replaced, fa.absorbed)
    fa.also_holds = {
        key: frozenset(side_groups(nodes, origin)) for key, nodes in fa.absorbed.items()
    }
    _carry_planned_keys(parents, origin, plan, environment, fa.holdings(parents))
    parents = fa.project_planned_keys(parents)
    parents = [_rows_once(p, plan, origin, environment) for p in parents]
    covered: dict[int, list[StrategyNode]] = {}
    parents = _fold_covered_contributors(
        parents,
        environment,
        final_needed | fa.filter_only_addrs | _final_gate_keys(fa.attrs, environment),
        {id(built[gid]) for gid, concepts in fa.per_group.items() if concepts},
        [fa.side_cols(p) for p in parents],
        fa.region_reads(parents),
        covered,
    )
    if covered:
        for key, nodes in covered.items():
            fa.also_holds[key] = fa.also_holds.get(key, frozenset()) | frozenset(
                side_groups(nodes, origin)
            )
        _carry_planned_keys(parents, origin, plan, environment, fa.holdings(parents))
    return parents


def _joined_final_bridges(
    fa: _FinalAssembly, parents: list[StrategyNode]
) -> list[StrategyNode]:
    """The elected bridges joined beside the sides; a bridge over grouped
    rows takes the keys widening could not as a lookup."""
    plan, built, bridges = fa.plan, fa.built, fa.bridges
    unbridged = len(parents)
    looked_up = [gid for gid in bridges if plan.carry_demands.get(gid)]
    bridge_sides = {
        gid: _resourced_root_bridge(
            gid,
            _planned_side(built, gid),
            plan.keys_for(gid) | plan.carry_demands.get(gid, frozenset()),
            fa.filter_only_addrs,
            fa.attrs,
            fa.environment,
            fa.root_requests.get(gid),
            fa.graph,
            fa.history,
            fa.arms_delivered,
        )
        for gid in bridges
    }
    for gid in bridges:
        if bridge_sides[gid] is not built[gid]:
            fa.origin[id(bridge_sides[gid])] = gid
            fa.narrowed[id(bridge_sides[gid])] = frozenset(
                o.address for o in bridge_sides[gid].usable_outputs
            )
    bridge_sides.update(
        (gid, node) for gid, node in built.items() if gid not in bridge_sides
    )
    parents = _join_elected_bridges(
        parents,
        [(bridge_sides[gid], plan.keys_for(gid)) for gid in bridges],
        fa.environment,
        frozenset(
            id(_planned_side(bridge_sides, gid))
            for gid in fa.bridged.keying
            | _sole_partners(plan, list(fa.per_group.keys()))
        ),
    )
    widened = {id(bridge_sides[gid]) for gid in looked_up}
    parents = (
        parents[:unbridged]
        + [p for p in parents[unbridged:] if id(p) not in widened]
        + fa.project_planned_keys([p for p in parents[unbridged:] if id(p) in widened])
    )
    return _pair_inside_padding_streams(
        parents,
        fa.environment,
        fa.origin,
        plan,
        fa.side_cols,
        fa.region_reads(parents),
    )


@dataclass
class _FinalOutputs:
    """What FINAL's merge emits beside the mandatory outputs its sides
    carry, and the WHERE arguments' producers it joins."""

    outputs: list[BuildConcept]
    # a mandatory concept a side computes only under a pseudonym alias: an
    # output of the merge, never an input
    pseudonym_only: set[str]
    supplied_filter_args: list[BuildConcept]
    axis_mates: list[BuildConcept]
    region_keys: list[BuildConcept]
    arg_nodes: list[StrategyNode]
    arg_concepts: list[BuildConcept]


def _final_outputs(fa: _FinalAssembly, parents: list[StrategyNode]) -> _FinalOutputs:
    environment, mandatory_list = fa.environment, fa.mandatory_list
    mandatory_addresses = fa.mandatory_addresses
    available = _output_addresses(parents)
    # A mandatory concept a parent computes only under a pseudonym alias (`merge
    # derived_measure into measure`: the parent outputs the derivation, the user
    # wrote the merge target) is covered but not address-available. It must ride
    # as an OUTPUT (resolve_concept_map's targets loop maps it to the parent via
    # the pseudonym) but never as an INPUT; an inherited input is skipped by
    # that loop and the column would dangle. The sole-contributor path solves
    # the same gap with _bridge_pseudonyms; this is the merge-path equivalent.
    pseudonym_only = {
        c.address
        for c in mandatory_list
        if c.address not in available
        and any(
            output_covers(o, c)
            for p in parents
            for o in p.output_concepts
            if o.address not in p.hidden_concepts
        )
    }
    outputs = [
        c
        for c in mandatory_list
        if c.address in available or c.address in pseudonym_only
    ]
    # Each filter-only arg no side holds (e.g. the global aggregate) joins
    # from the producer the plan elected, as a hidden cross-join input; a ROOT
    # side carried its own through its wrap.
    spans = frozenset().union(*fa.region_reads(parents))
    arg_nodes, arg_concepts = _filter_arg_parents(fa.built, fa.extras.arg_producers)
    # A filter-only arg a contributor ALREADY supplies (`rs.sa is not null`
    # beside a boundary outputting rs.sa) must ride the merge as a hidden
    # input; otherwise the merge's WHERE references a column it never
    # carried and join resolution re-joins the producer as a second,
    # PRE-filtered sibling (a preserving relation then re-admits the
    # filtered rows).
    supplied_filter_args = [
        o
        for p in parents
        for o in p.output_concepts
        if o.address in (fa.filter_only_addrs & available)
        and o.address not in p.hidden_concepts
    ]
    # A mandatory COALESCING key-group member whose mate rides an axis-only
    # completion contributor (see `_add_partial_completion_contributors`): the
    # merge must EMIT the mate (hidden below) or parent dedup drops the mate's
    # side as redundant and the projected member silently collapses back to
    # its own side's domain (bare-member projection).
    axis_mates: list[BuildConcept] = []
    if environment.scoped_join_key_groups:
        coalescing_addrs = environment.domain_graph.coalescing_relation_members()
        for relation in environment.scoped_join_relations():
            if not relation & mandatory_addresses & coalescing_addrs:
                continue
            axis_mates.extend(
                _concepts_at(
                    environment, sorted((relation - mandatory_addresses) & available)
                )
            )
    # A region's rows join back on its spans, from the domain or from whatever
    # read it. One the statement never names still has to be an output of this
    # merge: the host side is the one carrying the licensed keys the merge EMITS.
    region_keys = [
        c
        for span in sorted(spans)
        if span in available
        and span not in mandatory_addresses
        and (c := _concept_at(environment, span)) is not None
    ]
    return _FinalOutputs(
        outputs=unique(outputs + axis_mates + region_keys, "address"),
        pseudonym_only=pseudonym_only,
        supplied_filter_args=supplied_filter_args,
        axis_mates=axis_mates,
        region_keys=region_keys,
        arg_nodes=arg_nodes,
        arg_concepts=arg_concepts,
    )


def _joined_final_gates(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> list[StrategyNode]:
    """A gate keyed by a column no contributor projects (`count(id) by
    genus`, genus derived from a scanned column) pairs on that key, as in
    `_apply_final_conditions`: carried hidden, or the merge joins on
    nothing."""
    stated = set().union(
        *(
            _side_columns(p, fa.origin, fa.plan, fa.reaches, fa.narrowed, fa.absorbed)
            for p in parents
        )
    )
    gate_keys = _gate_grain_keys(shown.arg_concepts) - stated
    if not shown.arg_nodes or not gate_keys:
        return parents
    asks = _condition_join_plan(
        fa.per_group,
        [*fa.bridges, *fa.extras.groups],
        gate_keys,
        fa.mandatory_list,
        fa.group_graph,
        fa.attrs,
        fa.environment,
    )
    _carry_asked_keys([*parents, *shown.arg_nodes], fa.origin, asks, fa.environment)
    # a demand counts once delivered: a side over grouped rows can hold none
    carried = frozenset().union(
        *(
            asks.carry_demands.get(gid, frozenset())
            & {o.address for o in parent.output_concepts}
            for parent in parents
            for gid in side_members(parent, fa.origin) or ()
        )
    )
    parents = _join_gate_hosts(parents, gate_keys - carried, fa.extras, fa.built)
    # the carried keys are pairing keys: a gate joined short of them pairs
    # every row sharing the rest (`SelectGrain.gate_paired_short_of_its_grain`)
    if carried:
        fa.plan = asks
    return parents


def _final_merge_sides(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> tuple[list[StrategyNode], frozenset[int]]:
    """The FINAL merge's sides, the WHERE arguments' producers appended, and
    which of them are lookups onto the sides' rows."""
    mandatory_addresses = fa.mandatory_addresses
    parents = _dedup_beside_resummed_gates(
        parents,
        shown.arg_nodes,
        fa.filter_only_addrs | mandatory_addresses,
        mandatory_addresses,
        fa.environment,
    )
    # a WHERE argument's producer is a lookup onto the sides' rows
    lookups = frozenset(id(node) for node in shown.arg_nodes if node not in parents)
    parents = parents + shown.arg_nodes
    sides = side_groups(parents, fa.origin)
    if unplanned := set(sides) - set(fa.plan.contributors):
        raise ValueError(
            f"[v4] FINAL merge joins {sorted(unplanned)}, which its join plan "
            "never elected. This is a planner bug."
        )
    return parents, lookups


def _final_merge_hidden(shown: _FinalOutputs, mandatory: set[str]) -> set[str]:
    return {
        c.address
        for c in (
            *shown.arg_concepts,
            *shown.supplied_filter_args,
            *shown.axis_mates,
            *shown.region_keys,
        )
    } - mandatory


def _final_merge_grain_of(
    fa: _FinalAssembly, outputs: list[BuildConcept]
) -> BuildGrain | None:
    # A non-grouping dimension contributor only supplies FD attributes; if it
    # sits at a finer (row-level) grain it must not widen the merge grain, or it
    # fans the aggregate out (customer dims joined through a returns fact land
    # at returns grain). Pinning the grain lets the merge's
    # force_group collapse back to the aggregate grain. Left None when there is
    # no grouping contributor, so plain row merges keep their current behavior.
    final_merge_grain = fa.final_merge_grain
    if not final_merge_grain:
        return None
    return BuildGrain.from_concepts(
        final_merge_grain
        | _undetermined_output_keys(outputs, final_merge_grain, fa.environment),
        environment=fa.environment,
    )


def _final_merge_dedup(
    fa: _FinalAssembly, merged: StrategyNode, shown: _FinalOutputs
) -> StrategyNode | None:
    """The FINAL merge deduped to the requested output grain."""
    final_contract = fa.final_contract
    # A hidden axis mate rides sides kept at their own finer row grain, and the
    # merge's claimed grain predates that fan, so grain-satisfaction checks
    # wave the dedup through, same trap as the probe-feeder branch above.
    # Collapse explicitly to the coalesced axis. A hidden region join key is
    # the same story: the in-place narrowing would take it off the merge that
    # hosts by it.
    if (shown.axis_mates or shown.region_keys) and final_contract.deduplicate_to_grain:
        return _dedup_to_mandatory(merged, fa.mandatory_addresses, fa.environment)
    # Dedup the assembled merge to the requested output grain (as the
    # single-contributor path above does). A contributor left whole at a
    # finer row grain (a root scan kept at {store, wh, product} to preserve a
    # join key) otherwise leaks duplicate rows when its internal keys drop
    # out of the output grain. No-op when the merge already sits at the
    # mandatory grain (the common aggregate+dim case force_groups to
    # merge_grain == output grain).
    return _group_to_grain_if_required(
        merged,
        fa.mandatory_list,
        final_contract,
        fa.environment,
    )


def _final_merge(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> StrategyNode | None:
    """The FINAL merge over the shaped sides and the WHERE arguments'
    producers, deduped to the requested output grain."""
    environment, outputs = fa.environment, shown.outputs
    parents, lookups = _final_merge_sides(fa, parents, shown)
    held = {
        id(parent): own | fa.also_holds.get(id(parent), frozenset())
        for parent in parents
        if (own := _origin_singleton(parent, fa.origin)) is not None
    }
    merge_plan = fa.plan.across(list(held.values()))
    logger.info(f"[v4] FINAL join plan: {merge_plan}")
    merge_inputs = unique(
        [c for c in outputs if c.address not in shown.pseudonym_only]
        + shown.arg_concepts
        + shown.supplied_filter_args,
        "address",
    )
    hidden = _final_merge_hidden(shown, fa.mandatory_addresses)
    merge_grain = _final_merge_grain_of(fa, outputs)
    # The request atoms already applied inside contributing groups: the final
    # merge must know them so its join typing never null-extends the branch
    # that carries one; a row-preserving join there resurrects rows the
    # request WHERE rejected.
    applied_atoms = where_of(
        [atom for group in fa.attrs.values() for atom in group.condition_atoms]
    )
    final_conditions = fa.final_conditions
    merged = MergeNode(
        input_concepts=merge_inputs,
        output_concepts=outputs,
        environment=environment,
        parents=parents,
        grain=merge_grain,
        conditions=final_conditions.conditional if final_conditions else None,
        preexisting_conditions=applied_atoms.conditional if applied_atoms else None,
        hidden_concepts=hidden or None,
        # A bare axis-member projection's output IS the joined relation row by
        # row (contract stage 2 set deduplicate_to_grain=False); the merge must
        # not collapse the authored fan-out back to distinct key pairs.
        whole_grain=not fa.final_contract.deduplicate_to_grain,
        host_stitch=True,
        lookups=lookups,
        **_planned_join(
            merge_plan, {id(parent): held.get(id(parent)) for parent in parents}
        ),
    )
    _clear_groupmate_completed_partials(merged, environment)
    return _final_merge_dedup(fa, merged, shown)


def _dedup_beside_resummed_gates(
    parents: list[StrategyNode],
    arg_nodes: list[StrategyNode],
    gates: set[str],
    mandatory_addresses: set[str],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    """A gate the FINAL re-sums off a summary's partials (`having sum(x) by
    city, form` off per-species sums) counts each partial once per merged
    row: a row stream finer than the partials' rows is taken once per row of
    theirs first (`Rollup.resum_beside_finer_rows_multiplies`)."""
    rows: set[str] = set()
    for node in (*parents, *arg_nodes):
        resolved = node.resolve()
        if any(
            c.address in gates
            for c in pending_rollups(resolved.rollup_concepts, resolved.grain)
        ):
            rows |= set(resolved.grain.components)
    if not rows:
        return parents
    closure = strict_fd_closure(environment, frozenset(rows))
    out: list[StrategyNode] = []
    for parent in parents:
        kept = [
            o
            for o in parent.usable_outputs
            if o.address in closure or o.granularity == Granularity.SINGLE_ROW
        ]
        held = {o.address for o in parent.usable_outputs}
        if (
            isinstance(parent, GroupNode)
            or parent.force_group
            or _resolved_grain(parent) <= closure
            or not kept
            or not held & mandatory_addresses <= {o.address for o in kept}
        ):
            out.append(parent)
            continue
        out.append(_forced_dedup(parent, kept, environment, closure))
    return out


def _at_declared_identity(
    node: StrategyNode,
    siblings: list[StrategyNode],
    group: GroupAttrs,
    identity: frozenset[str],
    environment: BuildEnvironment,
    read: frozenset[str] | None = None,
) -> StrategyNode:
    """A row stream built off rows finer than the identity its group declares
    (a filter of an item attribute sourced off the sale lines), deduplicated
    to that identity when an independent sibling's rows are at that finer row
    key too: paired on the planned keys alone, each of the stream's rows would
    meet each of the sibling's. Its outputs are functions of the identity, so
    nothing is lost. `identity` holds the keys the plan pairs the stream on;
    `read`, what the FINAL reads off it (a column it carries for no reader,
    `city` on a filter by `species`, is no output).

    Both reads are of rows, not columns: the resolved grain follows the
    datasource each scan resolved to, which stage 2 does not choose."""
    if (
        group.derivation in GROUPING_DERIVATIONS
        or group.derivation == Derivation.ROWSET
        or group.extent_spans
    ):
        return node
    keys = identity - {ALL_ROWS_ADDRESS}
    if not keys or not keys <= {o.address for o in node.usable_outputs}:
        return node
    closure = strict_fd_closure(environment, keys)
    finer = _resolved_grain(node) - closure
    # a sibling the stream is built on, or built on it, holds the same rows
    sibling_rows = set().union(
        *(
            _resolved_grain(other)
            for other in siblings
            if other is not node
            and not _derives_from(node, other)
            and not _derives_from(other, node)
        )
    )
    outputs = set(group.output_concepts)
    if read is not None:
        outputs &= read
    if not finer & sibling_rows or not outputs <= closure:
        return node
    kept = [o for o in node.usable_outputs if o.address in closure]
    return _forced_dedup(node, kept, environment, closure)


def _origin_singleton(
    node: StrategyNode, origin: dict[int, str]
) -> frozenset[str] | None:
    gid = _origin_group(node, origin)
    return frozenset({gid}) if gid is not None else None


def _origin_group(node: StrategyNode, origin: dict[int, str]) -> str | None:
    """The group `node` came from, looking through the single-parent wraps
    assembly puts over a contributor."""
    while id(node) not in origin and len(node.parents) == 1:
        node = node.parents[0]
    return origin.get(id(node))


def side_members(node: StrategyNode, origin: dict[int, str]) -> frozenset[str] | None:
    """The planned groups whose rows `node` holds: its own group, or, for a
    merge assembled below the consumer, the groups of every side it joins.
    None when some rows are no group's."""
    gid = _origin_group(node, origin)
    if gid is not None:
        return frozenset({gid})
    if not isinstance(node, MergeNode):
        return None
    members: set[str] = set()
    for parent in node.parents:
        if (held := side_members(parent, origin)) is None:
            return None
        members |= held
    return frozenset(members)


def side_groups(parents: list[StrategyNode], origin: dict[int, str]) -> list[str]:
    """The group each of `parents` came from; a contributor split into several
    wraps appears once per wrap."""
    return [
        gid for parent in parents if (gid := _origin_group(parent, origin)) is not None
    ]


def _first_row_marker(partition: list[BuildConcept]) -> BuildConcept:
    """`row_number() over (partition by <partition>)`: 1 on one row per tuple."""
    lineage = BuildNumberingWindowItem(
        type=WindowType.ROW_NUMBER,
        arguments=[partition[0]],
        order_by=[BuildOrderItem(expr=partition[0], order=Ordering.ASCENDING)],
        over=partition,
    )
    name = generate_concept_name(lineage)
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=lineage.output_datatype,
        purpose=Purpose.PROPERTY,
        build_is_aggregate=False,
        derivation=Derivation.WINDOW,
        lineage=lineage,
        grain=BuildGrain(components={c.address for c in partition}),
    )


def _read_first_rows(
    outputs: list[BuildConcept],
    first_row_grains: dict[str, frozenset[str]],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], list[StrategyNode]]:
    """Point each member of `first_row_grains` at the first row per tuple of
    its grain (`sum(case when <marker> = 1 then amount end)`), the marker a
    window over the shared stream. One pass reads two facts joined below it,
    so each fact's rows repeat per row of the other; this is the dedup a pass
    of its own would have had (`group_rules._first_row_grains`)."""
    available: dict[str, BuildConcept] = {}
    for parent in parents:
        for output in parent.output_concepts:
            for address in (output.address, *output.pseudonyms):
                available.setdefault(address, output)
    markers: dict[frozenset[str], BuildConcept] = {}
    rewritten: list[BuildConcept] = []
    for concept in outputs:
        grain = first_row_grains.get(concept.address)
        if grain is None or not isinstance(concept.lineage, BuildAggregateWrapper):
            rewritten.append(concept)
            continue
        missing = grain - set(available)
        if missing:
            raise UnresolvableQueryException(
                f"{concept.address} reads a stream repeating its rows, and the "
                f"stream does not carry {sorted(missing)} to read one row of each"
            )
        if grain not in markers:
            markers[grain] = _first_row_marker(
                [available[address] for address in sorted(grain)]
            )
        function = concept.lineage.function
        value, *rest = function.arguments
        first_only = BuildFunction(
            operator=FunctionType.CASE,
            arguments=[
                BuildCaseWhen(
                    comparison=BuildComparison(
                        left=markers[grain],
                        right=1,
                        operator=ComparisonOperator.EQ,
                    ),
                    expr=cast(BuildExpr, value),
                )
            ],
            output_data_type=arg_to_datatype(value),
            output_purpose=Purpose.PROPERTY,
            arg_count=-1,
        )
        lineage = dc_replace(
            concept.lineage,
            function=dc_replace(function, arguments=[first_only, *rest]),
        )
        rewritten.append(dc_replace(concept, lineage=lineage))
    if not markers:
        return outputs, parents
    stream = readable_outputs(parents)
    window = WindowNode(
        input_concepts=stream,
        output_concepts=[*stream, *markers.values()],
        environment=environment,
        parents=parents,
        nullable_concepts=unique(
            [c for p in parents for c in p.resolve().nullable_concepts], "address"
        ),
    )
    return rewritten, [window]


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


@dataclass
class _GroupBuild:
    """What every group of one `build_strategy_node` call reads and fills."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    g: ReferenceGraph
    history: V4History
    complete_partials: bool
    staged_conditions: list[BuildWhereClause] | None
    depth: int
    arms_delivered: bool
    built: dict[str, StrategyNode]
    root_requests: dict[str, RootRequest]
    feeder_cache: _CleanFeederCache
    unbuilt: dict[str, list[BuildConcept]]
    # the groups the plan builds, in build order (`_FinalCover.groups`)
    planned: list[str]
    # the plan before any fold: a group's build reads its readers there
    readers: "_Plan"
    folds: "_FoldPlan"
    # columns the FINAL reads through a group off an ancestor
    # (`_FinalCover.passthroughs`): a slice of its parents keeps them
    passthroughs: dict[str, list[BuildConcept]]
    # filtered sets built a second time as the value other groups read
    value_forms: set[str] = field(default_factory=set)


def _ordered_select_addresses(a: GroupAttrs) -> tuple[str, ...]:
    """What a group selects. A boundary group's outputs can carry ANOTHER
    rowset's handles (a deferred WHERE's args exposed through a scoped
    relation). `resolve_rowset` plans the rowset of the first handle it sees,
    so a boundary's OWN handles (its primary members) come first and a foreign
    condition-arg handle can't hijack it. Permanent: a body is a statement
    planned in its own scope, so the boundary can never take a foreign handle
    from a parent."""
    select_addrs = _select_addresses(a)
    if a.derivation != Derivation.ROWSET:
        return select_addrs
    primary = set(a.primary_members)
    return (
        *(addr for addr in select_addrs if addr in primary),
        *(addr for addr in select_addrs if addr not in primary),
    )


def _answered_request(
    gid: str,
    request: RootRequest | None,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    ctx: _GroupBuild,
) -> StrategyNode | None:
    """A ROOT request another group already answered: a twin that asked it
    (the same root in two phases), or a holder whose rows it reads. The region
    contract is the group's, not the request's: a twin's copy would carry the
    twin's region marker."""
    if request is None:
        return None
    a = ctx.attrs[gid]
    twin = next(
        (
            other
            for other, asked in ctx.root_requests.items()
            if asked == request and ctx.attrs[other].extent_spans == a.extent_spans
        ),
        None,
    )
    if twin is not None:
        node = ctx.built[twin].copy()
        node.origin_group = gid
        logger.info(f"[v4] built {gid} reads {twin}: the same ROOT request")
        return node
    if a.extent_spans:
        return None
    held = _holder_read(
        request, outputs, parents, ctx.root_requests, ctx.built, ctx.environment
    )
    if held is not None:
        held.origin_group = gid
        logger.info(f"[v4] built {gid} reads the holder's rows")
    return held


def _stamp_region_rows(
    node: StrategyNode, gid: str, select_addrs: Sequence[str], ctx: _GroupBuild
) -> StrategyNode:
    """The region contract: a domain's node holds the region's own rows, and
    a lone source holds its region's rows as a domain does (its readers read
    them off it, `_parent_reads`)."""
    a = ctx.attrs[gid]
    if not a.extent_spans:
        if held := _held_by(ctx.attrs, gid):
            node.region_spans = held
        return node
    if a.derivation == Derivation.ROWSET:
        # a boundary's rows are the body's (a sold item once per sale line,
        # its grain claim notwithstanding); the domain's are the region's own
        # members, once each
        members = [o for o in node.output_concepts if o.address in select_addrs]
        node = GroupNode(
            output_concepts=members,
            input_concepts=members,
            environment=ctx.environment,
            parents=[node],
            partial_concepts=list(node.partial_concepts),
            force_group=True,
        )
    if a.null_member_spans:
        node = _with_null_members(
            node, a.null_member_spans, ctx.environment, ctx.g.scope.datasources
        )
    node.region_spans = a.extent_spans
    return node


def _merge_origin_intermediates(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """Merge origins this group computes only for its own outputs' lineage.

    A lineage arg spelled by a merge-demoted key (`upper(source_label)` after
    `merge label into source_label`) has no lineage of its own; the graph puts
    its origin in this group, but the origin renders only as a column, so it
    has to be projected for the consumer to read it."""
    emitted = {c.address for c in outputs}
    found: list[BuildConcept] = []
    stack = [c for c in outputs if c.address in primary_addrs and c.lineage]
    while stack:
        concept = stack.pop()
        assert concept.lineage is not None
        for arg in concept.lineage.concept_arguments:
            if arg.lineage is not None:
                stack.append(arg)
                continue
            for origin in environment.merge_origins(arg):
                if origin.address in primary_addrs and origin.address not in emitted:
                    emitted.add(origin.address)
                    found.append(origin)
                    stack.append(origin)
    return found


@dataclass(frozen=True)
class _ParentMerge:
    """What merging one group's parents reads: the node each parent came
    from (`origin`, grown as a region's projection is built), the outputs an
    input contract narrowed a parent to, and the request atoms its parents
    already applied."""

    gid: str
    ctx: _GroupBuild
    needed: set[str]
    carry_demands: dict[str, frozenset[str]]
    candidates: list[str]
    origin: dict[int, str]
    narrowed: dict[int, frozenset[str]]
    applied: BoolExpr | None


def _pre_merge_group_parents(
    m: _ParentMerge,
    parents: list[StrategyNode],
    force_join_type: JoinType | None = None,
) -> list[StrategyNode]:
    """`_pre_merge_parents` over parents of the group `m` merges."""
    ctx = m.ctx
    a = ctx.attrs[m.gid]
    return _pre_merge_parents(
        parents,
        ctx.environment,
        _region_reads_by_side(ctx.group_graph, ctx.attrs, parents, m.origin),
        carry_demands=m.carry_demands,
        needed=m.needed,
        group_graph=ctx.group_graph,
        built=ctx.built,
        force_join_type=force_join_type,
        preexisting_conditions=m.applied,
        attrs=ctx.attrs,
        origin=m.origin,
        candidates=m.candidates,
        bridges=a.bridges,
        joined=a.joined_bridges,
        keying=a.keying_bridges,
        rendered=ctx.folds.rendered,
        narrowed=m.narrowed,
    )


def _region_aggregate_parents(
    m: _ParentMerge,
    parent_builds: list[ParentBuild],
    parents: list[StrategyNode],
    reads: list[frozenset[str]],
    domains: list[StrategyNode],
    outputs: list[BuildConcept],
) -> tuple[list[StrategyNode], list[BuildConcept]]:
    """The parents of an aggregate evaluated OVER a region: its row-stream
    arguments are computed on the solid rows first, then the region's rows
    (`domains`) pad them. Returns them with the outputs, inline arguments
    named."""
    gid, ctx, origin = m.gid, m.ctx, m.origin
    group_edges, attrs, environment = ctx.group_edges, ctx.attrs, ctx.environment
    primary_addrs = set(attrs[gid].primary_members)

    # an aggregate evaluated OVER a region: its row-stream
    # arguments are computed on the solid rows first, then the
    # region's rows pad them.
    domain_spans: frozenset[str] = frozenset().union(*reads)
    # a condition feeder keyed by the span (`count(return_id) by
    # item_sk = 0`) is a value per member of the region: it joins
    # the united rows, not the solid stream, or a member the solid
    # stream lacks (an item with returns and no sale) is padded
    # past it and reads its count as 0. So does one value for the
    # whole statement (`avg(bal) by *`), NULL on a padded row when
    # it rides the solid stream
    feeders = [
        p
        for p, build in zip(parents, parent_builds)
        if p not in domains
        and edge_kind(group_edges, build.group_id, gid) == EdgeKind.CONSTRAINT
        and attrs[build.group_id].grain_components
        and attrs[build.group_id].grain_components <= domain_spans | {ALL_ROWS_ADDRESS}
    ]
    solid_parents = [p for p in parents if p not in domains and p not in feeders]
    solid = _pre_merge_group_parents(m, solid_parents)
    outputs, named_arguments = _name_inline_arguments(
        outputs, primary_addrs, domain_spans, environment
    )
    projected = _project_basic_aggregate_inputs(
        outputs,
        primary_addrs,
        solid,
        ctx.folds.render(
            build.group_id
            for p, build in zip(parents, parent_builds)
            if p not in domains and p not in feeders
        ),
        environment,
        region_spans=domain_spans,
        named=named_arguments,
    )
    # the projection is a copy of one planned group's rows: it is
    # that group's side of the merge with the domain
    if len(solid) == 1 and (solid_gid := _origin_group(solid[0], origin)) is not None:
        origin.update((id(p), solid_gid) for p in projected)
    parents = projected + domains + feeders
    return parents, outputs


def _feeds_filter_scan(
    gid: str, parent_builds: list[ParentBuild], ctx: _GroupBuild
) -> bool:
    """Whether a WHERE-only root scan a constraint edge feeds into this
    consumer: a filter on the input rows, it may only remove them, so the
    merge is INNER."""
    return any(
        ctx.attrs[parent.group_id].derivation == Derivation.ROOT
        and edge_kind(ctx.group_edges, parent.group_id, gid) == EdgeKind.CONSTRAINT
        for parent in parent_builds
    )


def _contracted_parents(
    gid: str, ctx: _GroupBuild, parent_builds: list[ParentBuild], needed: set[str]
) -> list[StrategyNode]:
    a = ctx.attrs[gid]
    # the joined rows read each rowset at its own row grain: no contract
    # projects them
    if a.joined_rows == JoinedRows.HOST:
        return [build.node for build in parent_builds]
    return _apply_input_contracts(
        parent_builds, ctx.attrs, a, needed, ctx.folds.rendered, ctx.environment
    )


def _merge_applied_atoms(
    derivation: Derivation | None,
    parent_builds: list[ParentBuild],
    attrs: dict[str, GroupAttrs],
    keyspace: Keyspace,
) -> BoolExpr | None:
    """The request atoms a merge of these parents may claim as applied."""
    # A ROOT scan hosting a null-rejecting request atom emits exactly
    # the atom's population, so the merge may claim it. A grouping
    # parent applies the atom to its INPUT rows and its output claims
    # nothing (the FINAL still gates); an `is null` atom is satisfied
    # by the padding a preserving join adds, unless what it reads is
    # defined on every row (a pinned value), where it is as exact. A
    # window reads its rows before FINAL can gate them, so its merge
    # knows a grouping parent's atoms as FINAL's does
    # (`Filters.window_reads_gated_rows`).
    applied_atoms = where_of(
        [
            atom
            for parent in parent_builds
            if derivation == Derivation.WINDOW
            or attrs[parent.group_id].derivation == Derivation.ROOT
            for atom in attrs[parent.group_id].condition_atoms
            if derivation == Derivation.WINDOW
            or non_null_proofs(atom)
            or _reads_only_values_defined_everywhere(atom, keyspace)
        ]
    )
    return applied_atoms.conditional if applied_atoms else None


def _merge_parents(
    gid: str,
    ctx: _GroupBuild,
    parent_builds: list[ParentBuild],
    outputs: list[BuildConcept],
    needed: set[str],
    atoms: list[BoolExpr],
    carry_demands: dict[str, frozenset[str]],
    candidates: list[str],
) -> tuple[list[StrategyNode], list[StrategyNode], list[BuildConcept]]:
    """A group's parents merged into what its generator reads, with the
    element filters an unnest joins after it and the outputs (an aggregate
    over a region names its inline arguments)."""
    group_graph, attrs, environment = ctx.group_graph, ctx.attrs, ctx.environment
    a = attrs[gid]
    derivation = a.derivation
    filter_scan = _feeds_filter_scan(gid, parent_builds, ctx)
    parents = _contracted_parents(gid, ctx, parent_builds, needed)
    narrowed = {
        id(parent): frozenset(o.address for o in parent.usable_outputs)
        for parent, build in zip(parents, parent_builds)
        if parent is not build.node
    }
    origin = {id(node): pgid for pgid, node in ctx.built.items()} | {
        id(build.node): build.group_id for build in parent_builds
    }
    if derivation == Derivation.AGGREGATE and a.aggregate_input_grain and not atoms:
        parents = _drop_finer_passengers(
            parents,
            needed,
            a.aggregate_input_grain,
            attrs,
            origin,
            environment,
            [_emitted_columns(p, origin, attrs, narrowed) for p in parents],
            _planned_region_reads(group_graph, attrs, parents, origin),
        )
    applied = _merge_applied_atoms(
        derivation, parent_builds, attrs, environment.span_scope.keyspace
    )
    m = _ParentMerge(
        gid, ctx, needed, carry_demands, candidates, origin, narrowed, applied
    )
    # a parent holds a region's rows when it reads its domain, the
    # domain itself or a derivation over what it carries (`upper(name)`)
    reads = _planned_region_reads(group_graph, attrs, parents, origin)
    domains = [p for p, read in zip(parents, reads) if read]
    if derivation == Derivation.AGGREGATE and domains:
        parents, outputs = _region_aggregate_parents(
            m, parent_builds, parents, reads, domains, outputs
        )
    element_filters: list[StrategyNode] = (
        _element_filters(parents, parent_builds, a, ctx.group_edges, gid)
        if derivation == Derivation.UNNEST
        else []
    )
    merged = [p for p in parents if p not in element_filters]
    parents = _pre_merge_group_parents(
        m, merged, JoinType.INNER if filter_scan else None
    )
    return parents, element_filters, outputs


def _dedup_columns(
    normalize_addrs: set[str],
    aggregate_arg_addrs: set[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The parents' columns an aggregate's input dedup groups on: each address
    `normalize_addrs` names, as a parent spells it."""
    normalize_parent_output_by_addr: dict[str, BuildConcept] = {}
    for parent in parents:
        for output in parent.output_concepts:
            normalize_parent_output_by_addr.setdefault(output.address, output)
    # A parent may carry a needed address only under a pseudonym twin
    # (`count(actor)` over a boundary that emits `stages.event_id`, the
    # global-merge alias); dropping it here would dedup the input
    # stream at the wrong grain before the aggregate reads it.
    normalize_concepts: list[BuildConcept] = []
    matched_addrs: set[str] = set()
    for addr in sorted(normalize_addrs):
        concept_match = normalize_parent_output_by_addr.get(addr)
        if concept_match is None:
            concept_match = next(
                (
                    output
                    for output in normalize_parent_output_by_addr.values()
                    if addr in output.pseudonyms
                ),
                None,
            )
        if concept_match is None and addr in aggregate_arg_addrs:
            # An aggregate argument the parent never materialized (a
            # filter virtual the plan meant to re-derive at the
            # aggregate itself) must be computed BELOW the dedup:
            # re-deriving it above the normalization GROUP both
            # evaluates the filter on already-deduped rows and strands
            # the virtual's row inputs outside the projection. Widen
            # the parent that can render it.
            candidate = _concept_at(environment, addr)
            if candidate is not None:
                for parent in parents:
                    available = renderable_addresses(parent)
                    if not concept_satisfiable(candidate, available):
                        continue
                    widen_projection(
                        parent,
                        [candidate],
                        input_candidates=_row_lineage_closure(candidate),
                        available_addresses=available,
                    )
                    concept_match = candidate
                    break
                else:
                    # No parent renders it, so it is derived at the
                    # aggregate: keep the row columns it reads (a merge
                    # twin a parent outputs under its other name) in the
                    # dedup, which then groups on them too.
                    for arg in _row_lineage_closure(candidate)[1:]:
                        read = _output_spelling(arg, normalize_parent_output_by_addr)
                        if read is not None and read.address not in matched_addrs:
                            matched_addrs.add(read.address)
                            normalize_concepts.append(read)
        if concept_match is not None and concept_match.address not in matched_addrs:
            matched_addrs.add(concept_match.address)
            normalize_concepts.append(concept_match)
    return normalize_concepts


def _dedup_aggregate_input(
    a: GroupAttrs,
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[list[StrategyNode], bool]:
    """An aggregate's parents normalized to the row grain implied by its
    arguments, and whether its input grain is its own (one input row per
    group: each aggregate is that row's value)."""
    derivation = a.derivation

    # Normalize aggregate inputs to the row grain implied by their
    # arguments before the aggregate runs. This is generic across aggregate
    # functions: the normalization preserves both the input-grain keys and
    # the argument columns the aggregate will read.
    repeats_input = (
        derivation == Derivation.AGGREGATE
        and bool(a.aggregate_input_grain)
        and bool(parents)
        and not _aggregate_inputs_are_row_preserving(
            outputs, primary_addrs, parents, environment.partial_sources
        )
        and not _parents_already_at_input_grain(
            outputs, parents, a.aggregate_input_grain, environment
        )
        and not _repeat_blind(outputs, primary_addrs, environment.partial_sources)
    )
    # An input grain that is the group's own is one input row per group: each
    # aggregate is that row's value, read off the repeated rows without a dedup
    # (`QueryDatasource.at_grain_aggregates`). A subtotal row spans many groups.
    at_grain = (
        repeats_input
        and a.aggregate_input_grain == a.grain_components
        and not any(environment.pass_of(c) is not None for c in outputs)
        and not _reads_inner_aggregate_rows(
            outputs,
            primary_addrs,
            a.aggregate_input_grain,
            environment.partial_sources,
        )
    )
    if not repeats_input or at_grain:
        return parents, at_grain
    normalize_addrs = set(a.aggregate_input_grain) | (
        _scoped_join_twins(environment, a.aggregate_input_grain)
        & _applied_condition_reads(parents)
    )
    aggregate_arg_addrs: set[str] = set()
    for c in outputs:
        normalize_addrs.add(c.address)
        if c.address not in primary_addrs or c.lineage is None:
            continue
        for arg in _parent_supplied_args(c, primary_addrs, environment.partial_sources):
            normalize_addrs.add(arg.address)
            aggregate_arg_addrs.add(arg.address)
    normalize_concepts = _dedup_columns(
        normalize_addrs, aggregate_arg_addrs, parents, environment
    )
    # a constant a parent hides (the all-rows marker) is free to show
    for parent in parents:
        shown = {
            c.address for c in normalize_concepts if c.derivation == Derivation.CONSTANT
        } & parent.hidden_concepts
        if shown:
            parent.hidden_concepts -= shown
            parent.rebuild_cache()
    if normalize_concepts:
        # a parent claiming the input grain is still not unique on it
        repeats_element = any(
            _pairs_repeated_elements(set(a.aggregate_input_grain), p) for p in parents
        )
        parents = [
            GroupNode(
                output_concepts=normalize_concepts,
                input_concepts=normalize_concepts,
                environment=environment,
                parents=parents,
                force_group=True if repeats_element else None,
            )
        ]
    return parents, at_grain


@dataclass(frozen=True)
class _GroupInputs:
    """What a group's build settled before its parents are merged: what it
    selects, the WHERE placed on it and above it, what it reads, and the
    parents built for it."""

    gid: str
    a: GroupAttrs
    derivation: Derivation
    select_addrs: tuple[str, ...]
    primary_addrs: set[str]
    atoms: list[BoolExpr]
    injected: BuildWhereClause | None
    preexisting: BuildWhereClause | None
    needed: set[str]
    parent_builds: list[ParentBuild]
    parent_group_ids: set[str]
    carry_demands: dict[str, frozenset[str]]


def _group_inputs(
    gid: str,
    ctx: _GroupBuild,
    derivation: Derivation,
    select_addrs: tuple[str, ...],
    outputs: list[BuildConcept],
) -> tuple[_GroupInputs, list[BuildConcept]]:
    """`gid`'s inputs, and its outputs with the intermediates it computes."""
    group_graph, group_edges, attrs = ctx.group_graph, ctx.group_edges, ctx.attrs
    environment = ctx.environment
    a = attrs[gid]
    primary_addrs = set(a.primary_members)
    outputs, atoms = _group_outputs_and_atoms(attrs, gid, outputs, environment)
    injected = where_of(atoms)
    preexisting = where_of(accumulated_atoms_above(group_graph, attrs, gid))
    needed = _group_needed(
        group_graph, group_edges, attrs, gid, outputs, injected, environment
    ) | {c.address for c in ctx.passthroughs.get(gid, ())}
    parent_builds = _parent_nodes_for(
        group_graph,
        group_edges,
        attrs,
        ctx.built,
        gid,
        environment,
        ctx.g,
        ctx.history,
        needed=needed,
        root_requests=ctx.root_requests,
        mandatory_list=ctx.mandatory_list,
        complete_partials=ctx.complete_partials,
        staged_conditions=ctx.staged_conditions,
        feeder_cache=ctx.feeder_cache,
        arms_delivered=ctx.arms_delivered,
        aggregate_inputs=ctx.folds.aggregate_inputs.get(gid, ()),
    )
    inputs = _GroupInputs(
        gid,
        a,
        derivation,
        select_addrs,
        primary_addrs,
        atoms,
        injected,
        preexisting,
        needed,
        parent_builds,
        {parent.group_id for parent in parent_builds},
        _input_contract_carry_demands(a),
    )
    return inputs, outputs


def _shaped_parents(
    inputs: _GroupInputs,
    ctx: _GroupBuild,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
) -> tuple[list[BuildConcept], list[StrategyNode], BuildWhereClause | None, bool]:
    """The parents as the generator reads them, with the outputs, the WHERE
    left to the generator, and whether an aggregate's input grain is its own."""
    gid, a, derivation = inputs.gid, inputs.a, inputs.derivation
    environment, primary_addrs = ctx.environment, inputs.primary_addrs
    injected = inputs.injected
    # For aggregating derivations, peel `injected` off into a pre-filter
    # wrapper so the GroupNode itself sees no `conditions`. GroupNode's
    # non-scalar-condition path reacts to a condition that references an
    # aggregate concept (`cp > 1.2 * avg`) by appending the condition's
    # row args to the group's outputs, which then leak into the GROUP BY
    # and shrink every row to a unique (state, cp, avg) bucket. Wrapping
    # in a SelectNode does the WHERE first; the GroupNode then aggregates
    # the filtered rows with a clean GROUP BY at the intended grain.
    condition_for_generator = injected
    # WINDOW gets the same peel: WindowNode has no `conditions` slot (its
    # generator folds them into `preexisting_conditions`, silently dropping
    # the filter), and WHERE-before-window is exactly the required
    # semantics: the window computes over the filtered rows.
    if (
        injected is not None
        and derivation in (*AGGREGATING_DERIVATIONS, Derivation.WINDOW)
        and parents
    ):
        parents = [_filtered_rows(parents, injected, environment)]
        condition_for_generator = None
    if derivation in (Derivation.BASIC, Derivation.FILTER) and len(parents) == 1:
        parents = [
            _finish_read_partials(parents[0], outputs, primary_addrs, environment)
        ]
    if derivation == Derivation.AGGREGATE and parents:
        parents = _project_basic_aggregate_inputs(
            outputs,
            primary_addrs,
            parents,
            ctx.folds.render(ctx.folds.aggregate_inputs.get(gid, ())),
            environment,
            region_spans=frozenset().union(
                *(
                    _group_region_reads(ctx.group_graph, ctx.attrs, build.group_id)
                    for build in inputs.parent_builds
                )
            ),
        )
    parents, at_grain = _dedup_aggregate_input(
        a, outputs, primary_addrs, parents, environment
    )
    if derivation == Derivation.WINDOW and parents:
        parents = _window_rows_at_grain(outputs, parents, environment)
    if derivation == Derivation.AGGREGATE and a.aggregate_first_row_grains:
        outputs, parents = _read_first_rows(
            outputs, a.aggregate_first_row_grains, parents, environment
        )
    return outputs, parents, condition_for_generator, at_grain


def _generated_group_node(
    inputs: _GroupInputs,
    ctx: _GroupBuild,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    condition_for_generator: BuildWhereClause | None,
    at_grain: bool,
    element_filters: list[StrategyNode],
) -> StrategyNode | None:
    """The generator's node for the group, or the answer another group's
    ROOT request already holds; a ROOT's request is kept once answered."""
    from trilogy.core.processing.v4_node_generators import build_node  # cycle

    gid, a, derivation = inputs.gid, inputs.a, inputs.derivation
    environment, mandatory_list = ctx.environment, ctx.mandatory_list
    # The same root in two phases (the d1 twin feeding the condition-phase
    # aggregates) asks the same question when the WHERE placed on each is
    # the same; the second reads the first's answer.
    unfolded = ctx.readers
    arm_local = ctx.arms_delivered
    request = (
        RootRequest(
            frozenset(c.address for c in outputs),
            condition_for_generator,
            environment.span_scope,
            inputs.preexisting,
            arm_local,
        )
        if derivation == Derivation.ROOT
        else None
    )
    node = _answered_request(gid, request, outputs, parents, ctx)
    if node is None:
        if derivation == Derivation.ROOT:
            _raise_on_discarded_parent_atoms(gid, inputs.parent_group_ids, ctx.attrs)
        node = build_node(
            derivation=derivation,
            outputs=outputs,
            parents=parents,
            environment=environment,
            conditions=condition_for_generator,
            preexisting_conditions=inputs.preexisting,
            intrinsic_filter_pushdown=_filter_intrinsic_pushdown_safe(
                unfolded.group_graph,
                unfolded.attrs,
                gid,
                outputs,
                mandatory_list,
                environment,
            ),
            set_filter_pushdown=_shown_by_statement(mandatory_list, environment),
            existence_source=gid not in ctx.value_forms
            and feeds_existence(unfolded.group_graph, unfolded.group_edges, gid),
            collapse_to_grain=all(
                unfolded.attrs[succ].derivation != Derivation.AGGREGATE
                for succ in unfolded.group_graph.successors(gid)
            ),
            grain_keys=a.grain_components,
            complete_partials=ctx.complete_partials,
            history=ctx.history,
            g=ctx.g,
            staged_conditions=ctx.staged_conditions,
            depth=ctx.depth,
            arm_local=arm_local,
        )
        if node is not None and derivation == Derivation.AGGREGATE:
            node.distinct_counts = frozenset(a.aggregate_distinct_addrs)
            if at_grain:
                node.at_grain_aggregates = frozenset(
                    c.address
                    for c in outputs
                    if c.address in inputs.primary_addrs and c.is_aggregate
                )
        if node is not None and element_filters:
            node = _join_element_filters(node, element_filters, environment)
    # a generator may hand back a parent's node; that one keeps its group
    if node is not None and node.origin_group is None:
        node.origin_group = gid
    if node is not None and request is not None:
        ctx.root_requests[gid] = request
    return node


def _trace_group_build(
    inputs: _GroupInputs,
    ctx: _GroupBuild,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    node: StrategyNode | None,
) -> None:
    gid, derivation = inputs.gid, inputs.derivation
    if logger.isEnabledFor(logging.INFO):
        logger.info(
            f"[v4] built {gid} derivation={derivation} "
            f"outputs={[o.address for o in outputs]} "
            f"parents={[type(p).__name__ for p in parents]} "
            f"-> {type(node).__name__ if node else None}"
        )
    if not plan_trace.active():
        return
    value_form = gid in ctx.value_forms
    carry_demands = inputs.carry_demands
    plan_trace.record(
        f"built {gid}" + (" (value form)" if value_form else ""),
        plan_trace.NodeBuiltStep(
            group=gid,
            derivation=derivation.value,
            attrs=plan_trace.jsonable(inputs.a),
            outputs=plan_trace.addresses(outputs),
            needed=sorted(inputs.needed),
            atoms=[plan_trace.expression(atom) for atom in inputs.atoms],
            preexisting=plan_trace.expression(inputs.preexisting),
            parent_groups=sorted(inputs.parent_group_ids),
            join_keys=sorted(
                frozenset().union(
                    *(
                        carry_demands.get(g, frozenset())
                        for g in inputs.parent_group_ids
                    )
                )
            ),
            span_scope=plan_trace.span_scope(ctx.environment.span_scope),
            node=plan_trace.strategy_node(node),
            value_form=value_form,
        ),
    )


def _finished_group_node(
    inputs: _GroupInputs, ctx: _GroupBuild, node: StrategyNode
) -> StrategyNode:
    gid = inputs.gid
    node = _stamp_region_rows(node, gid, inputs.select_addrs, ctx)
    # Elide here, not only in the tree pass: consumers take their own copy
    # of this node, so a passthrough left standing becomes the SHARED
    # parent two single-column consumers each regroup over, and the merge
    # above them has no key to pair on (union-TVF arm outputs split into a
    # cross join).
    node = _elide_single_parent_passthrough(node)
    # The subtree walk lands the wiring on whichever node emits the WHERE
    # referencing the IN-RHS concept (the peeled SelectNode wrapper for an
    # aggregating derivation, not the GroupNode above it).
    _wire_existence(
        node,
        ctx.built,
        ctx.feeder_cache,
        preferred=existence_predecessors(ctx.group_graph, ctx.group_edges, gid),
        select_phase=not inputs.a.is_condition,
    )
    return node


def _build_group(gid: str, ctx: _GroupBuild) -> StrategyNode | None:
    """Build one group of the plan with explicit parent nodes, under the
    group's span scope. None when it builds nothing (`ctx.unbuilt` says what
    it owed)."""
    attrs, environment = ctx.attrs, ctx.environment
    a = attrs[gid]
    # Only the FINAL sink carries a None derivation, and it is skipped above.
    assert a.derivation is not None
    derivation = a.derivation
    select_addrs = _ordered_select_addresses(a)
    outputs = _concepts_at(environment, select_addrs)
    if not outputs:
        ctx.unbuilt[gid] = outputs
        return None
    inputs, outputs = _group_inputs(gid, ctx, derivation, select_addrs, outputs)
    candidates = _bridge_candidates(
        ctx.group_graph, ctx.group_edges, attrs, ctx.planned, gid
    )
    element_filters: list[StrategyNode] = []
    if derivation == Derivation.UNION:
        parents = _union_arm_parents(
            inputs.parent_builds,
            attrs,
            environment,
            inputs.needed,
            ctx.group_graph,
            ctx.built,
            candidates,
        )
    else:
        parents, element_filters, outputs = _merge_parents(
            gid,
            ctx,
            inputs.parent_builds,
            outputs,
            inputs.needed,
            inputs.atoms,
            inputs.carry_demands,
            candidates,
        )
    # ROOT scans source columns from datasources directly, not from their
    # group-graph predecessors. A `constraint`-edge predecessor (e.g. a
    # d1 aggregate feeding a HAVING-style filter on this root) is real
    # row-flow at SQL time (INNER JOIN to apply the filter) but doesn't
    # supply the root's primary scan columns. Pruning by parent outputs
    # there would strip every requested column and the root would never
    # build.
    if derivation not in (Derivation.ROOT, Derivation.UNNEST):
        wanted = outputs
        outputs = satisfiable_outputs(
            outputs,
            parents,
            environment.partial_sources,
            boundary=derivation == Derivation.ROWSET,
        )
        if not outputs:
            ctx.unbuilt[gid] = wanted
            return None
    outputs, parents, condition, at_grain = _shaped_parents(
        inputs, ctx, outputs, parents
    )
    node = _generated_group_node(
        inputs, ctx, outputs, parents, condition, at_grain, element_filters
    )
    _trace_group_build(inputs, ctx, outputs, parents, node)
    if node is None:
        ctx.unbuilt[gid] = outputs
        return None
    return _finished_group_node(inputs, ctx, node)


def _group_outputs_and_atoms(
    attrs: dict[str, GroupAttrs],
    gid: str,
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], list[BoolExpr]]:
    """`gid`'s selected outputs with the intermediates it computes, and the
    WHERE atoms it applies."""
    a = attrs[gid]
    derivation = a.derivation
    primary_addrs = set(a.primary_members)
    if derivation not in AGGREGATING_DERIVATIONS:
        outputs += _merge_origin_intermediates(outputs, primary_addrs, environment)
    valued = {
        c.address
        for c in outputs
        if c.address in primary_addrs and c.lineage is not None
    }
    atoms = _atoms_at(attrs, gid)
    # Conjunction-coverage siblings only bind when this group recomputes
    # its aggregate over rows; a fully twin-reused value is read through,
    # so its input population is not this group's to filter, and keeping
    # the atom would resurrect the redundant fact-rescan parent through
    # its `needed` args.
    if a.conjunction_atoms and valued and valued <= a.twin_reused:
        atoms = [atom for atom in atoms if atom not in a.conjunction_atoms]
    return outputs, atoms


def _shown_filtered_column(
    a: GroupAttrs, attrs: dict[str, GroupAttrs], environment: BuildEnvironment
) -> bool:
    """Whether `a` computes a shown filtered value that is one of the select's
    rows: a filtered column, or a filtered aggregate not keyed by every shown
    key of its rows. One keyed by them pairs on them; one keyed by fewer
    (`(count(tree_id) by tree_form) ? c` beside `city`) pairs with nothing
    on the rest (`Filters.filtered_aggregate_reads_its_rows`)."""
    shown = _required_final_contract(attrs).output_addresses
    row_keys = {
        k
        for k in set(a.grain_components) & shown
        if environment.concepts[k].derivation != Derivation.FILTER
    }
    lineages = [
        lineage
        for m in set(a.primary_members) & shown
        if isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
    ]
    return any(
        not (
            isinstance(content := lineage.content, BuildConcept)
            and content.is_aggregate
        )
        or not row_keys <= (keys := pairing_keys(content.grain.components))
        or not keys <= shown
        for lineage in lineages
    )


def _peeled_key_inputs(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    keys: set[str],
    environment: BuildEnvironment,
) -> set[str]:
    """The keys of a derived key's inputs, where the key is computed off a
    dimension peel: FINAL pairs a filter with it there on them, the peel
    holding nothing else of the filter's rows
    (`Filters.derived_key_pairs_on_its_inputs`)."""
    peeled = {
        k
        for gid, a in attrs.items()
        if a.derivation == Derivation.BASIC
        and (preds := list(group_graph.predecessors(gid)))
        and all(attrs[p].dim_keys for p in preds if p in attrs)
        for k in set(a.primary_members) & keys
    }
    return {
        key
        for k in peeled
        if (lineage := environment.concepts[k].lineage) is not None
        for arg in lineage.concept_arguments
        for key in (arg.keys or {arg.address})
    }


def _primary_args_needed(
    args: Sequence[BuildConcept], primary_addrs: set[str]
) -> set[str]:
    """`args`, recursing through those that are themselves computed here."""
    stack = list(args)
    walked: set[str] = set()
    while stack:
        arg = stack.pop()
        if arg.address in walked:
            continue
        walked.add(arg.address)
        if arg.address in primary_addrs and arg.lineage is not None:
            stack.extend(arg.lineage.concept_arguments)
    return walked


def _outputs_needed(
    a: GroupAttrs, outputs: list[BuildConcept], environment: BuildEnvironment
) -> set[str]:
    """The output addresses and the lineage args of the primary outputs.

    Passthroughs' lineage is intentionally NOT walked: a passthrough output
    like `sum_sales` rides through this group from an aggregate parent; if we
    walked its lineage we'd add `sales_price` to `needed`, which ROOT provides
    but the aggregate doesn't, and ROOT would escape dedup. The aggregate
    already owns that lineage upstream."""
    primary_addrs = set(a.primary_members)
    aggregating = a.derivation in AGGREGATING_DERIVATIONS
    needed: set[str] = set()
    for c in outputs:
        needed.add(c.address)
        if c.address not in primary_addrs or c.lineage is None:
            continue
        if not aggregating:
            # Recurse through args that are THEMSELVES primary members
            # of this group (intermediates computed here, e.g. a window
            # output exposed through a wrapping BASIC): their inputs
            # must come from parents, so they belong in `needed`; else
            # a parent supplying only those deep inputs reads as
            # redundant and dedup can drop every candidate (the
            # lead-over-derived-partition-key shape). Non-primary args
            # stay unwalked (the passthrough rule above).
            needed |= _primary_args_needed(c.lineage.concept_arguments, primary_addrs)
        elif c.address not in a.twin_reused:
            # A post-condition aggregate that REUSES a same-grain twin
            # (its pre-condition d1 sibling already materialized this
            # value) reads the value through rather than recomputing,
            # so its raw recompute inputs (the input-grain keys, measure
            # columns) don't belong in `needed`. Pulling them keeps a
            # redundant fact-rescan ROOT parent alive that only
            # re-supplies grouping keys the twin already carries. Treat
            # it like a passthrough: skip its lineage.
            _add_aggregate_needed_concepts(needed, c, environment.partial_sources)
    return needed


def _contract_keys_needed(a: GroupAttrs, environment: BuildEnvironment) -> set[str]:
    """The group-planning contract's declared join keys beyond its grain.

    A bridge key (e.g. `order` linking a window-derived dimension to the fact
    scan) is not an aggregate input, so it isn't in `needed` and
    `_parent_nodes_for` would slice it off the root scan, leaving the merge
    with no shared key (ON 1=1). Pull in only the EXTRA bridge keys (those
    not already in the group's grain/outputs) so a grouping key (e.g. a `by
    rollup` dimension) is never re-added to `needed` and forced into the
    SELECT outside its GROUP BY."""
    # a row derivation sliced off paired facts joins back on its own grain
    keeps_grain = a.derivation not in GROUPING_DERIVATIONS and (
        _one_entity_beside_paired_facts(a.primary_members, environment)
    )
    return (
        set(_input_contract_join_keys(a) | a.sourcing_keys)
        - (set() if keeps_grain else set(a.grain_components))
        - set(a.output_concepts)
    )


def _shown_filter_needed(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> set[str]:
    """The keys a filter FINAL reads directly is paired on."""
    a = attrs[gid]
    if a.derivation != Derivation.FILTER or set(group_graph.successors(gid)) != {
        FINAL_NODE_ID
    }:
        return set()
    needed: set[str] = set()
    # a filtered column FINAL shows is a value of the select's rows: read off
    # an aggregate parent alone it holds none of the shown keys beside it
    # (`Filters.filter_over_aggregate_keeps_its_rows`). A set's filter shows
    # nothing, and its grain is only the select it was built in; a filtered
    # aggregate's rows are its aggregate's; a group reading the filter pairs
    # its rows as they are.
    if _shown_filtered_column(a, attrs, environment):
        shown = _required_final_contract(attrs).output_addresses
        grain_keys = {
            k
            for k in set(a.grain_components) & shown
            if environment.concepts[k].derivation != Derivation.FILTER
        }
        # with the shown keys those determine, which the plan pairs it on
        needed |= grain_keys | {
            k
            for k in shown - grain_keys
            if environment.concepts[k].derivation != Derivation.FILTER
            and build_fd_determines_all(environment, grain_keys, {k})
        }
        needed |= _peeled_key_inputs(group_graph, attrs, grain_keys, environment)
    # a shown filter's rows meet FINAL's WHERE gate on the gate's grain: one
    # key short, the gate keeps the rows it rejected on another
    # (`SelectGrain.gate_paired_short_of_its_grain`)
    needed |= pairing_keys(_final_gate_keys(attrs, environment))
    return needed


def _parent_axes_needed(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> set[str]:
    """The keys `gid`'s parents' rows are paired on."""
    a = attrs[gid]
    needed: set[str] = set()
    # a dimension peel is read with its key, the axis its rows are paired on,
    # unless the group projects it to a coarser grain (a value by genus off a
    # species peel): then that grain is the axis
    projected = _input_contract_projection_grain(a)
    for pgid in lineage_predecessors(group_graph, group_edges, gid):
        keys = attrs[pgid].anchor_keys
        if not projected or keys <= projected:
            needed |= keys
    # an aggregate over a region pairs its solid rows with the domain on the
    # domain's spans
    if a.derivation == Derivation.AGGREGATE:
        for pgid in row_parents(group_graph, group_edges, gid):
            needed |= pairing_keys(attrs[pgid].extent_spans)
    return needed


def _group_needed(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    outputs: list[BuildConcept],
    injected: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> set[str]:
    """What `gid` reads from its parents."""
    # The "needed" set drives ancestor-dedup: a parent is kept only if
    # it contributes something to it that no descendant parent also
    # provides. Includes the output addresses themselves, the lineage
    # args of *primary* outputs (the columns this group actually
    # computes), and the inputs of any conditions applied at this
    # group.
    a = attrs[gid]
    needed = _outputs_needed(a, outputs, environment)
    if injected is not None:
        for arg in condition_row_args(injected):
            _add_needed_concept(needed, arg)
    needed |= _contract_keys_needed(a, environment)
    needed |= _shown_filter_needed(group_graph, attrs, gid, environment)
    needed |= _parent_axes_needed(group_graph, group_edges, attrs, gid)
    return needed


def _group_demand(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
    environment: BuildEnvironment,
) -> set[str]:
    """`_group_needed` as the build of `gid` will compute it."""
    outputs = _concepts_at(environment, _select_addresses(attrs[gid]))
    outputs, atoms = _group_outputs_and_atoms(attrs, gid, outputs, environment)
    return _group_needed(
        group_graph, group_edges, attrs, gid, outputs, where_of(atoms), environment
    )


def _inlined_groups(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    order: list[str],
    environment: BuildEnvironment,
    mandatory_list: list[BuildConcept],
    g: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> "_FoldPlan":
    """The inline fold, decided before anything is built. Each group is
    judged in build order off what the groups before it render, over a copy of
    the plan the folds before it are applied to; each aggregate's inputs over
    the plan every fold is applied to."""
    graph, edges = group_graph.copy(), dict(group_edges)
    planned = {gid: dc_replace(a) for gid, a in attrs.items()}
    rendered = renders(graph, edges, planned, environment)
    base = _PlannedReads(
        graph,
        edges,
        planned,
        rendered,
        set(),
        environment,
        g,
        history,
        {},
        arms_delivered,
        mandatory_list,
    )
    plan = _Plan(graph, edges, planned)
    inlined: set[str] = set()
    for idx, gid in enumerate(order):
        if gid == FINAL_NODE_ID:
            continue
        reads = base.over(rendered, order[:idx])
        if _inlined_by_every_reader(plan, reads, gid):
            inlined.add(gid)
            _read_parents_in_place(graph, edges, planned, gid)
            rendered = renders(graph, edges, planned, environment)
    aggregate_inputs: dict[str, list[str]] = {}
    for idx, gid in enumerate(order):
        if gid not in planned or planned[gid].derivation != Derivation.AGGREGATE:
            continue
        reads = base.over(rendered, order[:idx])
        aggregate_inputs[gid] = _aggregate_input_groups(plan, reads, gid)
        _raise_if_inlined_input_is_unreadable(reads, gid, aggregate_inputs[gid])
    return _FoldPlan(inlined, aggregate_inputs, rendered)


def _build_plan_folds(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> tuple[list[str], _Plan, _FoldPlan]:
    """The build order, the plan before any fold, and the inline fold."""
    order = _topological_order(group_graph, group_edges)
    record_twin_reuse(group_graph, order, attrs)
    readers = _Plan(
        group_graph.copy(),
        dict(group_edges),
        {gid: dc_replace(a) for gid, a in attrs.items()},
    )
    folds = _inlined_groups(
        group_graph,
        group_edges,
        attrs,
        order,
        environment,
        mandatory_list,
        g,
        history,
        arms_delivered,
    )
    return order, readers, folds


def _elect_build_cover(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    order: list[str],
    folds: _FoldPlan,
    plan_scope: SpanScope,
) -> _FinalCover:
    """Folds the inlined groups into their readers, then elects the FINAL
    cover and plans its bridges."""
    for gid in order:
        if gid in folds.inlined:
            _fold_into_readers(group_graph, group_edges, attrs, gid)
    # a group none of whose selected columns resolves builds nothing
    contributors = [
        gid
        for gid in order
        if gid != FINAL_NODE_ID
        and gid not in folds.inlined
        and any(
            _concept_at(environment, a) is not None
            for a in _select_addresses(attrs[gid])
        )
    ]
    with under_span_scope(environment, plan_scope):
        cover = _elect_final_cover(
            group_graph, group_edges, attrs, contributors, mandatory_list, environment
        )
        _plan_group_bridges(
            group_graph,
            group_edges,
            attrs,
            cover.groups,
            folds.aggregate_inputs,
            environment,
        )
    trace_group_graph(
        "build plan elected: inline folds, FINAL cover, bridges",
        group_graph,
        group_edges,
        attrs,
        {
            "build order": order,
            "inlined": folds.inlined,
            "aggregate inputs": folds.aggregate_inputs,
            "FINAL cover": cover,
        },
    )
    return cover


def _build_groups(
    ctx: _GroupBuild,
    order: list[str],
    plan_scope: SpanScope,
    ownership: ExtentOwnership,
) -> None:
    """Builds every planned group in order into `ctx.built`."""
    group_graph, group_edges, attrs = ctx.group_graph, ctx.group_edges, ctx.attrs
    built, unbuilt = ctx.built, ctx.unbuilt
    for gid in order:
        if gid == FINAL_NODE_ID or gid in ctx.folds.inlined:
            continue
        plan_trace.set_context(gid)
        # a reader built without a parent that owed it rows fails on the
        # missing rows, not on the parent (a keyless join, say): raise the
        # cause, which `_search_concepts` falls back from
        _raise_if_unbuilt_group_owed(
            group_graph,
            attrs,
            built,
            {p: unbuilt[p] for p in group_graph.predecessors(gid) if p in unbuilt},
        )
        # Scope the group's extent routing over its whole build, including the
        # consumer-side re-sources `_parent_nodes_for` plans below.
        with under_span_scope(
            ctx.environment,
            _group_span_scope(
                plan_scope,
                ownership,
                gid,
                attrs,
                _parent_reads(group_graph, built, gid),
                group_graph,
            ),
        ):
            node = _build_group(gid, ctx)
            if node is not None and _set_read_as_value(
                group_graph, group_edges, attrs, gid
            ):
                ctx.feeder_cache.sets[gid] = node
                ctx.value_forms.add(gid)
                node = _build_group(gid, ctx) or node
        if node is not None:
            built[gid] = node


def _record_final(
    label: str,
    attrs: dict[str, GroupAttrs],
    ownership: ExtentOwnership,
    built: dict[str, StrategyNode],
    final: StrategyNode | None,
) -> None:
    if plan_trace.active():
        plan_trace.record(
            label,
            plan_trace.FinalStep(
                contract=plan_trace.jsonable(attrs[FINAL_NODE_ID].final_contract),
                extent_ownership=plan_trace.jsonable(ownership),
                built={gid: repr(node) for gid, node in built.items()},
                node=plan_trace.strategy_node(final),
            ),
        )


def _published_final(
    final: StrategyNode,
    ctx: _GroupBuild,
    ownership: ExtentOwnership,
) -> StrategyNode | None:
    """The assembled FINAL with its passthroughs elided and its memberships
    wired; None when a leaf has no source."""
    _raise_if_output_unrendered(final, ctx.mandatory_list)
    final = _elide_passthrough_tree(final)
    if _has_unsourced_leaf(final):
        # A parent-less, datasource-less node that outputs a ROOT concept (a
        # base column that must come from a datasource) has no source for
        # it. This is an unresolvable query (e.g. a projection / aggregate
        # over concepts from two unconnected namespaces); fail so it raises
        # UnresolvableQueryException rather than invalid SQL.
        # Unnest-of-literal / constant leaves output only derived concepts
        # and are left alone.
        return None
    # FINAL's own re-sources host their memberships unwired until here.
    # they are the select's: a set they read is the WHERE-kept one
    _wire_existence(final, ctx.built, ctx.feeder_cache, select_phase=True)
    _drop_stale_resolutions(final, set())
    _record_final(
        "FINAL published: passthroughs elided, existence wired",
        ctx.attrs,
        ownership,
        ctx.built,
        final,
    )
    return final


def _final_node(
    ctx: _GroupBuild,
    cover: _FinalCover,
    ownership: ExtentOwnership,
    plan_scope: SpanScope,
) -> StrategyNode | None:
    """The FINAL assembly is where the owner and the extent-free branches
    meet; it must see every span again to host the owner's rows, except the
    ones the plan above holds."""
    with under_span_scope(ctx.environment, plan_scope):
        if not ctx.built:
            return None
        plan_trace.set_context("FINAL")
        final = _assemble_final_node(
            ctx.group_graph,
            ctx.group_edges,
            ctx.attrs,
            ctx.built,
            ctx.mandatory_list,
            ctx.environment,
            ctx.g,
            ctx.history,
            ctx.root_requests,
            cover,
            feeder_cache=ctx.feeder_cache,
            arms_delivered=ctx.arms_delivered,
        )
        _record_final("FINAL assembled", ctx.attrs, ownership, ctx.built, final)
        plan_trace.set_context(None)
        if final is not None:
            final = _published_final(final, ctx, ownership)
        return final


def build_strategy_node(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    history: V4History,
    complete_partials: bool = True,
    staged_conditions: list[BuildWhereClause] | None = None,
    depth: int = 0,
    conditions: list[BuildWhereClause] | None = None,
) -> StrategyNode | None:
    """Walk groups in topological order, dispatching each to its v4 generator
    with explicit parent nodes. Returns the most-downstream built node, or
    None if nothing built. `depth` is the nesting of this plan inside rowset
    bodies, for trace indentation."""
    # whether a request may read a coalescing axis off one arm: decided once,
    # from the statement's shape
    arms_delivered = axis_arms_delivered(
        mandatory_list, environment, g.scope.datasources
    )
    order, readers, folds = _build_plan_folds(
        group_graph,
        group_edges,
        attrs,
        mandatory_list,
        environment,
        g,
        history,
        arms_delivered,
    )
    ownership = attrs[FINAL_NODE_ID].extent_ownership or ExtentOwnership()
    plan_scope = environment.span_scope
    cover = _elect_build_cover(
        group_graph,
        group_edges,
        attrs,
        mandatory_list,
        environment,
        order,
        folds,
        plan_scope,
    )
    unbuilt: dict[str, list[BuildConcept]] = {}
    ctx = _GroupBuild(
        group_graph,
        group_edges,
        attrs,
        mandatory_list,
        environment,
        g,
        history,
        complete_partials,
        staged_conditions,
        depth,
        arms_delivered,
        {},
        {},
        _CleanFeederCache(environment, g, history, conditions),
        unbuilt,
        cover.groups,
        readers,
        folds,
        cover.passthroughs,
    )
    _build_groups(ctx, order, plan_scope, ownership)
    _raise_if_unbuilt_group_owed(group_graph, attrs, ctx.built, unbuilt)
    return _final_node(ctx, cover, ownership, plan_scope)


def _set_read_as_value(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> bool:
    """A filter feeding a set that another group, FINAL included, also reads
    as a value (`count(tree_id ? c)` beside `tree_id in (tree_id ? c)`): the
    set is the rows `c` keeps, the value a CASE over every row."""
    return (
        attrs[gid].derivation == Derivation.FILTER
        and feeds_existence(group_graph, group_edges, gid)
        and any(
            edge_kind(group_edges, gid, succ) != EdgeKind.EXISTENCE
            for succ in group_graph.successors(gid)
        )
    )


def _drop_stale_resolutions(node: StrategyNode, seen: set[int]) -> None:
    """Clear, bottom-up, every resolution that no longer reads its parents'
    current ones: a rebuild (late membership wiring) does not reach the nodes
    that read the rebuilt node. A parent a merge folded away clears too."""
    if id(node) in seen:
        return
    seen.add(id(node))
    for parent in node.parents:
        _drop_stale_resolutions(parent, seen)
    cached = node.resolution_cache
    if cached is None:
        return
    read = {id(cached), *(id(ds) for ds in cached.datasources)}
    if any(
        parent.resolution_cache is None or id(parent.resolution_cache) not in read
        for parent in node.parents
    ):
        node.resolution_cache = None


def _raise_if_output_unrendered(
    final: StrategyNode, mandatory_list: list[BuildConcept]
) -> None:
    """A requested column the plan does not render is a wrong answer, not a
    narrower one: a group pruned of an output it could not source would
    otherwise return the statement without it."""
    missing = [
        concept.address
        for concept in mandatory_list
        if not any(output_covers(o, concept) for o in final.output_concepts)
    ]
    if missing:
        raise UnresolvableQueryException(
            f"The plan renders no column for {missing}; the group producing it"
            " could not source its inputs. This is a planner bug."
        )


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


def _has_unsourced_leaf(final: StrategyNode) -> bool:
    for node in _strategy_nodes(final):
        if node.parents or (isinstance(node, SelectNode) and node.datasource):
            continue
        # A leaf with neither parents nor a datasource can only render what
        # literals alone produce. A ROOT output is the obvious violation, but so
        # is an aggregate over one (`sum(amt)` beside a WHERE that pruned the
        # scan away): its measure has no source either, even though the
        # aggregate is not itself ROOT. Unnest-of-literal / constant leaves
        # stay legal.
        if any(not literal_producible(concept) for concept in node.output_concepts):
            return True
    return False
