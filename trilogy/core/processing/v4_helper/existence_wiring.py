"""Existence (`IN <subselect>`) feeders: the arg groups a node's conditions
and lineage reach, a clean standalone source for each, and the wiring of
every membership's set feeder into its host."""

from collections.abc import (
    Collection,
    Mapping,
    Sequence,
)

from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build import BoolExpr, BuildWhereClause
from trilogy.core.models.build_args import BuildConceptArgs
from trilogy.core.models.build_concept import BuildConcept
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.build_items import BuildFilterItem
from trilogy.core.models.build_rowsets import rowset_of
from trilogy.core.processing.discovery_utility import at_own_grain
from trilogy.core.processing.nodes import (
    FilterNode,
    StrategyNode,
)
from trilogy.core.processing.nodes.group_node import set_feeder
from trilogy.utility import assume_unique

from .history import V4History
from .placement_base import planning_a_set
from .strategy_common import (
    _output_addresses,
    _replace_parents,
    _strategy_nodes,
)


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
        from trilogy.core.processing.concept_strategies_v4 import search_concepts
        from trilogy.core.processing.v4_helper.materialized_scan import (
            lineage_sourceable,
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
