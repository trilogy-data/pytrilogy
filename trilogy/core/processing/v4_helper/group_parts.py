"""Records a group's build reads and fills (`_GroupBuild`, `RootRequest`,
`ParentBuild`, `_GroupInputs`) and the few reads both of its parent
steps share."""

from dataclasses import dataclass, field

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.models.core import holds_unique_elements
from trilogy.core.models.keyspace import Keyspace, Region
from trilogy.core.processing.nodes import (
    MergeNode,
    SelectNode,
    StrategyNode,
    UnionNode,
    UnnestNode,
)
from trilogy.utility import assume_unique, unique

from .edges import (
    EdgeMap,
)
from .existence_wiring import (
    _CleanFeederCache,
)
from .history import V4History
from .models import (
    GroupAttrs,
)
from .projection import (
    concept_satisfiable,
    renderable_addresses,
    widen_projection,
)
from .strategy_common import (
    _aggregate_input_keep,
    _aggregate_scalar_inputs,
    _FoldPlan,
    _iter_strategy_nodes,
    _leaf_datasources,
    _Plan,
    _row_lineage_closure,
)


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


def _over_grouped_rows(
    parents: list[StrategyNode], named: frozenset[str], environment: BuildEnvironment
) -> list[StrategyNode]:
    """A read above a sole grouped parent, for the `named` arguments the
    region's rows would default: narrowing the parent itself would group on
    fewer columns."""
    if not (named and len(parents) == 1 and parents[0].force_group):
        return parents
    grouped = parents[0]
    return [
        SelectNode(
            input_concepts=grouped.output_concepts,
            output_concepts=grouped.output_concepts,
            environment=environment,
            parents=[grouped],
            partial_concepts=list(grouped.partial_concepts),
        )
    ]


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
    parents = _over_grouped_rows(parents, named, environment)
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


def _absent_regions(group: GroupAttrs, keyspace: Keyspace) -> list[Region]:
    return [
        region
        for region in keyspace.live_regions
        if not any(keyspace.defined_on(m, region) for m in group.primary_members)
    ]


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
    # the totals the select shows: FINAL keeps their row
    shown_totals: frozenset[str]
    # filtered sets built a second time as the value other groups read
    value_forms: set[str] = field(default_factory=set)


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
