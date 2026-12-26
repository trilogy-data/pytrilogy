"""Records and steps both FINAL paths read: the assembly record, the gate
hosts joined beside the sides, asked-key carries, the condition's join
plan and the dedup to the mandatory outputs."""

from collections.abc import (
    Callable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass, field
from dataclasses import replace as dc_replace
from functools import partial

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
    Purpose,
)
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept, LooseBuildConceptList
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines,
    strict_fd_closure,
)
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFilterItem
from trilogy.core.processing.aggregate_rollup import (
    pending_rollups,
)
from trilogy.core.processing.group_required import check_if_group_required
from trilogy.core.processing.nodes import (
    GroupNode,
    MergeNode,
    StrategyNode,
    WindowNode,
)

from .edges import (
    EdgeMap,
)
from .final_cover import output_covers
from .grain_contract import (
    _dedup_to_targets,
    _forced_dedup,
    _resolved_grain,
)
from .group_parts import (
    RootRequest,
)
from .history import V4History
from .join_plan import plan_final_join
from .join_plan_held import carryable
from .join_plan_model import JoinPlan
from .models import (
    FinalAssemblyContract,
    GroupAttrs,
)
from .planned_key_lookups import _project_planned_keys
from .planned_key_sides import (
    _held_groups,
    _origin_singleton,
    _planned_region_reads,
    _planned_side,
    _side_columns,
)
from .planned_keys import _carry_planned_keys
from .source_planning import SourceRequest, plan_source
from .strategy_common import (
    _FinalCover,
    _required_final_contract,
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


def _reads_aggregate(concept: BuildConcept, seen: set[str] | None = None) -> bool:
    """A window ordered by an aggregate that inherits the select's grain gives
    the select its keys, not itself (`_grain_contribution`), so its rows
    already sit at the select's grain. A rowset column is a column of its
    rows, whatever its body computed."""
    if concept.derivation == Derivation.ROWSET:
        return False
    # shared down the walk: lineage is a DAG, and an arg already read held none
    seen = set() if seen is None else seen
    for arg in concept.concept_arguments:
        if arg.address in seen:
            continue
        seen.add(arg.address)
        if isinstance(arg.lineage, BuildAggregateWrapper):
            if arg.lineage.grain_inherited:
                return True
            continue
        if arg.is_aggregate or _reads_aggregate(arg, seen):
            return True
    return False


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
    # the totals joined onto the merge, not in it, by their group
    apart: Mapping[str, list[BuildConcept]] = field(default_factory=dict)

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
